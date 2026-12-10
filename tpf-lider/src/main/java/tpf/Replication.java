package tpf;

import java.nio.file.*;
import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;

final class Replication implements AutoCloseable {
    final Path dir, events;
    final byte[] key;
    final Catalog catalog;
    final ReplicaRegistry registry;
    final PubSubHub hub;
    final Recovery recovery;
    final Reconciler reconciler;
    final ScheduledExecutorService clock = Executors.newSingleThreadScheduledExecutor(), worker = Executors.newSingleThreadScheduledExecutor();
    final Map<String, Pending> pending = new ConcurrentHashMap<>();
    final Map<String, Request> requests = new ConcurrentHashMap<>();
    final Map<String, Set<String>> inventories = new ConcurrentHashMap<>();
    final Queue<String> manifests = new ConcurrentLinkedQueue<>();
    final Set<String> invalidCopies = ConcurrentHashMap.newKeySet();
    volatile boolean recovering;
    volatile int r = Wire.R;
    volatile long version;
    volatile int repairs;
    record Pending(long size, CompletableFuture<Boolean> result) {
    }

    record Request(String replica, String type, CompletableFuture<String[]> response) {
    }

    Replication(Path dir, byte[] key, boolean recovering) throws Exception {
        this.dir = dir;
        this.key = key.clone();
        this.recovering = recovering;
        events = dir.resolve("eventos-lider.txt");
        if (recovering)
            Files.deleteIfExists(dir.resolve(".catalogo-recuperacao.tmp"));
        catalog = new Catalog(dir.resolve(recovering ? ".catalogo-recuperacao.tmp" : "catalogo.txt"));
        registry = new ReplicaRegistry(events);
        hub = new PubSubHub(dir, this::receive);
        recovery = new Recovery(this);
        reconciler = new Reconciler(this);
        Path v = dir.resolve("manifesto-versao.txt");
        if (Files.exists(v))
            version = Long.parseLong(Files.readString(v).strip());
        hub.start();
        try {
            hub.awaitStart();
        } catch (Exception e) {
            close();
            throw e;
        }
        clock.scheduleAtFixedRate(() -> registry.atualizarEstados(System.currentTimeMillis()), 0, 250, TimeUnit.MILLISECONDS);
    }

    void start() throws Exception {
        if (recovering) {
            recovery.recuperarTudo();
            recovering = false;
        } else {
            catalog.gravarAtomico();
            try (var files = Files.list(Files.createDirectories(dir.resolve("selados")))) {
                for (Path p : files.filter(x -> x.getFileName().toString().matches("[0-9a-f]{64}\\.bin")).toList()) {
                    String id = p.getFileName().toString().substring(0, 64);
                    if (catalog.get(id) == null) {
                        Sealed s = Disk.read(dir.resolve("selados"), id);
                        var records = Chunk.ler(ChunkCrypto.open(key, s));
                        sealed(s, records.get(0).lsn(), records.get(records.size() - 1).lsn());
                    }
                }
            }
        }
        worker.scheduleWithFixedDelay(() -> {
            try {
                reconciler.ronda();
            } catch (Exception e) {
                log("ERRO;reconciliacao;" + e);
            }
        }, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    void log(String s) {
        Disk.event(events, s);
    }

    void sealed(Sealed s, long from, long to) throws IOException {
        catalog.adicionar(s.id(), from, to, s.cifrado().length);
        reconciler.prepare(s);
        worker.execute(() -> {
            try {
                replicate(s, Wire.MAX_RONDAS);
                reconciler.publicarManifesto();
            } catch (Exception e) {
                log("ERRO;escrita;" + e);
            }
        });
    }

    void receive(String id, String msg) {
        try {
            String[] f = Wire.fields(msg);
            switch (f[0]) {
                case "HB" -> registry.heartbeat(id, Long.parseLong(f[2]), Long.parseLong(f[3]), f.length > 4 ? Long.parseLong(f[4]) : 0);
                case "ACK" -> {
                    String cid = f[2], k = cid + "|" + id;
                    Pending p = pending.get(k);
                    if (p == null || !cid.equals(f[3])) {
                        log("ACK-REJEITADO " + cid + " " + id + " hash-ou-pedido");
                        break;
                    }
                    synchronized (p) {
                        if (!pending.remove(k, p))
                            break;
                        var old = catalog.get(cid);
                        try {
                            catalog.confirmar(cid, id);
                            invalidCopies.remove(cid + "|" + id);
                            registry.confirmarReserva(id, p.size);
                            log("ACK " + cid + " " + id);
                            if (!old.estado().equals("DURAVEL") && catalog.get(cid).estado().equals("DURAVEL"))
                                log("DURAVEL " + cid);
                            p.result.complete(true);
                        } catch (Exception e) {
                            registry.libertar(id, p.size);
                            p.result.completeExceptionally(e);
                        }
                    }
                }
                case "DATA", "POSSE" -> {
                    Request q = requests.get(f[2]);
                    if (q != null && q.replica.equals(id) && q.type.equals(f[0]))
                        q.response.complete(f);
                }
                case "INVENTARIO" -> {
                    Set<String> ids = new HashSet<>();
                    String data = f.length == 3 ? f[2] : String.join(",", Wire.Inventario.decode(msg).chunks());
                    if (!data.isBlank())
                        for (String x : data.split(","))
                            if (Wire.chunk(x))
                                ids.add(x);
                    inventories.put(id, Set.copyOf(ids));
                    if (!recovering) {
                        Set<String> confirmedAtReceipt = new HashSet<>();
                        for (var entry : catalog.all())
                            if (entry.replicas().contains(id))
                                confirmedAtReceipt.add(entry.id());
                        worker.execute(() -> {
                            try {
                                reconciler.onInventario(id, ids, confirmedAtReceipt);
                            } catch (Exception e) {
                                log("ERRO;inventario;" + e);
                            }
                        });
                    }
                }
                case "MANIFESTO" -> {
                    if (recovering)
                        manifests.add(msg);
                }
                default -> log("ERRO;mensagem desconhecida");
            }
        } catch (Exception e) {
            log("ERRO;mensagem;" + e);
        }
    }

    String[] request(String id, String type, java.util.function.Function<String, String> msg) throws Exception {
        String p = UUID.randomUUID().toString();
        Request q = new Request(id, type, new CompletableFuture<>());
        requests.put(p, q);
        try {
            hub.publish("tpf-r-" + id, msg.apply(p));
            return q.response.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } finally {
            requests.remove(p);
        }
    }

    void replicate(Sealed s, int rounds) throws Exception {
        Set<String> tried = new HashSet<>(catalog.copias(s.id()));
        long size = s.cifrado().length;
        for (int k = 1; k <= rounds; k++) {
            int need = r - catalog.copiasNaoMortas(s.id(), registry).size();
            if (need <= 0)
                break;
            List<String> dest = registry.reserveAndChoose(s.id(), size, need, tried);
            if (dest.size() < need)
                log("SUBREPLICADO " + s.id() + " " + catalog.copiasNaoMortas(s.id(), registry).size() + "/" + r);
            if (dest.isEmpty())
                break;
            log("RONDA " + s.id() + " " + k);
            Map<String, Pending> batch = new HashMap<>();
            for (String id : dest) {
                tried.add(id);
                Pending p = new Pending(size, new CompletableFuture<>());
                batch.put(id, p);
                pending.put(s.id() + "|" + id, p);
                log("STORE " + s.id() + " -> " + id);
                hub.publish("tpf-r-" + id, Wire.store(s));
            }
            try {
                CompletableFuture.allOf(batch.values().stream().map(Pending::result).toArray(CompletableFuture[]::new))
                        .get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException ignored) {
            } finally {
                batch.forEach((id, p) -> {
                    synchronized (p) {
                        if (pending.remove(s.id() + "|" + id, p))
                            registry.libertar(id, size);
                    }
                });
            }
        }
    }

    void config(int n) throws IOException {
        if (n < 1 || n > 100)
            throw new IllegalArgumentException("R deve estar entre 1 e 100");
        catalog.fator(n);
        r = n;
    }

    String status() {
        var entries = catalog.all();
        long low = entries.stream().filter(e -> catalog.copiasNaoMortas(e.id(), registry).size() < r).count(), same = entries.stream()
                .filter(e -> catalog.copiasNaoMortas(e.id(), registry).size() == r).count(), dur = entries.stream().filter(e -> e.estado()
                .equals("DURAVEL")).count();
        StringBuilder b = new StringBuilder("R=" + r + " | manifesto=" + version + " | SELADO=" + (entries.size() - dur) + " | DURAVEL=" + dur + "\n< R: " + low + " | = R: " + same + " | > R: " + (entries.size() - low - same) + " | reparações: " + repairs + "\n");
        for (var n : registry.all())
            b.append(n.id()).append(" ").append(n.estado()).append(" ").append(n.usados()).append('/').append(n.quota())
                    .append(" bytes, chunks=").append(entries.stream().filter(e -> e.replicas().contains(n.id())).count())
                    .append('\n');
        return b.toString();
    }

    @Override
    public void close() {
        clock.shutdownNow();
        worker.shutdownNow();
        try {
            hub.stop(5000);
        } catch (Exception ignored) {
        }
    }
}
