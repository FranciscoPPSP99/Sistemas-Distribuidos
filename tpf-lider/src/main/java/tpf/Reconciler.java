package tpf;

import java.util.*;
import java.nio.file.*;
import java.io.*;
import java.security.SecureRandom;
import java.nio.charset.StandardCharsets;

public final class Reconciler {
    private final Replication s;
    private long published = -1, last;
    private final SecureRandom rng = new SecureRandom();
    private final Path challenges;
    Reconciler(Replication s) {
        this.s = s;
        challenges = s.dir.resolve("desafios.txt");
    }

    public void ronda() throws Exception {
        repararSubreplicados();
        removerExcesso();
        desafiarPosse();
        publicarManifesto();
        s.hub.publish("tpf-ctl", new Wire.InventarioPedido(UUID.randomUUID().toString()).encode());
    }

    void repararSubreplicados() throws Exception {
        var queue = s.catalog.all().stream().filter(e -> s.catalog.copiasNaoMortas(e.id(), s.registry).size() < s.r)
                .sorted(Comparator.comparingInt(e -> s.catalog.copiasNaoMortas(e.id(), s.registry).size())).limit(Wire.REPARACOES_POR_RONDA)
                .toList();
        for (var e : queue) {
            s.log("SUBREPLICADO " + e.id() + " " + s.catalog.copiasNaoMortas(e.id(), s.registry).size() + "/" + s.r);
            Sealed sealed;
            String source = "selados";
            try {
                sealed = Disk.read(s.dir.resolve("selados"), e.id());
                ChunkCrypto.open(s.key, sealed);
            } catch (Exception ex) {
                var f = s.recovery.pedirChunk(e.id(), new ArrayList<>());
                if (f == null)
                    continue;
                sealed = f.sealed();
                source = f.replica();
            }
            Set<String> before = s.catalog.copias(e.id());
            s.repairs++;
            try {
                s.replicate(sealed, 1);
            } finally {
                s.repairs--;
            }
            for (String id : s.catalog.copias(e.id()))
                if (!before.contains(id))
                    s.log("REPARACAO;" + e.id() + ";" + source + ";" + id);
        }
    }

    void removerExcesso() throws Exception {
        for (var e : s.catalog.all()) {
            var copies = s.catalog.copiasNaoMortas(e.id(), s.registry);
            if (copies.size() <= s.r)
                continue;
            s.log("EXCESSO;" + e.id());
            var candidates = s.registry.all().stream().filter(n -> copies.contains(n.id()) && n.estado().equals("VIVA"))
                    .sorted(Comparator.comparingLong(ReplicaRegistry.Info::livre)).limit(copies.size() - s.r).toList();
            for (var n : candidates) {
                s.hub.publish("tpf-r-" + n.id(), "DELETE;" + e.id());
                s.catalog.removerReplica(e.id(), n.id());
                s.log("REMOVIDO;" + e.id() + ";" + n.id());
            }
        }
    }

    synchronized void prepare(Sealed sealed) throws IOException {
        byte[] b = sealed.cifrado();
        StringBuilder rows = new StringBuilder();
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int n = Math.min(b.length, Wire.DESAFIO_BYTES), start = rng.nextInt(b.length - n + 1);
            byte[] nonce = new byte[32];
            rng.nextBytes(nonce);
            byte[] combined = Arrays.copyOf(nonce, nonce.length + n);
            System.arraycopy(b, start, combined, nonce.length, n);
            rows.append(sealed.id()).append(';').append(start).append(';').append(n).append(';').append(Wire.b64(nonce))
                    .append(';').append(Wire.hash(combined)).append('\n');
        }
        Files.writeString(challenges, rows, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    void desafiarPosse() throws Exception {
        String[] chosen = null;
        String replica = null;
        synchronized (this) {
            if (!Files.exists(challenges))
                return;
            List<String> lines = new ArrayList<>(Files.readAllLines(challenges));
            Collections.shuffle(lines, rng);
            for (String line : lines) {
                String[] f = Wire.fields(line);
                var copies = new ArrayList<>(s.catalog.copiasNaoMortas(f[0], s.registry));
                copies.removeIf(id -> s.registry.all().stream().noneMatch(n -> n.id().equals(id) && n.estado().equals("VIVA")));
                if (copies.isEmpty())
                    continue;
                chosen = f;
                replica = copies.get(rng.nextInt(copies.size()));
                lines.remove(line);
                Disk.atomic(challenges, String.join("\n", lines) + (lines.isEmpty() ? "" : "\n"));
                break;
            }
        }
        if (chosen == null)
            return;
        final String[] f = chosen;
        String[] response = s.request(replica, "POSSE", p -> "POSSE?;" + p + ";" + String.join(";", f[0], f[1], f[2],
                f[3]));
        if (response == null || response.length != 4 || !response[3].equals(f[4])) {
            s.log("POSSE_FALHOU;" + f[0] + ";" + replica);
            s.invalidCopies.add(f[0] + "|" + replica);
            s.catalog.removerReplica(f[0], replica);
        }
    }

    void publicarManifesto() throws Exception {
        long now = System.currentTimeMillis(), revision = s.catalog.revision();
        if (revision == published && now - last < Wire.MANIFESTO_MS)
            return;
        long v = s.version + 1;
        byte[] content = ("manifesto;" + v + "\n" + new String(s.catalog.paraManifesto(), StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8);
        Sealed m = ChunkCrypto.seal(s.key, content);
        Disk.atomic(s.dir.resolve("manifesto-versao.txt"), Long.toString(v));
        s.version = v;
        String msg = Wire.manifest(v, m);
        for (var n : s.registry.all())
            if (n.estado().equals("VIVA"))
                s.hub.publish("tpf-r-" + n.id(), msg);
        s.log("MANIFESTO;" + v);
        published = revision;
        last = now;
    }

    void onInventario(String replica, Set<String> ids) throws IOException {
        Set<String> known = new HashSet<>();
        for (var e : s.catalog.all())
            if (e.replicas().contains(replica))
                known.add(e.id());
        onInventario(replica, ids, known);
    }

    void onInventario(String replica, Set<String> ids, Set<String> confirmedAtReceipt) throws IOException {
        for (String id : confirmedAtReceipt)
            if (!ids.contains(id))
                s.catalog.removerReplica(id, replica);
        for (String id : ids) {
            if (s.catalog.get(id) != null) {
                if (!s.invalidCopies.contains(id + "|" + replica))
                    s.catalog.adicionarReplica(id, replica);
            } else if (!s.recovering)
                s.hub.publish("tpf-r-" + replica, "DELETE;" + id);
        }
    }
}
