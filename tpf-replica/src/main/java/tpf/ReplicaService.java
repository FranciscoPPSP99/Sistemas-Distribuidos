package tpf;

import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.*;
import java.security.spec.*;
import java.util.*;
import java.util.concurrent.*;

public final class ReplicaService implements WebSocket.Listener {
    private final String id, url, token;
    private final long quota;
    private final Path dir, events;
    private final KeyPair keys;
    private long used, version;
    private String manifest;
    private boolean registered;
    private volatile boolean auth, connected;
    private volatile WebSocket ws;
    private final StringBuilder fragments = new StringBuilder();
    private CompletableFuture<Void> closed;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    ReplicaService(String id, String url, long quota, String token) throws Exception {
        if (!Wire.id(id) || quota < 0)
            throw new IllegalArgumentException();
        this.id = id;
        this.url = url;
        this.quota = quota;
        this.token = token;
        dir = Files.createDirectories(Path.of("dados-" + id));
        events = dir.resolve("eventos-" + id + ".txt");
        Path priv = dir.resolve("privada.key"), pub = dir.resolve("publica.key");
        if (Files.exists(priv)) {
            var k = KeyFactory.getInstance("Ed25519");
            keys = new KeyPair(k.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(pub))), k.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(priv))));
        } else {
            keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            Disk.atomic(priv, keys.getPrivate().getEncoded());
            if (Files.getFileStore(priv).supportsFileAttributeView("posix"))
                Files.setPosixFilePermissions(priv, PosixFilePermissions.fromString("rw-------"));
            Disk.atomic(pub, keys.getPublic().getEncoded());
        }
        registered = Files.exists(dir.resolve("registada"));
        if (Files.exists(dir.resolve("manifesto.bin"))) {
            manifest = Files.readString(dir.resolve("manifesto.bin"));
            version = Long.parseLong(Wire.fields(manifest)[1]);
        }
        recount();
        Disk.event(events, "QUOTA_TOTAL;" + quota);
        timer.scheduleAtFixedRate(() -> {
            try {
                heartbeat();
            } catch (Exception ignored) {
            }
        }, 0, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    private synchronized void recount() throws Exception {
        try (var files = Files.list(dir)) {
            used = files.filter(p -> p.getFileName().toString().matches("[0-9a-f]{64}\\.bin")).mapToLong(p -> {
                try {
                    return Files.size(p);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).sum();
        }
    }

    private synchronized void send(String msg) {
        if (ws != null && !ws.isOutputClosed())
            ws.sendText(msg, true).join();
    }

    private void pub(String msg) {
        send("PUB;tpf-lider;" + msg);
    }

    private synchronized void heartbeat() {
        if (auth)
            pub("HB;" + id + ";" + used + ";" + quota + ";" + version);
    }

    private void inventory(String request) throws Exception {
        List<String> ids;
        try (var stream = Files.list(dir)) {
            ids = stream.map(p -> p.getFileName().toString()).filter(x -> x.matches("[0-9a-f]{64}\\.bin")).map(x -> x.substring(0,
                    64)).filter(x -> Files.exists(dir.resolve(x + ".hdr"))).sorted().toList();
        }
        pub("INVENTARIO;" + id + ";" + request + ";" + ids.size() + ";" + String.join(",", ids));
    }

    @Override
    public void onOpen(WebSocket socket) {
        ws = socket;
        send("OLA;" + id + (registered ? "" : ";" + Wire.b64(keys.getPublic().getEncoded()) + ";" + (token == null ? "" : token)));
        socket.request(1);
    }

    @Override
    public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
        try {
            fragments.append(data);
            if (last) {
                String msg = fragments.toString();
                fragments.setLength(0);
                handle(msg);
            }
        } catch (Exception e) {
            Disk.event(events, "ERRO;" + e.getClass().getSimpleName());
        }
        socket.request(1);
        return null;
    }

    private synchronized void handle(String msg) throws Exception {
        String[] f = Wire.fields(msg);
        switch (f[0]) {
            case "DESAFIO" -> {
                Signature s = Signature.getInstance("Ed25519");
                s.initSign(keys.getPrivate());
                s.update(("tpf-registo|" + id + "|" + f[1]).getBytes(StandardCharsets.UTF_8));
                send("PROVA;" + id + ";" + Wire.b64(s.sign()));
            }
            case "OK" -> {
                registered = true;
                Disk.atomic(dir.resolve("registada"), "ok");
                send("SUB;tpf-r-" + id);
                send("SUB;tpf-ctl");
                auth = true;
                connected = true;
                Disk.event(events, "LIGADO");
                heartbeat();
                inventory("0");
            }
            case "STORE" -> {
                if (!Wire.chunk(f[1]))
                    throw new IllegalArgumentException();
                byte[] b = Wire.bytes(f[3]);
                if (!Wire.hash(b).equals(f[1]))
                    throw new IllegalArgumentException();
                String h = new String(Wire.bytes(f[2]), StandardCharsets.UTF_8);
                Sealed s = Wire.sealed(f[1], h, b);
                Path path = dir.resolve(f[1] + ".bin");
                boolean exists = Files.exists(path);
                if (exists && Wire.hash(Files.readAllBytes(path)).equals(f[1]) && Files.exists(dir.resolve(f[1] + ".hdr"))) {
                    pub("ACK;" + id + ";" + f[1] + ";" + f[1]);
                    break;
                }
                long previous = exists ? Files.size(path) : 0;
                if (used - previous + b.length > quota) {
                    Disk.event(events, "QUOTA;" + f[1]);
                    break;
                }
                if (Boolean.getBoolean("tpf.falha3"))
                    pub("ACK;" + id + ";" + f[1] + ";" + f[1]);
                Disk.save(dir, s);
                recount();
                Disk.event(events, "STORE;" + f[1]);
                if (!Boolean.getBoolean("tpf.falha3"))
                    pub("ACK;" + id + ";" + f[1] + ";" + f[1]);
            }
            case "FETCH" -> {
                if (!Wire.chunk(f[2]) || !Files.exists(dir.resolve(f[2] + ".bin")))
                    break;
                Sealed s = Disk.read(dir, f[2]);
                pub("DATA;" + id + ";" + f[1] + ";" + s.id() + ";" + Wire.header(s) + ";" + Wire.b64(s.cifrado()));
            }
            case "DELETE" -> {
                if (!Wire.chunk(f[1]))
                    throw new IllegalArgumentException();
                Files.deleteIfExists(dir.resolve(f[1] + ".bin"));
                Files.deleteIfExists(dir.resolve(f[1] + ".hdr"));
                recount();
                Disk.event(events, "REMOVIDO;" + f[1]);
                heartbeat();
            }
            case "MANIFESTO" -> {
                long v = Long.parseLong(f[1]);
                if (v > version) {
                    Disk.atomic(dir.resolve("manifesto.bin"), msg);
                    manifest = msg;
                    version = v;
                }
            }
            case "MANIFESTO?" -> {
                if (manifest != null)
                    pub(manifest);
            }
            case "INVENTARIO?" -> inventory(f[1]);
            case "POSSE?" -> {
                if (!Wire.chunk(f[2]))
                    throw new IllegalArgumentException();
                byte[] b = Files.readAllBytes(dir.resolve(f[2] + ".bin"));
                int start = Integer.parseInt(f[3]), n = Integer.parseInt(f[4]);
                if (start < 0 || n < 1 || start > b.length - n)
                    throw new IllegalArgumentException();
                byte[] nonce = Wire.bytes(f[5]);
                byte[] combined = Arrays.copyOf(nonce, nonce.length + n);
                System.arraycopy(b, start, combined, nonce.length, n);
                pub("POSSE;" + id + ";" + f[1] + ";" + Wire.hash(combined));
            }
            default -> throw new IllegalArgumentException();
        }
    }

    @Override
    public CompletionStage<?> onClose(WebSocket w, int code, String reason) {
        auth = false;
        closed.complete(null);
        return null;
    }

    @Override
    public void onError(WebSocket w, Throwable e) {
        auth = false;
        closed.complete(null);
    }

    private void run() throws Exception {
        long delay = Wire.BACKOFF_MIN_MS;
        while (true) {
            closed = new CompletableFuture<>();
            connected = false;
            try {
                HttpClient.newHttpClient().newWebSocketBuilder().buildAsync(URI.create(url), this).join();
                closed.join();
                if (connected)
                    delay = Wire.BACKOFF_MIN_MS;
            } catch (Exception e) {
                Disk.event(events, "ERRO;ligacao");
            } finally {
                auth = false;
                if (ws != null)
                    ws.abort();
            }
            Disk.event(events, "DESLIGADO");
            Disk.event(events, "RELIGAR " + delay);
            Thread.sleep(delay);
            delay = Math.min(Wire.BACKOFF_MAX_MS, delay * 2);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4)
            throw new IllegalArgumentException("ReplicaService <id> <url> <quotaBytes> [token]");
        new ReplicaService(args[0], args[1], Long.parseLong(args[2]), args.length == 4 ? args[3] : null).run();
    }
}
