package tpf;

import java.net.InetSocketAddress;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.function.BiConsumer;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

public final class PubSubHub extends WebSocketServer {
    private final java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(1);
    private volatile Exception startupError;
    void awaitStart() throws Exception {
        if (!started.await(5, java.util.concurrent.TimeUnit.SECONDS))
            throw new java.io.IOException("Timeout no arranque do hub");
        if (startupError != null)
            throw startupError;
    }

    private static class Session {
        String id, nonce, token, key;
        boolean auth;
        Set<String> topics = new HashSet<>();
    }

    private final Map<WebSocket, Session> sessions = new HashMap<>();
    private final Map<String, String> keys = new TreeMap<>();
    private final Map<String, Long> tokens = new HashMap<>();
    private final SecureRandom rng = new SecureRandom();
    private final Path file, events;
    private final BiConsumer<String, String> receiver;
    PubSubHub(Path dir, BiConsumer<String, String> receiver) throws Exception {
        super(new InetSocketAddress(Wire.PORTO));
        this.receiver = receiver;
        file = dir.resolve("replicas.txt");
        events = dir.resolve("eventos-lider.txt");
        if (Files.exists(file))
            for (String line : Files.readAllLines(file)) {
                if (!line.isBlank()) {
                    String[] f = Wire.fields(line);
                    keys.put(f[0], f[1]);
                }
            }
        setReuseAddr(true);
    }

    private String random() {
        byte[] b = new byte[32];
        rng.nextBytes(b);
        return Wire.b64(b);
    }

    public synchronized String gerarToken() {
        String t = random();
        tokens.put(t, System.currentTimeMillis() + Wire.TOKEN_VALIDADE_MS);
        return t;
    }

    private void save() throws Exception {
        StringBuilder b = new StringBuilder();
        keys.forEach((k, v) -> b.append(k).append(';').append(v).append('\n'));
        Disk.atomic(file, b.toString());
    }

    public synchronized void remove(String id) throws Exception {
        keys.remove(id);
        save();
        for (var e : new ArrayList<>(sessions.entrySet()))
            if (id.equals(e.getValue().id))
                e.getKey().close();
    }

    public synchronized Set<String> registered() {
        return Set.copyOf(keys.keySet());
    }

    @Override
    public synchronized void onOpen(WebSocket ws, ClientHandshake h) {
        sessions.put(ws, new Session());
    }

    @Override
    public synchronized void onClose(WebSocket ws, int code, String reason, boolean remote) {
        sessions.remove(ws);
    }

    @Override
    public void onError(WebSocket ws, Exception e) {
        if (started.getCount() > 0) {
            startupError = e;
            started.countDown();
        }
        Disk.event(events, "ERRO;hub;" + e.getClass().getSimpleName());
    }

    @Override
    public void onStart() {
        Disk.event(events, "HUB;" + getPort());
        started.countDown();
    }

    @Override
    public void onMessage(WebSocket ws, String message) {
        String id = null, payload = null;
        try {
            synchronized (this) {
                Session s = sessions.get(ws);
                if (s == null)
                    throw new IllegalArgumentException();
                String[] f = Wire.fields(message);
                if (s.id == null) {
                    if (!f[0].equals("OLA") || (f.length != 2 && f.length != 4) || !Wire.id(f[1]))
                        throw new IllegalArgumentException();
                    s.id = f[1];
                    s.key = keys.get(s.id);
                    if (s.key == null) {
                        if (f.length != 4 || tokens.getOrDefault(f[3], 0L) < System.currentTimeMillis())
                            throw new IllegalArgumentException();
                        s.key = f[2];
                        s.token = f[3];
                    } else if (f.length == 4 && !s.key.equals(f[2]))
                        throw new IllegalArgumentException();
                    s.nonce = random();
                    ws.send("DESAFIO;" + s.nonce);
                    return;
                }
                if (!s.auth) {
                    if (f.length != 3 || !f[0].equals("PROVA") || !s.id.equals(f[1]) || s.nonce == null)
                        throw new IllegalArgumentException();
                    String nonce = s.nonce;
                    s.nonce = null;
                    Signature sig = Signature.getInstance("Ed25519");
                    sig.initVerify(KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(Wire.bytes(s.key))));
                    sig.update(("tpf-registo|" + s.id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
                    if (!sig.verify(Wire.bytes(f[2])))
                        throw new IllegalArgumentException();
                    if (s.token != null) {
                        if (keys.containsKey(s.id) || tokens.getOrDefault(s.token, 0L) < System.currentTimeMillis())
                            throw new IllegalArgumentException();
                        keys.put(s.id, s.key);
                        try {
                            save();
                        } catch (Exception e) {
                            keys.remove(s.id);
                            throw e;
                        }
                        tokens.remove(s.token);
                    } else if (!s.key.equals(keys.get(s.id)))
                        throw new IllegalArgumentException();
                    for (var e : new ArrayList<>(sessions.entrySet()))
                        if (e.getKey() != ws && e.getValue().auth && s.id.equals(e.getValue().id))
                            e.getKey().close();
                    s.auth = true;
                    ws.send("OK");
                    return;
                }
                if (f[0].equals("SUB") && f.length == 2 && (f[1].equals("tpf-r-" + s.id) || f[1].equals("tpf-ctl"))) {
                    s.topics.add(f[1]);
                    return;
                }
                String[] p = message.split(";", 3);
                if (p.length != 3 || !p[0].equals("PUB") || !p[1].equals("tpf-lider") || !s.key.equals(keys.get(s.id)))
                    throw new IllegalArgumentException();
                String[] data = Wire.fields(p[2]);
                if (!data[0].equals("MANIFESTO") && (data.length < 2 || !data[1].equals(s.id))) {
                    Disk.event(events, "ACK-REJEITADO;" + s.id + ";identidade");
                    throw new IllegalArgumentException();
                }
                id = s.id;
                payload = p[2];
            }
            receiver.accept(id, payload);
        } catch (Exception e) {
            Disk.event(events, "ERRO;protocolo");
            ws.close(1008, "protocolo");
        }
    }

    public synchronized void publish(String topic, String message) {
        for (var e : sessions.entrySet())
            if (e.getValue().auth && e.getValue().topics.contains(topic) && e.getKey().isOpen())
                e.getKey().send(message);
    }
}
