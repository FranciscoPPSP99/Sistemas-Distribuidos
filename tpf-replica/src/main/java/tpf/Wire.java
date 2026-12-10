package tpf;

import java.util.Base64;
import java.security.MessageDigest;
import java.util.HexFormat;

public final class Wire {
    private static int i(String n, int v) {
        return Integer.getInteger("tpf." + n, v);
    }

    public static final int CHUNK_MAX_BYTES = i("chunkMaxBytes", 65536),
            PAD_BYTES = i("padBytes", 4096),
            SELAGEM_MS = i("selagemMs", 5000);
    public static final int PORTO = i("porto", 8765),
            PERIODO_HB_MS = i("periodoHb", 2000),
            SUSPEITA_MS = i("suspeita", 6000),
            MORTA_MS = i("morta", 10000),
            TOKEN_VALIDADE_MS = i("tokenValidade", 600000),
            R = i("r", 3),
            W_MIN = i("wMin", 2),
            ACK_TIMEOUT_MS = i("ackTimeout", 4000),
            MAX_RONDAS = i("maxRondas", 3),
            MARGEM_BYTES = i("margemBytes", 65536),
            BACKOFF_MIN_MS = i("backoffMin", 1000),
            BACKOFF_MAX_MS = i("backoffMax", 30000);
    public static final double ALFA = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));
    public static final int RECONCILIACAO_MS = i("reconciliacao", 5000),
            MANIFESTO_MS = i("manifesto", 10000),
            ESPERA_MANIFESTO_MS = i("esperaManifesto", 10000),
            REPARACOES_POR_RONDA = i("reparacoes", 20),
            DESAFIOS_POR_CHUNK = 8,
            DESAFIO_BYTES = 1024;

    static String b64(byte[] b) {
        return Base64.getEncoder().encodeToString(b);
    }

    static byte[] bytes(String s) {
        return Base64.getDecoder().decode(s);
    }

    static String hash(byte[] b) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static String[] fields(String s) {
        return s.split(";", -1);
    }

    static boolean id(String s) {
        return s.matches("[A-Za-z0-9_-]{1,64}");
    }

    static boolean chunk(String s) {
        return s.matches("[0-9a-f]{64}");
    }

    static String header(Sealed s) {
        return s.keyVersion() + ";" + b64(s.salt()) + ";" + b64(s.nonce());
    }

    static Sealed sealed(String id, String header, byte[] bytes) {
        String[] h = fields(header.strip());
        return new Sealed(id, Integer.parseInt(h[0]), bytes(h[1]), bytes(h[2]), bytes);
    }

    static String store(Sealed s) {
        return "STORE;" + s.id() + ";" + b64(header(s).getBytes(java.nio.charset.StandardCharsets.UTF_8)) + ";" + b64(s.cifrado());
    }

    static String manifest(long v, Sealed s) {
        return "MANIFESTO;" + v + ";" + s.id() + ";" + header(s) + ";" + b64(s.cifrado());
    }

    private static String[] decode(String message, String type, int length) {
        String[] f = fields(message);
        if (f.length != length || !f[0].equals(type))
            throw new IllegalArgumentException("Mensagem inválida: " + type);
        return f;
    }

    public record Fetch(String pedido, String chunkId) {
        public String encode() {
            return "FETCH;" + pedido + ";" + chunkId;
        }

        public static Fetch decode(String msg) {
            var f = Wire.decode(msg, "FETCH", 3);
            return new Fetch(f[1], f[2]);
        }
    }

    public record Data(String replica, String pedido, Sealed sealed) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + sealed.id() + ";" + header(sealed) + ";" + b64(sealed.cifrado());
        }

        public static Data decode(String msg) {
            var f = Wire.decode(msg, "DATA", 8);
            return new Data(f[1], f[2], Wire.sealed(f[3], String.join(";", f[4], f[5], f[6]), bytes(f[7])));
        }
    }

    public record Delete(String chunkId) {
        public String encode() {
            return "DELETE;" + chunkId;
        }

        public static Delete decode(String msg) {
            return new Delete(Wire.decode(msg, "DELETE", 2)[1]);
        }
    }

    public record Manifesto(long versao, Sealed sealed) {
        public String encode() {
            return manifest(versao, sealed);
        }

        public static Manifesto decode(String msg) {
            var f = Wire.decode(msg, "MANIFESTO", 7);
            return new Manifesto(Long.parseLong(f[1]), Wire.sealed(f[2], String.join(";", f[3], f[4], f[5]), bytes(f[6])));
        }
    }

    public record ManifestoPedido(String pedido) {
        public String encode() {
            return "MANIFESTO?;" + pedido;
        }

        public static ManifestoPedido decode(String msg) {
            return new ManifestoPedido(Wire.decode(msg, "MANIFESTO?", 2)[1]);
        }
    }

    public record InventarioPedido(String pedido) {
        public String encode() {
            return "INVENTARIO?;" + pedido;
        }

        public static InventarioPedido decode(String msg) {
            return new InventarioPedido(Wire.decode(msg, "INVENTARIO?", 2)[1]);
        }
    }

    public record Inventario(String replica, String pedido, java.util.List<String> chunks) {
        public Inventario {
            chunks = java.util.List.copyOf(chunks);
        }
        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunks.size() + ";" + String.join(",", chunks);
        }

        public static Inventario decode(String msg) {
            var f = Wire.decode(msg, "INVENTARIO", 5);
            var list = f[4].isEmpty() ? java.util.List.<String> of() : java.util.List.of(f[4].split(","));
            if (Integer.parseInt(f[3]) != list.size())
                throw new IllegalArgumentException("Inventário inválido");
            return new Inventario(f[1], f[2], list);
        }
    }

    public record PossePedido(String pedido, String chunkId, int inicio, int comprimento, String nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + nonce;
        }

        public static PossePedido decode(String msg) {
            var f = Wire.decode(msg, "POSSE?", 6);
            return new PossePedido(f[1], f[2], Integer.parseInt(f[3]), Integer.parseInt(f[4]), f[5]);
        }
    }

    public record Posse(String replica, String pedido, String sha256) {
        public String encode() {
            return "POSSE;" + replica + ";" + pedido + ";" + sha256;
        }

        public static Posse decode(String msg) {
            var f = Wire.decode(msg, "POSSE", 4);
            return new Posse(f[1], f[2], f[3]);
        }
    }
}
