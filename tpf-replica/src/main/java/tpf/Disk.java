package tpf;

import java.io.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;

final class Disk {
    static void atomic(Path p, byte[] b) throws IOException {
        p = p.toAbsolutePath();
        Path t = Files.createTempFile(p.getParent(), ".tpf-", ".tmp");
        try {
            Files.write(t, b);
            try (var c = java.nio.channels.FileChannel.open(t, StandardOpenOption.WRITE)) {
                c.force(true);
            }
            Files.move(t, p, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(t);
        }
    }

    static void atomic(Path p, String s) throws IOException {
        atomic(p, s.getBytes(StandardCharsets.UTF_8));
    }

    static synchronized void event(Path p, String s) {
        try {
            Files.writeString(p, java.time.Instant.now() + ";" + s + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static Sealed read(Path dir, String id) throws IOException {
        if (!Wire.chunk(id))
            throw new IOException("chunkId inválido");
        return Wire.sealed(id, Files.readString(dir.resolve(id + ".hdr")), Files.readAllBytes(dir.resolve(id + ".bin")));
    }

    static void save(Path dir, Sealed s) throws IOException {
        Files.createDirectories(dir);
        atomic(dir.resolve(s.id() + ".hdr"), Wire.header(s) + "\n");
        atomic(dir.resolve(s.id() + ".bin"), s.cifrado());
    }
}
