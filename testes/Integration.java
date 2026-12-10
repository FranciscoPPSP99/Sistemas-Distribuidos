package tpf;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public class Integration {
    static void waitFor(java.util.function.BooleanSupplier condition, int seconds) throws Exception {
        long end = System.currentTimeMillis() + seconds * 1000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > end)
                throw new AssertionError("timeout");
            Thread.sleep(100);
        }
    }

    public static void main(String[] args) throws Exception {
        Path root = Files.createTempDirectory("e204-it-"), leader = Files.createDirectory(root.resolve("leader"));
        byte[] key = new byte[32];
        new java.security.SecureRandom().nextBytes(key);
        List<Process> processes = new ArrayList<>();
        Replication s = new Replication(leader, key, false);
        var clock = Executors.newSingleThreadScheduledExecutor();
        try {
            s.start();
            for (String id : List.of("A", "B", "C", "D")) {
                Path d = Files.createDirectory(root.resolve(id));
                var p = new ProcessBuilder("java", "-Dtpf.periodoHb=200", "-cp", System.getProperty("replica.cp"), "tpf.ReplicaService",
                        id, "ws://127.0.0.1:" + Wire.PORTO, "10000000", s.hub.gerarToken()).directory(d.toFile()).redirectErrorStream(true)
                        .redirectOutput(d.resolve("output.log").toFile()).start();
                processes.add(p);
            }
            waitFor(() -> s.registry.all().size() == 4, 12);
            System.out.println("PASS registo + heartbeat 4 réplicas");
            Arquivo a = new Arquivo(leader, key, clock, s);
            for (int i = 1; i <= 30; i++)
                a.registar("a", "c", "registo " + i);
            waitFor(() -> !s.catalog.all().isEmpty() && s.catalog.all().stream().allMatch(e -> e.replicas().size() == 3),
                    12);
            System.out.println("PASS escrita R=3");
            var records = s.recovery.recuperar(1, 30);
            if (records.size() != 30)
                throw new AssertionError("registos=" + records.size());
            System.out.println("PASS recuperar 1..30 via FETCH");
            String id = s.catalog.all().get(0).replicas().iterator().next();
            processes.get(id.charAt(0) - 'A').destroyForcibly();
            waitFor(() -> !s.registry.available(id), 10);
            waitFor(() -> s.catalog.all().stream().allMatch(e -> s.catalog.copiasNaoMortas(e.id(), s.registry).size() == 3),
                    15);
            System.out.println("PASS reparação após MORTA");
            waitFor(() -> s.version > 0, 5);
            Thread.sleep(1000);
            System.out.println("PASS manifesto publicado v" + s.version);
            s.config(2);
            waitFor(() -> s.catalog.all().stream().allMatch(e -> s.catalog.copiasNaoMortas(e.id(), s.registry).size() == 2),
                    10);
            s.config(3);
            waitFor(() -> s.catalog.all().stream().allMatch(e -> s.catalog.copiasNaoMortas(e.id(), s.registry).size() == 3),
                    10);
            System.out.println("PASS alteração R=2 e R=3");
            Thread.sleep(1500);
            Path restored = Files.createDirectory(root.resolve("restored"));
            Files.copy(leader.resolve("replicas.txt"), restored.resolve("replicas.txt"));
            s.close();
            clock.shutdownNow();
            Thread.sleep(1000);
            try (Replication second = new Replication(restored, key, true)) {
                second.start();
                if (Files.readAllLines(restored.resolve("registos.log")).size() != 30)
                    throw new AssertionError("total");
                if (second.recovery.recuperar(1, 30).size() != 30)
                    throw new AssertionError("fetch after total");
                System.out.println("PASS recuperação total com catálogo perdido");
            }
            System.out.println("PASTA " + root);
        } finally {
            s.close();
            clock.shutdownNow();
            for (Process p : processes)
                p.destroyForcibly();
        }
    }
}
