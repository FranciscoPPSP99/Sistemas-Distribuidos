package tpf;

import java.util.*;
import java.nio.file.*;
import java.io.*;
import java.nio.charset.StandardCharsets;

public final class Recovery {
    private final Replication s;
    Recovery(Replication s) {
        this.s = s;
    }

    record Result(List<Registo> records, List<String> used, List<String> failures, List<String> missing) {
    }

    record Fetched(Sealed sealed, String replica, List<Registo> records) {
    }

    Fetched pedirChunk(String id, List<String> failures) throws Exception {
        var copies = s.catalog.copias(id);
        var candidates = s.registry.all().stream().filter(n -> copies.contains(n.id()) && s.registry.available(n.id()))
                .sorted(Comparator.comparingLong(ReplicaRegistry.Info::intervalo)).toList();
        for (var n : candidates) {
            String[] f = s.request(n.id(), "DATA", p -> "FETCH;" + p + ";" + id);
            if (f == null)
                continue;
            try {
                if (!id.equals(f[3]))
                    throw new IllegalArgumentException();
                Sealed sealed = Wire.sealed(id, String.join(";", f[4], f[5], f[6]), Wire.bytes(f[7]));
                List<Registo> records = Chunk.ler(ChunkCrypto.open(s.key, sealed));
                var e = s.catalog.get(id);
                if (records.isEmpty() || records.get(0).lsn() != e.lsnDe() || records.get(records.size() - 1).lsn() != e.lsnAte())
                    throw new IllegalArgumentException("intervalo");
                long expected = e.lsnDe();
                for (var r : records)
                    if (r.lsn() != expected++)
                        throw new IllegalArgumentException("LSN");
                return new Fetched(sealed, n.id(), records);
            } catch (Exception e) {
                s.log("INTEGRIDADE;" + id + ";" + n.id());
                failures.add(id + "/" + n.id());
                s.invalidCopies.add(id + "|" + n.id());
                s.catalog.removerReplica(id, n.id());
            }
        }
        return null;
    }

    public List<Registo> recuperar(long de, long ate) throws Exception {
        return detailed(de, ate).records();
    }

    Result detailed(long de, long ate) throws Exception {
        if (de < 1 || ate < de)
            throw new IllegalArgumentException("intervalo inválido");
        TreeMap<Long, Registo> records = new TreeMap<>();
        List<String> used = new ArrayList<>(), failed = new ArrayList<>(), missing = new ArrayList<>();
        for (var e : s.catalog.chunksEntre(de, ate)) {
            var f = pedirChunk(e.id(), failed);
            if (f == null) {
                s.log("ERRO;chunk em falta;" + e.id());
                continue;
            }
            used.add(f.replica());
            for (var r : f.records())
                if (r.lsn() >= de && r.lsn() <= ate)
                    records.put(r.lsn(), r);
        }
        long cursor = de;
        for (long l : records.keySet()) {
            if (l > cursor)
                missing.add(cursor + ".." + (l - 1));
            if (l == Long.MAX_VALUE)
                return new Result(List.copyOf(records.values()), used, failed, missing);
            cursor = l + 1;
        }
        if (cursor <= ate)
            missing.add(cursor + ".." + ate);
        return new Result(List.copyOf(records.values()), used, failed, missing);
    }

    public void recuperarTudo() throws Exception {
        long deadline = System.currentTimeMillis() + Wire.ESPERA_MANIFESTO_MS;
        while (System.currentTimeMillis() < deadline) {
            s.hub.publish("tpf-ctl", "MANIFESTO?;" + UUID.randomUUID());
            Thread.sleep(Math.min(500, Math.max(1, deadline - System.currentTimeMillis())));
        }
        long best = -1;
        byte[] chosen = null;
        for (String msg : s.manifests) {
            try {
                String[] f = Wire.fields(msg);
                long v = Long.parseLong(f[1]);
                Sealed sealed = Wire.sealed(f[2], String.join(";", f[3], f[4], f[5]), Wire.bytes(f[6]));
                String clear = new String(ChunkCrypto.open(s.key, sealed), StandardCharsets.UTF_8);
                int split = clear.indexOf('\n');
                if (split < 0 || !clear.substring(0, split).equals("manifesto;" + v))
                    throw new IllegalArgumentException();
                if (v > best) {
                    best = v;
                    chosen = clear.substring(split + 1).getBytes(StandardCharsets.UTF_8);
                    if (Boolean.getBoolean("tpf.falha5"))
                        break;
                }
            } catch (Exception e) {
                s.log("INTEGRIDADE;manifesto");
            }
        }
        if (chosen == null)
            throw new IOException("Nenhum manifesto autenticado; recuperação interrompida");
        s.catalog.deManifesto(chosen);
        s.version = best;
        s.inventories.clear();
        deadline = System.currentTimeMillis() + Wire.ESPERA_MANIFESTO_MS;
        while (System.currentTimeMillis() < deadline) {
            s.hub.publish("tpf-ctl", "INVENTARIO?;" + UUID.randomUUID());
            Thread.sleep(Math.min(500, Math.max(1, deadline - System.currentTimeMillis())));
        }
        for (var e : s.inventories.entrySet())
            s.reconciler.onInventario(e.getKey(), e.getValue());
        TreeMap<Long, Registo> all = new TreeMap<>();
        List<Sealed> cache = new ArrayList<>();
        for (var e : s.catalog.chunksEntre(1, Long.MAX_VALUE)) {
            if (!e.estado().equals("DURAVEL")) {
                s.catalog.removeEntry(e.id());
                continue;
            }
            var f = pedirChunk(e.id(), new ArrayList<>());
            if (f == null)
                throw new IOException("Chunk durável indisponível: " + e.id());
            cache.add(f.sealed());
            for (var r : f.records())
                if (all.putIfAbsent(r.lsn(), r) != null)
                    throw new IOException("LSN duplicado");
        }
        long next = 1;
        StringBuilder log = new StringBuilder();
        for (var r : all.values()) {
            if (r.lsn() != next++)
                throw new IOException("LSN em falta na recuperação total");
            log.append(r.linha()).append('\n');
        }
        for (var sealed : cache) {
            Disk.save(s.dir.resolve("selados"), sealed);
            s.reconciler.prepare(sealed);
        }
        Disk.atomic(s.dir.resolve("registos.log"), log.toString());
        Disk.atomic(s.dir.resolve("manifesto-versao.txt"), Long.toString(best));
        s.catalog.finishRecovery(s.dir.resolve("catalogo.txt"));
        for (var inv : s.inventories.entrySet())
            for (String id : inv.getValue())
                if (s.catalog.get(id) == null)
                    s.hub.publish("tpf-r-" + inv.getKey(), "DELETE;" + id);
        s.log("RECUPERADO;" + (all.isEmpty() ? 0 : all.firstKey()) + ";" + (all.isEmpty() ? 0 : all.lastKey()) + ";" + all.size());
    }
}
