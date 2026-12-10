package tpf;

import java.nio.file.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

public final class Catalog {
    public record EntradaCatalogo(String id, long lsnDe, long lsnAte, long tamanho, Set<String> replicas, String estado) {
        public EntradaCatalogo {
            replicas = Set.copyOf(replicas);
        }
    }

    private Path file;
    private final Map<String, EntradaCatalogo> entries = new LinkedHashMap<>();
    private int r = Wire.R;
    private long revision;
    public Catalog(Path file) throws IOException {
        this.file = file;
        if (Files.exists(file))
            entries.putAll(parse(Files.readString(file)));
    }

    private static Map<String, EntradaCatalogo> parse(String text) {
        Map<String, EntradaCatalogo> m = new LinkedHashMap<>();
        for (String line : text.split("\\R")) {
            if (line.isBlank())
                continue;
            String[] f = Wire.fields(line);
            if (f.length != 6 || !Wire.chunk(f[0]))
                throw new IllegalArgumentException("catálogo inválido");
            long de = Long.parseLong(f[1]), ate = Long.parseLong(f[2]), size = Long.parseLong(f[3]);
            if (de < 1 || ate < de || size < 1)
                throw new IllegalArgumentException("intervalo inválido");
            Set<String> ids = f[4].isEmpty() ? Set.of() : Set.of(f[4].split(","));
            if (ids.stream().anyMatch(x -> !Wire.id(x)) || !Set.of("SELADO", "DURAVEL").contains(f[5]))
                throw new IllegalArgumentException("entrada inválida");
            if (m.putIfAbsent(f[0], new EntradaCatalogo(f[0], de, ate, size, ids, f[5])) != null)
                throw new IllegalArgumentException("duplicado");
        }
        return m;
    }

    public synchronized List<EntradaCatalogo> all() {
        return List.copyOf(entries.values());
    }

    public synchronized EntradaCatalogo get(String id) {
        return entries.get(id);
    }

    public synchronized long revision() {
        return revision;
    }

    public synchronized void fator(int n) throws IOException {
        if (n < 1)
            throw new IllegalArgumentException("R positivo");
        r = n;
    }

    public synchronized void adicionar(String id, long de, long ate, long size) throws IOException {
        if (entries.containsKey(id))
            return;
        entries.put(id, new EntradaCatalogo(id, de, ate, size, Set.of(), "SELADO"));
        gravarAtomico();
    }

    public synchronized void confirmar(String id, String replica) throws IOException {
        adicionarReplica(id, replica);
    }

    public synchronized void adicionarReplica(String id, String replica) throws IOException {
        change(id, replica, true);
    }

    public synchronized void removerReplica(String id, String replica) throws IOException {
        change(id, replica, false);
    }

    private void change(String id, String replica, boolean add) throws IOException {
        var e = entries.get(id);
        if (e == null)
            return;
        var copies = new TreeSet<>(e.replicas());
        if (!(add ? copies.add(replica) : copies.remove(replica)))
            return;
        String state = e.estado().equals("DURAVEL") || copies.size() >= Math.max(Wire.W_MIN, r / 2 + 1) ? "DURAVEL" : "SELADO";
        entries.put(id, new EntradaCatalogo(id, e.lsnDe(), e.lsnAte(), e.tamanho(), copies, state));
        gravarAtomico();
    }

    public synchronized Set<String> copias(String id) {
        var e = get(id);
        return e == null ? Set.of() : e.replicas();
    }

    public synchronized List<EntradaCatalogo> chunksEntre(long de, long ate) {
        return all().stream().filter(e -> e.lsnDe() <= ate && e.lsnAte() >= de).sorted(Comparator.comparingLong(EntradaCatalogo::lsnDe))
                .toList();
    }

    public synchronized byte[] paraManifesto() {
        StringBuilder s = new StringBuilder();
        for (var e : entries.values())
            s.append(e.id()).append(';').append(e.lsnDe()).append(';').append(e.lsnAte()).append(';').append(e.tamanho())
                    .append(';').append(String.join(",", new TreeSet<>(e.replicas()))).append(';').append(e.estado())
                    .append('\n');
        return s.toString().getBytes(StandardCharsets.UTF_8);
    }

    public synchronized void deManifesto(byte[] b) throws IOException {
        var m = parse(new String(b, StandardCharsets.UTF_8));
        entries.clear();
        entries.putAll(m);
        gravarAtomico();
    }

    public synchronized void finishRecovery(Path target) throws IOException {
        Disk.atomic(target, paraManifesto());
        Files.deleteIfExists(file);
        file = target;
    }

    public synchronized void removeEntry(String id) throws IOException {
        if (entries.remove(id) != null)
            gravarAtomico();
    }

    public synchronized void gravarAtomico() throws IOException {
        Disk.atomic(file, paraManifesto());
        revision++;
    }

    public Set<String> copiasNaoMortas(String id, ReplicaRegistry registry) {
        var s = new TreeSet<>(copias(id));
        s.removeIf(x -> !registry.available(x));
        return s;
    }
}
