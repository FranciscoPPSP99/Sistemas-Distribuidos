package tpf;

import java.nio.file.*;
import java.util.*;
import java.util.regex.*;
import java.time.*;

/** Relatório offline. A referência é opcional; não presume que dados ausentes nunca existiram. */
public final class ArquivoCheck {
    private static List<String> lines(Path p) throws Exception {
        return Files.exists(p) ? Files.readAllLines(p) : List.of();
    }

    private static List<Registo> records(Path p) throws Exception {
        return lines(p).stream().filter(x -> !x.isBlank()).map(Registo::ler).toList();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2)
            throw new IllegalArgumentException("ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
        Path leader = Path.of(args[0]);
        List<Path> replicas = new ArrayList<>();
        Path failures = null;
        for (int i = 1; i < args.length; i++) {
            Path p = Path.of(args[i]);
            if (Files.isDirectory(p))
                replicas.add(p);
            else if (i == args.length - 1)
                failures = p;
            else
                throw new IllegalArgumentException("Pasta inválida: " + p);
        }
        Catalog catalog = new Catalog(leader.resolve("catalogo.txt"));
        List<Registo> finalRecords = records(leader.resolve("registos.log"));
        List<String> events = lines(leader.resolve("eventos-lider.txt"));
        System.out.println("=== Durabilidade ===");
        Path reference = leader.resolve("registos-referencia.log");
        if (!Files.exists(reference))
            System.out.println("Sem registos-referencia.log: perdas não calculáveis.");
        else {
            Set<Long> recovered = new HashSet<>();
            finalRecords.forEach(r -> recovered.add(r.lsn()));
            Map<String, long[]> sealed = new HashMap<>();
            Set<String> durable = new HashSet<>();
            List<String> refEvents = lines(leader.resolve("eventos-referencia.txt"));
            if (refEvents.isEmpty())
                refEvents = events;
            Pattern pattern = Pattern.compile("SELADO;chunkId=([0-9a-f]{64}) lsn=(\\d+)\\.\\.(\\d+)");
            for (String line : refEvents) {
                Matcher m = pattern.matcher(line);
                if (m.find())
                    sealed.put(m.group(1), new long[] {
                        Long.parseLong(m.group(2)), Long.parseLong(m.group(3))
                    });
                if (line.contains(";DURAVEL "))
                    durable.add(line.substring(line.indexOf(";DURAVEL ") + 9).strip());
            }
            long never = 0, notDurable = 0, lostDurable = 0;
            for (Registo r : records(reference))
                if (!recovered.contains(r.lsn())) {
                    String id = sealed.entrySet().stream().filter(e -> e.getValue()[0] <= r.lsn() && r.lsn() <= e.getValue()[1])
                            .map(Map.Entry::getKey).findFirst().orElse(null);
                    if (id == null)
                        never++;
                    else if (durable.contains(id))
                        lostDurable++;
                    else
                        notDurable++;
                }
            System.out.printf("Nunca selados=%d; selados sem DURAVEL=%d; DURAVEL perdidos=%d%n", never, notDurable, lostDurable);
        }
        System.out.println("=== Replicação final ===");
        Map<String, Set<String>> actual = new TreeMap<>();
        Map<String, Long> used = new TreeMap<>(), quotas = new TreeMap<>();
        for (Path p : replicas) {
            String id = p.getFileName().toString().replaceFirst("^dados-", "");
            long size = 0;
            try (var fs = Files.list(p)) {
                for (Path f : fs.filter(x -> x.getFileName().toString().matches("[0-9a-f]{64}\\.bin")).toList()) {
                    String chunk = f.getFileName().toString().substring(0, 64);
                    size += Files.size(f);
                    if (Files.exists(p.resolve(chunk + ".hdr")))
                        actual.computeIfAbsent(chunk, x -> new TreeSet<>()).add(id);
                    if (!Wire.hash(Files.readAllBytes(f)).equals(chunk))
                        System.out.println("HASH INCORRETO: " + id + " " + chunk);
                }
            }
            used.put(id, size);
            for (String line : lines(p.resolve("eventos-" + id + ".txt")))
                if (line.contains(";QUOTA_TOTAL;"))
                    quotas.put(id, Long.parseLong(line.substring(line.lastIndexOf(';') + 1)));
        }
        int low = 0, equal = 0, high = 0;
        for (var e : catalog.all()) {
            Set<String> observed = actual.getOrDefault(e.id(), Set.of());
            int count = observed.size();
            if (count < Wire.R)
                low++;
            else if (count == Wire.R)
                equal++;
            else
                high++;
            System.out.println(e.id() + " catálogo=" + e.replicas() + " disco=" + observed + (observed.equals(e.replicas()) ? "" : " DIVERGÊNCIA"));
        }
        for (String id : actual.keySet())
            if (catalog.get(id) == null)
                System.out.println("Chunk desconhecido: " + id + " " + actual.get(id));
        System.out.println("< R=" + low + "; = R=" + equal + "; > R=" + high);
        System.out.println("=== Ocupação ===");
        List<Double> percentages = new ArrayList<>();
        for (var e : used.entrySet()) {
            Long quota = quotas.get(e.getKey());
            if (quota == null || quota == 0) {
                System.out.println(e.getKey() + ": " + e.getValue() + " bytes; quota indisponível");
                continue;
            }
            double percentage = 100.0 * e.getValue() / quota;
            percentages.add(percentage);
            System.out.printf(Locale.ROOT, "%s: %d/%d (%.2f%%)%s%n", e.getKey(), e.getValue(), quota, percentage, e.getValue() > quota ? " EXCESSO QUOTA" : "");
        }
        if (!percentages.isEmpty()) {
            double mean = percentages.stream().mapToDouble(x -> x).average().orElseThrow();
            System.out.printf(Locale.ROOT, "Desvio-padrão: %.3f pp%n", Math.sqrt(percentages.stream().mapToDouble(x -> (x - mean) * (x - mean))
                    .average().orElseThrow()));
        }
        System.out.println("=== Reparações ===");
        if (failures == null)
            System.out.println("Sem falhas.txt: intervalos não calculáveis.");
        else
            for (String line : lines(failures)) {
                String[] f = Wire.fields(line);
                if (f.length != 2)
                    continue;
                Instant start = Instant.parse(f[1]);
                Instant dead = null, first = null, last = null;
                Set<String> repaired = new HashSet<>();
                for (String ev : events) {
                    int sep = ev.indexOf(';');
                    if (sep < 0)
                        continue;
                    Instant t;
                    try {
                        t = Instant.parse(ev.substring(0, sep));
                    } catch (Exception ex) {
                        continue;
                    }
                    if (t.isBefore(start))
                        continue;
                    if (dead == null && ev.contains("ESTADO " + f[0] + " ") && ev.endsWith("-> MORTA")) {
                        dead = t;
                        continue;
                    }
                    if (dead == null)
                        continue;
                    if (ev.contains("ESTADO " + f[0] + " ") && ev.endsWith("-> VIVA"))
                        break;
                    if (ev.contains(";REPARACAO;")) {
                        if (first == null)
                            first = t;
                        last = t;
                        repaired.add(Wire.fields(ev)[2]);
                    }
                }
                System.out.println(f[0] + ": falha=" + start + " MORTA=" + dead + " primeira reparação concluída=" + first + " última reparação concluída=" + last + " chunks=" + repaired.size() + " (correlação temporal; confirmar ACK nos eventos)");
            }
        System.out.println("=== Zero-knowledge ===");
        Set<String> substrings = new HashSet<>();
        for (Registo r : finalRecords) {
            String text = r.texto();
            for (int i = 0; i + 9 <= text.length(); i++)
                substrings.add(text.substring(i, i + 9));
        }
        int hits = 0;
        for (Path p : replicas)
            try (var files = Files.walk(p)) {
                for (Path file : files.filter(Files::isRegularFile).toList()) {
                    String text = new String(Files.readAllBytes(file), java.nio.charset.StandardCharsets.UTF_8);
                    boolean hit = false;
                    for (int i = 0; i + 9 <= text.length() && !hit; i++)
                        hit = substrings.contains(text.substring(i, i + 9));
                    if (hit) {
                        hits++;
                        System.out.println("Correspondência: " + file);
                    }
                }
            }
        System.out.println("Ficheiros com correspondência de 9 caracteres: " + hits + " (verificação heurística)");
        System.out.println("=== Integridade ===");
        Map<String, Integer> counts = new TreeMap<>();
        for (String ev : events) {
            String[] f = Wire.fields(ev);
            if (f.length >= 4 && Set.of("INTEGRIDADE", "POSSE_FALHOU").contains(f[1]))
                counts.merge(f[1] + " " + f[3], 1, Integer::sum);
        }
        counts.forEach((k, v) -> System.out.println(k + ": " + v));
        if (counts.isEmpty())
            System.out.println("Nenhum evento de integridade registado.");
    }
}
