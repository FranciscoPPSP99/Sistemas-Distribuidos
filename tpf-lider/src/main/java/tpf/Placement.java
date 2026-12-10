package tpf;

import java.util.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public final class Placement {
    public record Candidate(String id, long livre) {
    }

    static double score(String chunk, Candidate c) {
        long bits = ByteBuffer.wrap(java.util.HexFormat.of().parseHex(Wire.hash((chunk + "|" + c.id()).getBytes(StandardCharsets.UTF_8))))
                .getLong() >>> 11;
        double u = (bits + 0.5) / 0x1.0p53;
        return Math.pow(c.livre(), Wire.ALFA) / - Math.log(Math.min(u, Math.nextDown(1.0)));
    }

    public static List<String> choose(String chunk, long size, int count, Collection<Candidate> candidates, Set<String> exclude) {
        return candidates.stream().filter(c -> !exclude.contains(c.id()) && c.livre() >= size && c.livre() - size >= Wire.MARGEM_BYTES)
                .sorted(Comparator.<Candidate> comparingDouble(c -> score(chunk, c)).reversed().thenComparing(Candidate::id))
                .limit(Math.max(0, count)).map(Candidate::id).toList();
    }
}
