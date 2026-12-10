package tpf;

import java.nio.file.*;
import java.util.*;

public class UnitChecks {
    static void check(boolean b, String description) {
        if (!b)
            throw new AssertionError(description);
        System.out.println("PASS " + description);
    }

    public static void main(String[] args) throws Exception {
        byte[] key = new byte[32];
        var chunk = new Chunk();
        chunk.adicionar(new Registo(1, java.time.Instant.now(), "a", "c", "teste"));
        var sealed = ChunkCrypto.seal(key, chunk.serializar());
        check(Chunk.ler(ChunkCrypto.open(key, sealed)).get(0).texto().equals("teste"), "cifra e decifra");
        byte[] wrong = sealed.cifrado();
        wrong[0] ^= 1;
        boolean rejected = false;
        try {
            ChunkCrypto.open(key, new Sealed(sealed.id(), sealed.keyVersion(), sealed.salt(), sealed.nonce(), wrong));
        } catch (java.security.GeneralSecurityException e) {
            rejected = true;
        }
        check(rejected, "hash rejeita byte alterado");
        var decoded = Wire.Data.decode(new Wire.Data("A", "req", sealed).encode());
        check(decoded.replica().equals("A") && Arrays.equals(decoded.sealed().cifrado(), sealed.cifrado()), "DATA encode/decode");
        Path dir = Files.createTempDirectory("catalog-test-");
        Catalog cat = new Catalog(dir.resolve("catalogo.txt"));
        cat.adicionar(sealed.id(), 1, 1, sealed.cifrado().length);
        cat.confirmar(sealed.id(), "A");
        check(cat.get(sealed.id()).estado().equals("SELADO"), "1 ACK não é durável");
        cat.confirmar(sealed.id(), "B");
        check(cat.get(sealed.id()).estado().equals("DURAVEL"), "2 ACK são duráveis");
        Catalog restored = new Catalog(dir.resolve("catalogo.txt"));
        check(restored.copias(sealed.id()).equals(Set.of("A", "B")), "persistência de catálogo");
        Catalog fromManifest = new Catalog(dir.resolve("manifesto-test.txt"));
        fromManifest.deManifesto(cat.paraManifesto());
        check(fromManifest.all().equals(cat.all()), "roundtrip manifesto");
        var nodes = List.of(new Placement.Candidate("A", 8000000), new Placement.Candidate("B", 2000000), new Placement.Candidate("C",
                4000000), new Placement.Candidate("D", 6000000));
        Map<String, Integer> counts = new TreeMap<>();
        for (int i = 0; i < 10000; i++) {
            String id = Wire.hash(Integer.toString(i).getBytes());
            var first = Placement.choose(id, 4096, 1, nodes, Set.of());
            counts.merge(first.get(0), 1, Integer::sum);
        }
        check(Math.abs(counts.get("A") / 10000.0 - .4) < .03 && Math.abs(counts.get("B") / 10000.0 - .1) < .03, "rendezvous ponderado: " + counts);
    }
}
