package tpf;

import java.nio.file.Path;
import java.util.*;

public final class ReplicaRegistry {
    private static class Node {
        long used, quota, reserved, manifest;
        final HeartbeatMonitor hb = new HeartbeatMonitor();
    }

    public record Info(String id, String estado, long usados, long quota, long reservados, long versao, long intervalo) {
        long livre() {
            return quota - usados - reservados;
        }
    }

    private final Map<String, Node> nodes = new HashMap<>();
    private final Path events;
    ReplicaRegistry(Path events) {
        this.events = events;
    }

    synchronized void heartbeat(String id, long used, long quota, long manifest) {
        if (used < 0 || quota < 0)
            throw new IllegalArgumentException();
        Node n = nodes.computeIfAbsent(id, k -> new Node());
        var old = n.hb.estado;
        n.used = used;
        n.quota = quota;
        n.manifest = manifest;
        n.hb.heartbeat(System.currentTimeMillis());
        if (old != n.hb.estado) {
            Disk.event(events, "ESTADO " + id + " " + old + " -> " + n.hb.estado);
            if (old == HeartbeatMonitor.Estado.MORTA)
                Disk.event(events, "REGRESSO;" + id);
        }
    }

    synchronized void atualizarEstados(long now) {
        nodes.forEach((id, n) -> {
            var old = n.hb.estado;
            if (old != n.hb.update(now))
                Disk.event(events, "ESTADO " + id + " " + old + " -> " + n.hb.estado);
        });
    }

    synchronized List<Info> all() {
        return nodes.entrySet().stream().map(e -> {
            var n = e.getValue();
            return new Info(e.getKey(), n.hb.estado.name(), n.used, n.quota, n.reserved, n.manifest, n.hb.interval);
        }).toList();
    }

    synchronized boolean available(String id) {
        Node n = nodes.get(id);
        return n != null && n.hb.estado != HeartbeatMonitor.Estado.MORTA && (!Boolean.getBoolean("tpf.falha4") || n.hb.estado == HeartbeatMonitor.Estado.VIVA);
    }

    synchronized List<String> reserveAndChoose(String chunk, long size, int count, Set<String> exclude) {
        var c = all().stream().filter(n -> available(n.id())).map(n -> new Placement.Candidate(n.id(), n.livre())).toList();
        var chosen = Placement.choose(chunk, size, count, c, exclude);
        if (!Boolean.getBoolean("tpf.falha1"))
            chosen.forEach(id -> nodes.get(id).reserved += size);
        return chosen;
    }

    synchronized void confirmarReserva(String id, long size) {
        Node n = nodes.get(id);
        if (n != null) {
            n.reserved = Math.max(0, n.reserved - size);
            n.used += size;
        }
    }

    synchronized void libertar(String id, long size) {
        Node n = nodes.get(id);
        if (n != null)
            n.reserved = Math.max(0, n.reserved - size);
    }

    synchronized void remove(String id) {
        nodes.remove(id);
    }
}
