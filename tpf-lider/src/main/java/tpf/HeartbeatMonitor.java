package tpf;

final class HeartbeatMonitor {
    enum Estado {
        VIVA, SUSPEITA, MORTA
    }

    long last, interval = Wire.PERIODO_HB_MS;
    Estado estado = Estado.MORTA;
    void heartbeat(long now) {
        if (last > 0)
            interval = now - last;
        last = now;
        estado = Estado.VIVA;
    }

    Estado update(long now) {
        long age = now - last;
        return estado = last == 0 || age >= Wire.MORTA_MS ? Estado.MORTA : age >= Wire.SUSPEITA_MS ? Estado.SUSPEITA : Estado.VIVA;
    }
}
