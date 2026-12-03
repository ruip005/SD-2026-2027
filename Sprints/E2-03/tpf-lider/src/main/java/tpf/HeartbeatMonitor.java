package tpf;

/**
 * Detetor de falhas de uma réplica, só por tempo desde o último heartbeat. Não é thread-safe:
 * é usado apenas dentro das secções sincronizadas do {@link ReplicaRegistry}.
 */
final class HeartbeatMonitor {

    enum Estado { VIVA, SUSPEITA, MORTA }

    private final long suspeitaMs;
    private final long mortaMs;
    private long ultimoHb;

    HeartbeatMonitor(long agora) {
        this(agora, Wire.SUSPEITA_MS, Wire.MORTA_MS);
    }

    HeartbeatMonitor(long agora, long suspeitaMs, long mortaMs) {
        this.ultimoHb = agora;
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
    }

    void onHeartbeat(long agora) {
        ultimoHb = agora;
    }

    long ultimoHb() {
        return ultimoHb;
    }

    Estado estado(long agora) {
        long silencio = agora - ultimoHb;
        if (silencio >= mortaMs) {
            return Estado.MORTA;
        }
        if (silencio >= suspeitaMs) {
            return Estado.SUSPEITA;
        }
        return Estado.VIVA;
    }
}
