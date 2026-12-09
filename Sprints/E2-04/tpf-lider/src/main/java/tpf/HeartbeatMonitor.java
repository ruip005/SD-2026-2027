package tpf;

/**
 * Detetor de falhas de uma réplica, só por tempo desde o último heartbeat. Não é thread-safe:
 * é usado apenas dentro das secções sincronizadas do {@link ReplicaRegistry}.
 *
 * <p>Guarda também uma estimativa do tempo de resposta da réplica, para a recuperação escolher a
 * mais rápida: média móvel exponencial do atraso dos últimos heartbeats (quanto o intervalo entre dois
 * heartbeats excedeu {@code PERIODO_HB_MS}) e dos tempos de resposta medidos nos {@code FETCH}.
 */
final class HeartbeatMonitor {

    enum Estado { VIVA, SUSPEITA, MORTA }

    /** Peso da amostra mais recente na média móvel. */
    private static final double PESO = 0.5;

    private final long suspeitaMs;
    private final long mortaMs;
    private long ultimoHb;
    private double tempoRespostaMs;
    private boolean temAmostra;

    HeartbeatMonitor(long agora) {
        this(agora, Wire.SUSPEITA_MS, Wire.MORTA_MS);
    }

    HeartbeatMonitor(long agora, long suspeitaMs, long mortaMs) {
        this.ultimoHb = agora;
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
    }

    void onHeartbeat(long agora) {
        // Atraso limitado a MORTA_MS: uma réplica que esteve desligada não fica "lenta" para sempre.
        long atraso = Math.min(Math.max(0, agora - ultimoHb - Wire.PERIODO_HB_MS), mortaMs);
        registarAmostra(atraso);
        ultimoHb = agora;
    }

    /** Tempo de resposta medido num {@code FETCH} (ms). */
    void registarLatencia(long ms) {
        registarAmostra(Math.max(0, ms));
    }

    private void registarAmostra(double ms) {
        if (!temAmostra) {
            tempoRespostaMs = ms;
            temAmostra = true;
        } else {
            tempoRespostaMs = PESO * ms + (1 - PESO) * tempoRespostaMs;
        }
    }

    long ultimoHb() {
        return ultimoHb;
    }

    /** Estimativa do tempo de resposta em ms: quanto menor, mais rápida. */
    double tempoRespostaMs() {
        return tempoRespostaMs;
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
