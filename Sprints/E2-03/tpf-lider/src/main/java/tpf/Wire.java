package tpf;

/**
 * Parâmetros do líder. Todos podem ser mudados com {@code -D<propriedade>=<valor>} antes de {@code -jar}.
 */
public final class Wire {
    // E2-02: chunks
    public static final int CHUNK_MAX_BYTES = positivo("tpf.chunkMaxBytes", 65536);
    public static final int PAD_BYTES = positivo("tpf.padBytes", 4096);
    public static final int SELAGEM_MS = positivo("tpf.selagemMs", 5000);

    // E2-03: hub, réplicas e escrita replicada
    public static final int PORTO = positivo("tpf.porto", 8765);
    public static final long PERIODO_HB_MS = positivo("tpf.periodoHbMs", 2000);
    public static final long SUSPEITA_MS = positivo("tpf.suspeitaMs", 6000);
    public static final long MORTA_MS = positivo("tpf.mortaMs", 10000);
    public static final long TOKEN_VALIDADE_MS = positivo("tpf.tokenValidadeMs", 600000);
    public static final int R = positivo("tpf.r", 3);
    public static final int W_MIN = positivo("tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS = positivo("tpf.ackTimeoutMs", 4000);
    public static final int MAX_RONDAS = positivo("tpf.maxRondas", 3);
    public static final long MARGEM_BYTES = naoNegativo("tpf.margemBytes", 65536);
    public static final double ALFA = alfa("tpf.alfa", 1.0);
    public static final long BACKOFF_MIN_MS = positivo("tpf.backoffMinMs", 1000);
    public static final long BACKOFF_MAX_MS = positivo("tpf.backoffMaxMs", 30000);

    // Tópicos do hub
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";
    public static final String PREFIXO_TOPICO_REPLICA = "tpf-r-";

    /** Prefixo da mensagem assinada no desafio-resposta. */
    public static final String PREFIXO_PROVA = "tpf-registo|";

    /** Ids de réplica: os mesmos caracteres aceites por {@code /replica-remover}. */
    public static final String ID_VALIDO = "[A-Za-z0-9_-]{1,64}";

    private Wire() {
    }

    public static String topicoReplica(String id) {
        return PREFIXO_TOPICO_REPLICA + id;
    }

    /** A maioria não é um parâmetro: deriva de R. */
    public static int maioria(int r) {
        return r / 2 + 1;
    }

    /** Número de ACK válidos para um chunk passar a DURAVEL. */
    public static int acksDuravel(int r) {
        return Math.max(W_MIN, maioria(r));
    }

    private static int positivo(String propriedade, int omissao) {
        int valor = Integer.parseInt(System.getProperty(propriedade, Integer.toString(omissao)));
        if (valor <= 0) {
            throw new IllegalArgumentException(propriedade + " tem de ser positiva");
        }
        return valor;
    }

    private static long naoNegativo(String propriedade, long omissao) {
        long valor = Long.parseLong(System.getProperty(propriedade, Long.toString(omissao)));
        if (valor < 0) {
            throw new IllegalArgumentException(propriedade + " não pode ser negativa");
        }
        return valor;
    }

    private static double alfa(String propriedade, double omissao) {
        double valor = Double.parseDouble(System.getProperty(propriedade, Double.toString(omissao)));
        if (!Double.isFinite(valor) || valor < 0) {
            throw new IllegalArgumentException(propriedade + " tem de ser um número finito não negativo");
        }
        return valor;
    }
}
