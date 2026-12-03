package tpf;

/** Parâmetros da réplica, com os mesmos nomes e valores por omissão do líder. */
public final class Wire {
    public static final long PERIODO_HB_MS = positivo("tpf.periodoHbMs", 2000);
    public static final long BACKOFF_MIN_MS = positivo("tpf.backoffMinMs", 1000);
    public static final long BACKOFF_MAX_MS = positivo("tpf.backoffMaxMs", 30000);

    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";
    public static final String PREFIXO_TOPICO_REPLICA = "tpf-r-";
    public static final String PREFIXO_PROVA = "tpf-registo|";
    public static final String ID_VALIDO = "[A-Za-z0-9_-]{1,64}";

    private Wire() {
    }

    public static String topicoReplica(String id) {
        return PREFIXO_TOPICO_REPLICA + id;
    }

    private static long positivo(String propriedade, long omissao) {
        long valor = Long.parseLong(System.getProperty(propriedade, Long.toString(omissao)));
        if (valor <= 0) {
            throw new IllegalArgumentException(propriedade + " tem de ser positiva");
        }
        return valor;
    }
}
