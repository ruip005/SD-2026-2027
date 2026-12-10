package tpf;

import java.util.Arrays;
import java.util.Base64;
import java.util.List;

/** Parâmetros e mensagens da réplica, com os mesmos nomes e valores por omissão do líder. */
public final class Wire {
    public static final long PERIODO_HB_MS = positivo("tpf.periodoHbMs", 2000);
    public static final long BACKOFF_MIN_MS = positivo("tpf.backoffMinMs", 1000);
    public static final long BACKOFF_MAX_MS = positivo("tpf.backoffMaxMs", 30000);

    /** Falha 3: quanto tempo a réplica espera, depois de enviar o ACK, para gravar o chunk. */
    public static final long ATRASO_GRAVACAO_MS = positivo("tpf.falha.atrasoMs", 3000);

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

    // ------------------------------------------------------------------ mensagens da E2-04
    //
    // Texto UTF-8, campos separados por ';', binários em Base64. Cada mensagem tem encode() e
    // decode(String); o decode recusa (IllegalArgumentException) o que estiver mal formado, para que
    // quem o recebe nunca confie em campos que não validou.

    private static final String HEX64 = "[0-9a-f]{64}";
    private static final String PEDIDO_VALIDO = "[A-Za-z0-9_-]{1,64}";

    private static String[] campos(String mensagem, String tipo, int n) {
        String[] c = mensagem.split(";", -1);
        if (!c[0].equals(tipo) || c.length != n) {
            throw new IllegalArgumentException(tipo + " mal formado");
        }
        return c;
    }

    private static String vPedido(String v) {
        if (!v.matches(PEDIDO_VALIDO)) {
            throw new IllegalArgumentException("pedido inválido");
        }
        return v;
    }

    private static String vChunk(String v) {
        if (!v.matches(HEX64)) {
            throw new IllegalArgumentException("chunkId inválido");
        }
        return v;
    }

    private static String vReplica(String v) {
        if (!v.matches(ID_VALIDO)) {
            throw new IllegalArgumentException("id de réplica inválido");
        }
        return v;
    }

    private static String b64(byte[] dados) {
        return Base64.getEncoder().encodeToString(dados);
    }

    private static byte[] deB64(String texto) {
        return Base64.getDecoder().decode(texto);
    }

    /** {@code FETCH;<pedido>;<chunkId>}, líder → {@code tpf-r-<id>}. */
    public record Fetch(String pedido, String chunkId) {
        public Fetch {
            vPedido(pedido);
            vChunk(chunkId);
        }

        public String encode() {
            return "FETCH;" + pedido + ";" + chunkId;
        }

        public static Fetch decode(String mensagem) {
            String[] c = campos(mensagem, "FETCH", 3);
            return new Fetch(c[1], c[2]);
        }
    }

    /** {@code DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>}, réplica → {@code tpf-lider}. */
    public record Data(String replica, String pedido, String chunkId, int versaoChave, byte[] salt, byte[] nonce,
                       byte[] dados) {
        public Data {
            vReplica(replica);
            vPedido(pedido);
            vChunk(chunkId);
        }

        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";" + b64(salt) + ";"
                    + b64(nonce) + ";" + b64(dados);
        }

        public static Data decode(String mensagem) {
            String[] c = campos(mensagem, "DATA", 8);
            return new Data(c[1], c[2], c[3], Integer.parseInt(c[4]), deB64(c[5]), deB64(c[6]), deB64(c[7]));
        }
    }

    /** {@code DELETE;<chunkId>}, líder → {@code tpf-r-<id>}. */
    public record Delete(String chunkId) {
        public Delete {
            vChunk(chunkId);
        }

        public String encode() {
            return "DELETE;" + chunkId;
        }

        public static Delete decode(String mensagem) {
            return new Delete(campos(mensagem, "DELETE", 2)[1]);
        }
    }

    /**
     * {@code MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>}. Vai do líder para
     * {@code tpf-r-<id>} e, como resposta a {@code MANIFESTO?}, da réplica para {@code tpf-lider}.
     */
    public record Manifesto(long versao, String chunkId, int versaoChave, byte[] salt, byte[] nonce, byte[] dados) {
        public Manifesto {
            if (versao < 1) {
                throw new IllegalArgumentException("versão do manifesto tem de ser positiva");
            }
            vChunk(chunkId);
        }

        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";" + b64(salt) + ";" + b64(nonce)
                    + ";" + b64(dados);
        }

        public static Manifesto decode(String mensagem) {
            String[] c = campos(mensagem, "MANIFESTO", 7);
            return new Manifesto(Long.parseLong(c[1]), c[2], Integer.parseInt(c[3]), deB64(c[4]), deB64(c[5]),
                    deB64(c[6]));
        }
    }

    /** {@code MANIFESTO?;<pedido>}, líder → {@code tpf-ctl}. */
    public record ManifestoPedido(String pedido) {
        public ManifestoPedido {
            vPedido(pedido);
        }

        public String encode() {
            return "MANIFESTO?;" + pedido;
        }

        public static ManifestoPedido decode(String mensagem) {
            return new ManifestoPedido(campos(mensagem, "MANIFESTO?", 2)[1]);
        }
    }

    /** {@code INVENTARIO?;<pedido>}, líder → {@code tpf-r-<id>} ou {@code tpf-ctl}. */
    public record InventarioPedido(String pedido) {
        public InventarioPedido {
            vPedido(pedido);
        }

        public String encode() {
            return "INVENTARIO?;" + pedido;
        }

        public static InventarioPedido decode(String mensagem) {
            return new InventarioPedido(campos(mensagem, "INVENTARIO?", 2)[1]);
        }
    }

    /**
     * {@code INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...}, réplica → {@code tpf-lider}. O
     * inventário espontâneo, depois de cada ligação autenticada, leva o pedido {@link #SEM_PEDIDO}.
     */
    public record Inventario(String replica, String pedido, List<String> chunkIds) {
        public static final String SEM_PEDIDO = "-";

        public Inventario {
            vReplica(replica);
            vPedido(pedido);
            chunkIds = List.copyOf(chunkIds);
            for (String id : chunkIds) {
                vChunk(id);
            }
        }

        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";" + String.join(",", chunkIds);
        }

        public static Inventario decode(String mensagem) {
            String[] c = campos(mensagem, "INVENTARIO", 5);
            List<String> ids = c[4].isEmpty() ? List.of() : Arrays.asList(c[4].split(",", -1));
            if (Integer.parseInt(c[3]) != ids.size()) {
                throw new IllegalArgumentException("INVENTARIO com n diferente do número de chunkId");
            }
            return new Inventario(c[1], c[2], ids);
        }
    }

    /** {@code POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>}, líder → {@code tpf-r-<id>}. */
    public record PossePedido(String pedido, String chunkId, long inicio, int comprimento, byte[] nonce) {
        /** Limite do intervalo pedido, para uma réplica não ser levada a ler ficheiros inteiros. */
        public static final int COMPRIMENTO_MAX = 1 << 20;

        public PossePedido {
            vPedido(pedido);
            vChunk(chunkId);
            if (inicio < 0 || comprimento <= 0 || comprimento > COMPRIMENTO_MAX) {
                throw new IllegalArgumentException("intervalo de POSSE? inválido");
            }
        }

        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + b64(nonce);
        }

        public static PossePedido decode(String mensagem) {
            String[] c = campos(mensagem, "POSSE?", 6);
            return new PossePedido(c[1], c[2], Long.parseLong(c[3]), Integer.parseInt(c[4]), deB64(c[5]));
        }
    }

    /** {@code POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>}, réplica → {@code tpf-lider}. */
    public record Posse(String replica, String pedido, String sha256) {
        public Posse {
            vReplica(replica);
            vPedido(pedido);
            vChunk(sha256);
        }

        public String encode() {
            return "POSSE;" + replica + ";" + pedido + ";" + sha256;
        }

        public static Posse decode(String mensagem) {
            String[] c = campos(mensagem, "POSSE", 4);
            return new Posse(c[1], c[2], c[3]);
        }
    }

    // ------------------------------------------------------------------ falhas injetadas (experiência 8)

    /**
     * Falhas ativadas com {@code -Dtpf.falha=<nome>[,<nome>...]}. Servem só para as experiências; lê-se a
     * propriedade a cada chamada para os testes a poderem ligar e desligar.
     */
    public static boolean falha(String nome) {
        for (String f : System.getProperty("tpf.falha", "").split(",")) {
            if (f.strip().equals(nome)) {
                return true;
            }
        }
        return false;
    }

    /** Argumento de uma falha da forma {@code <prefixo>:<valor>}, ou null se não estiver ativa. */
    public static String falhaComArgumento(String prefixo) {
        for (String f : System.getProperty("tpf.falha", "").split(",")) {
            if (f.strip().startsWith(prefixo + ":")) {
                return f.strip().substring(prefixo.length() + 1);
            }
        }
        return null;
    }

    private static long positivo(String propriedade, long omissao) {
        long valor = Long.parseLong(System.getProperty(propriedade, Long.toString(omissao)));
        if (valor <= 0) {
            throw new IllegalArgumentException(propriedade + " tem de ser positiva");
        }
        return valor;
    }
}
