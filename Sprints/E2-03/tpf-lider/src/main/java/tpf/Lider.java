package tpf;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * O líder sem o Discord: arquivo, catálogo, registo de réplicas, replicação e hub. O {@link LeaderBot}
 * e o {@link LiderConsola} usam esta classe.
 */
final class Lider implements AutoCloseable {
    private final Eventos eventos;
    private final Catalog catalogo;
    private final ReplicaRegistry registo;
    private final Replicacao replicacao;
    private final PubSubHub hub;
    private final ArquivoLider arquivo;
    private final ScheduledExecutorService heartbeats = Executors.newSingleThreadScheduledExecutor(tarefa -> {
        Thread thread = new Thread(tarefa, "heartbeats-lider");
        thread.setDaemon(true);
        return thread;
    });

    Lider(Path pasta, int porto) throws IOException, GeneralSecurityException {
        eventos = new Eventos(pasta.resolve("eventos-lider.txt"));
        catalogo = Catalog.carregar(pasta.resolve("catalogo.txt"), Wire.R);
        registo = new ReplicaRegistry(eventos);
        replicacao = new Replicacao(catalogo, registo, eventos, pasta.resolve("selados"));
        hub = new PubSubHub(porto, pasta.resolve("replicas.txt"), eventos, this::mensagem,
                System::currentTimeMillis);
        replicacao.ligar(hub::publish);
        // O arquivo pode selar chunks logo no arranque; a replicação já está pronta para os receber.
        arquivo = new ArquivoLider(pasta, eventos, replicacao::aoSelar);
        try {
            hub.iniciarEEsperar();
        } catch (IOException erro) {
            replicacao.close();
            arquivo.close();
            throw erro;
        }
        replicacao.sincronizar(arquivo.seladosNoArranque());
        heartbeats.scheduleAtFixedRate(() -> {
            try {
                registo.atualizarEstados(System.currentTimeMillis());
            } catch (RuntimeException erro) {
                System.err.println("Falha a verificar heartbeats: " + erro);
            }
        }, Wire.PERIODO_HB_MS / 2, Wire.PERIODO_HB_MS / 2, TimeUnit.MILLISECONDS);
    }

    ArquivoLider arquivo() {
        return arquivo;
    }

    String gerarToken() {
        return hub.gerarToken();
    }

    boolean removerReplica(String id) throws IOException {
        boolean revogada = hub.removerReplica(id);
        boolean conhecida = registo.remover(id);
        return revogada || conhecida;
    }

    String estado() {
        return textoEstado(registo.vistas(), hub.registadas(), catalogo.entradas(), catalogo.r());
    }

    /** Mensagens publicadas em tpf-lider. Corre nas threads do WebSocket. */
    private void mensagem(String id, String mensagem) {
        String[] c = mensagem.split(";", -1);
        try {
            switch (c[0]) {
                case "HB" -> {
                    exigir(c.length == 4 && c[1].equals(id), "HB inválido ou com id de outra réplica");
                    long usados = Long.parseLong(c[2]);
                    long quota = Long.parseLong(c[3]);
                    exigir(usados >= 0 && quota >= 0, "HB com valores negativos");
                    registo.onHeartbeat(id, usados, quota, System.currentTimeMillis());
                }
                case "INVENTARIO" -> {
                    exigir(c.length == 3 && c[1].equals(id), "INVENTARIO inválido ou com id de outra réplica");
                    int n = c[2].isEmpty() ? 0 : c[2].split(",").length;
                    eventos.tentar("INVENTARIO", id + " " + n + " chunks");
                }
                case "ACK" -> {
                    exigir(c.length == 4, "ACK mal formado");
                    replicacao.onAck(id, c[1], c[2], c[3]);
                }
                default -> exigir(false, "mensagem desconhecida " + c[0]);
            }
        } catch (IllegalArgumentException erro) {
            eventos.tentar("ERRO", id + " " + erro.getMessage());
        }
    }

    private static void exigir(boolean condicao, String motivo) {
        if (!condicao) {
            throw new IllegalArgumentException(motivo);
        }
    }

    /** Gera {@code n} registos sintéticos; devolve quantos ficaram gravados. */
    int rajada(String autor, String pedido, int n, long intervalo) throws IOException, InterruptedException {
        int gravados = 0;
        for (int i = 1; i <= n; i++) {
            String texto = "Rajada " + pedido + " [" + i + "/" + n + "] "
                    + "Registo sintético de teste do arquivo do líder. ".repeat(4);
            arquivo.registar(autor, CanalArquivo.NOME_CANAL, texto);
            gravados++;
            if (intervalo > 0 && i < n) {
                Thread.sleep(intervalo);
            }
        }
        return gravados;
    }

    static String textoEstado(List<ReplicaRegistry.Vista> vistas, List<String> registadas,
                              List<EntradaCatalogo> entradas, int r) {
        StringBuilder t = new StringBuilder();
        t.append("**Réplicas** (R=").append(r).append(", DURAVEL com ").append(Wire.acksDuravel(r))
                .append(" ACK)\n");
        if (vistas.isEmpty() && registadas.isEmpty()) {
            t.append("nenhuma\n");
        }
        for (ReplicaRegistry.Vista v : vistas) {
            long chunks = entradas.stream().filter(e -> e.replicas().contains(v.id())).count();
            t.append(String.format(Locale.ROOT, "`%s`: %s — %d/%d bytes (%s) — %d chunks%s\n", v.id(), v.estado(),
                    v.usados(), v.quota(), percentagem(v.usados(), v.quota()), chunks,
                    registadas.contains(v.id()) ? "" : " — removida"));
        }
        for (String id : registadas) {
            if (vistas.stream().noneMatch(v -> v.id().equals(id))) {
                t.append('`').append(id).append("`: registada, sem heartbeat desde o arranque\n");
            }
        }
        long selado = entradas.stream().filter(e -> e.estado() == EntradaCatalogo.Estado.SELADO).count();
        long duravel = entradas.size() - selado;
        long subreplicados = entradas.stream().filter(e -> e.replicas().size() < r).count();
        t.append("**Chunks**: ").append(selado).append(" SELADO, ").append(duravel).append(" DURAVEL, ")
                .append(subreplicados).append(" subreplicados (de ").append(entradas.size()).append(')');
        return t.toString();
    }

    private static String percentagem(long usados, long quota) {
        return quota == 0 ? "-" : String.format(Locale.ROOT, "%.1f%%", 100.0 * usados / quota);
    }

    @Override
    public void close() throws IOException {
        heartbeats.shutdownNow();
        try {
            hub.stop(1000);
        } catch (InterruptedException erro) {
            Thread.currentThread().interrupt();
        }
        replicacao.close();
        arquivo.close();
    }
}
