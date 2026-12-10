package tpf;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * O líder sem o Discord: arquivo, catálogo, registo de réplicas, replicação, reconciliação, recuperação
 * e hub. O {@link LeaderBot} e o {@link LiderConsola} usam esta classe.
 */
final class Lider implements AutoCloseable {
    private final Eventos eventos;
    private final Catalog catalogo;
    private final ReplicaRegistry registo;
    private final Replicacao replicacao;
    private final PubSubHub hub;
    private final ArquivoLider arquivo;
    private final Pedidos pedidos = new Pedidos();
    private final Recovery recovery;
    private final Reconciler reconciler;
    private final ScheduledExecutorService heartbeats = Executors.newSingleThreadScheduledExecutor(tarefa -> {
        Thread thread = new Thread(tarefa, "heartbeats-lider");
        thread.setDaemon(true);
        return thread;
    });

    Lider(Path pasta, int porto) throws IOException, GeneralSecurityException {
        eventos = new Eventos(pasta.resolve("eventos-lider.txt"));
        // Tem de se decidir antes de ArquivoLider/ChaveMestra criarem ficheiros: sem catálogo mas com
        // chave mestra, o disco do líder perdeu-se e as réplicas são a única fonte.
        boolean recuperarTudo = Recovery.precisaRecuperacaoTotal(pasta);
        catalogo = Catalog.carregar(pasta.resolve("catalogo.txt"), Wire.R);
        registo = new ReplicaRegistry(eventos);
        replicacao = new Replicacao(catalogo, registo, eventos, pasta.resolve("selados"));
        Desafios desafios = new Desafios(pasta.resolve("desafios.txt"));
        Manifestos manifestos = new Manifestos(pasta.resolve("manifesto.versao"));
        ChunkCrypto crypto = new ChunkCrypto(ChaveMestra.carregar(pasta));
        hub = new PubSubHub(porto, pasta.resolve("replicas.txt"), eventos, this::mensagem,
                System::currentTimeMillis);
        replicacao.ligar(hub::publish);
        replicacao.usarDesafios(desafios);
        recovery = new Recovery(catalogo, registo, pedidos, new Recovery.Rede() {
            @Override
            public int publish(String topico, String mensagem) {
                return hub.publish(topico, mensagem);
            }

            @Override
            public Set<String> registadas() {
                return new HashSet<>(hub.registadas());
            }

            @Override
            public Set<String> ligadas() {
                return hub.ligadas();
            }
        }, crypto, eventos, replicacao);
        reconciler = new Reconciler(catalogo, registo, replicacao, recovery, pedidos, desafios, manifestos,
                crypto, hub::publish, eventos, pasta.resolve("selados"));
        replicacao.aoMudarCatalogo(reconciler::catalogoMudou);
        try {
            hub.iniciarEEsperar();
            heartbeats.scheduleAtFixedRate(() -> {
                try {
                    registo.atualizarEstados(System.currentTimeMillis());
                } catch (RuntimeException erro) {
                    System.err.println("Falha a verificar heartbeats: " + erro);
                }
            }, Wire.PERIODO_HB_MS / 2, Wire.PERIODO_HB_MS / 2, TimeUnit.MILLISECONDS);
            if (recuperarTudo) {
                Recovery.Resumo resumo = recovery.recuperarTudo(pasta, manifestos, desafios, reconciler);
                if (resumo != null) {
                    System.out.println("Recuperação total: LSN " + resumo.lsnDe() + "-" + resumo.lsnAte() + ", "
                            + resumo.registos() + " registos, manifesto v" + resumo.versaoManifesto());
                }
                reconciler.limparPendentes();
            }
            // O arquivo pode selar chunks logo no arranque; a replicação já está pronta para os receber.
            arquivo = new ArquivoLider(pasta, eventos, replicacao::aoSelar);
        } catch (IOException | GeneralSecurityException | RuntimeException erro) {
            fecharAposErro(erro);
            throw erro;
        } catch (InterruptedException erro) {
            Thread.currentThread().interrupt();
            fecharAposErro(erro);
            throw new IOException("arranque interrompido", erro);
        }
        replicacao.sincronizar(arquivo.seladosNoArranque());
        try {
            replicacao.esperar();
        } catch (InterruptedException erro) {
            Thread.currentThread().interrupt();
        }
        reconciler.ativar();
    }

    private void fecharAposErro(Exception erro) {
        heartbeats.shutdownNow();
        try {
            hub.stop(500);
        } catch (InterruptedException | RuntimeException erroHub) {
            erro.addSuppressed(erroHub);
        }
        replicacao.close();
        reconciler.close();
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
        return textoEstado(registo.vistas(), hub.registadas(), catalogo.entradas(), catalogo.r())
                + "\n" + textoManutencao(reconciler.contagem());
    }

    /** {@code /config r <n>}: devolve o R anterior. O reconciliador converge nas rondas seguintes. */
    int definirR(int n) {
        int antes = catalogo.r();
        catalogo.definirR(n);
        eventos.tentar("CONFIG", "r " + antes + " -> " + n);
        return antes;
    }

    /** {@code /recuperar <de> <ate>}: lê só das réplicas. Bloqueia à espera da rede. */
    Recovery.Relatorio recuperar(long de, long ate) throws InterruptedException {
        return recovery.recuperarComRelatorio(de, ate);
    }

    /** Cabeçalho do relatório de {@code /recuperar}: réplicas usadas, falhas de integridade e LSN em falta. */
    static String resumoRecuperacao(Recovery.Relatorio r) {
        StringBuilder t = new StringBuilder();
        t.append("**Recuperados ").append(r.registos().size()).append(" registos** (LSN ").append(r.de())
                .append("-").append(r.ate()).append(") das réplicas: ")
                .append(r.replicas().isEmpty() ? "nenhuma" : String.join(", ", r.replicas())).append('\n');
        if (!r.integridade().isEmpty()) {
            t.append("Falhas de integridade (cópia contornada): ").append(String.join(", ", r.integridade()))
                    .append('\n');
        }
        if (!r.emFalta().isEmpty()) {
            t.append("**LSN em falta** (nenhuma cópia válida): ").append(intervalos(r.emFalta())).append('\n');
        }
        if (!r.semChunk().isEmpty()) {
            t.append("LSN ainda sem chunk selado: ").append(intervalos(r.semChunk())).append('\n');
        }
        return t.toString().stripTrailing();
    }

    static String linhasRegistos(Recovery.Relatorio r) {
        StringBuilder t = new StringBuilder();
        for (Registo registo : r.registos()) {
            t.append("LSN ").append(registo.lsn()).append(' ').append(registo.instante()).append(' ')
                    .append(registo.autor()).append(": ").append(registo.texto()).append('\n');
        }
        return t.toString();
    }

    private static String intervalos(List<long[]> lista) {
        StringBuilder t = new StringBuilder();
        for (long[] i : lista) {
            if (t.length() > 0) {
                t.append(", ");
            }
            t.append(i[0] == i[1] ? Long.toString(i[0]) : i[0] + "-" + i[1]);
        }
        return t.toString();
    }

    static String textoManutencao(Reconciler.Contagem c) {
        return "**Cópias**: " + c.menosQueR() + " chunks com menos de R, " + c.exatamenteR() + " com R, "
                + c.maisQueR() + " com mais de R — " + c.reparacoesEmCurso() + " reparações em curso — manifesto v"
                + c.versaoManifesto();
    }

    /** Mensagens publicadas em tpf-lider. Corre nas threads do WebSocket. */
    private void mensagem(String id, String mensagem) {
        String[] c = mensagem.split(";", -1);
        try {
            switch (c[0]) {
                case "HB" -> {
                    exigir((c.length == 4 || c.length == 5) && c[1].equals(id),
                            "HB inválido ou com id de outra réplica");
                    long usados = Long.parseLong(c[2]);
                    long quota = Long.parseLong(c[3]);
                    long versao = c.length == 5 ? Long.parseLong(c[4]) : 0;
                    exigir(usados >= 0 && quota >= 0 && versao >= 0, "HB com valores negativos");
                    registo.onHeartbeat(id, usados, quota, versao, System.currentTimeMillis());
                }
                case "INVENTARIO" -> {
                    Wire.Inventario inv = Wire.Inventario.decode(mensagem);
                    exigir(inv.replica().equals(id), "INVENTARIO com id de outra réplica");
                    if (inv.pedido().equals(Wire.Inventario.SEM_PEDIDO)) {
                        eventos.tentar("INVENTARIO", id + " " + inv.chunkIds().size() + " chunks");
                        reconciler.onInventario(id, inv.chunkIds());
                    } else {
                        pedidos.completar(inv.pedido(), id, inv);
                    }
                }
                case "ACK" -> {
                    exigir(c.length == 4, "ACK mal formado");
                    replicacao.onAck(id, c[1], c[2], c[3]);
                }
                case "DATA" -> {
                    Wire.Data data = Wire.Data.decode(mensagem);
                    exigir(data.replica().equals(id), "DATA com id de outra réplica");
                    pedidos.completar(data.pedido(), id, data);
                }
                case "POSSE" -> {
                    Wire.Posse posse = Wire.Posse.decode(mensagem);
                    exigir(posse.replica().equals(id), "POSSE com id de outra réplica");
                    pedidos.completar(posse.pedido(), id, posse);
                }
                case "MANIFESTO" -> recovery.onManifesto(id, Wire.Manifesto.decode(mensagem));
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
        reconciler.close();
        replicacao.close();
        arquivo.close();
    }
}
