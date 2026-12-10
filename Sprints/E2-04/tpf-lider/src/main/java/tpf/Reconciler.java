package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Mantém a replicação ao longo do tempo. A cada {@code RECONCILIACAO_MS}, por esta ordem:
 * <ol>
 *   <li>{@link #repararSubreplicados}: repõe as cópias dos chunks com menos de R cópias em réplicas
 *       que não estão MORTA (no máximo {@code REPARACOES_POR_RONDA}, os mais em risco primeiro);</li>
 *   <li>{@link #removerExcesso}: apaga as cópias a mais (por exemplo quando uma réplica regressa);</li>
 *   <li>{@link #desafiarPosse}: um desafio {@code POSSE?} a uma réplica VIVA, para apanhar cópias
 *       apagadas ou corrompidas em silêncio;</li>
 *   <li>{@link #publicarManifesto}: o catálogo cifrado, para o líder se poder reconstruir.</li>
 * </ol>
 *
 * <p>Threads: a ronda corre na {@code reconciliador-lider} (pode bloquear à espera de FETCH e POSSE). Tudo o
 * que altera cópias no catálogo (reparar, remover excesso, aplicar um inventário) corre na
 * {@code replicacao-lider}, a thread que também processa os ACK, e relê aí as cópias. Assim um ACK nunca
 * chega a meio de uma decisão. A {@code reconciliador-lider} espera pela {@code replicacao-lider}, nunca
 * o contrário, por isso não há deadlock.
 */
final class Reconciler implements AutoCloseable {

    @FunctionalInterface
    private interface Passo {
        void correr() throws Exception;
    }

    /** Contagens para {@code /estado}. */
    record Contagem(int menosQueR, int exatamenteR, int maisQueR, int reparacoesEmCurso, long versaoManifesto) {
    }

    private final Catalog catalogo;
    private final ReplicaRegistry registo;
    private final Replicacao replicacao;
    private final Recovery recovery;
    private final Pedidos pedidos;
    private final Desafios desafios;
    private final Manifestos manifestos;
    private final ChunkCrypto crypto;
    private final Replicacao.Publicador publicador;
    private final Eventos eventos;
    private final Path pastaSelados;
    private final Random aleatorio = new Random();
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(tarefa -> {
        Thread thread = new Thread(tarefa, "reconciliador-lider");
        thread.setDaemon(true);
        return thread;
    });

    // Só a thread reconciliador-lider toca nestes campos.
    private final Map<String, Integer> subreplicadoVisto = new HashMap<>();
    private long geracaoPublicada = -1;
    private long ultimaPublicacao;

    private final AtomicBoolean manifestoAgendado = new AtomicBoolean();
    private volatile String ultimoManifesto;
    private boolean ativo;
    /** Inventários que chegaram antes de o reconciliador estar ativo (arranque ou recuperação). */
    private final Map<String, List<String>> inventariosPendentes = new HashMap<>();

    Reconciler(Catalog catalogo, ReplicaRegistry registo, Replicacao replicacao, Recovery recovery,
               Pedidos pedidos, Desafios desafios, Manifestos manifestos, ChunkCrypto crypto,
               Replicacao.Publicador publicador, Eventos eventos, Path pastaSelados) {
        this.catalogo = catalogo;
        this.registo = registo;
        this.replicacao = replicacao;
        this.recovery = recovery;
        this.pedidos = pedidos;
        this.desafios = desafios;
        this.manifestos = manifestos;
        this.crypto = crypto;
        this.publicador = publicador;
        this.eventos = eventos;
        this.pastaSelados = pastaSelados;
    }

    // ------------------------------------------------------------------ ciclo de vida

    /**
     * Começa a reconciliar. Antes disto, os inventários só ficam em fila: com o catálogo ainda por
     * reconstruir (arranque ou recuperação total), tudo o que as réplicas têm pareceria desconhecido e
     * seria apagado.
     */
    void ativar() {
        Map<String, List<String>> fila;
        synchronized (this) {
            ativo = true;
            fila = new HashMap<>(inventariosPendentes);
            inventariosPendentes.clear();
        }
        fila.forEach((replica, ids) -> replicacao.executar(() -> aplicarInventario(replica, ids)));
        executor.scheduleWithFixedDelay(this::ronda, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS,
                TimeUnit.MILLISECONDS);
    }

    /** Descarta os inventários em fila (a recuperação total pede-os de novo, já com o catálogo feito). */
    synchronized void limparPendentes() {
        inventariosPendentes.clear();
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    // ------------------------------------------------------------------ entradas

    /** {@code INVENTARIO} de uma réplica, depois de cada ligação autenticada. */
    void onInventario(String replica, List<String> chunkIds) {
        synchronized (this) {
            if (!ativo) {
                inventariosPendentes.put(replica, chunkIds);
                return;
            }
        }
        replicacao.executar(() -> aplicarInventario(replica, chunkIds));
    }

    /** O mesmo, mas síncrono e sem passar pela fila: usado pela recuperação total. */
    void inventarioDeRecuperacao(String replica, List<String> chunkIds) throws IOException, InterruptedException {
        try {
            replicacao.executarEEsperar(() -> {
                aplicarInventario(replica, chunkIds);
                return null;
            });
        } catch (InterruptedException erro) {
            throw erro;
        } catch (Exception erro) {
            throw new IOException("inventário de " + replica + ": " + erro, erro);
        }
    }

    /** O catálogo mudou: republica o manifesto daqui a pouco (várias alterações seguidas dão uma só). */
    void catalogoMudou() {
        if (!ativoAgora() || !manifestoAgendado.compareAndSet(false, true)) {
            return;
        }
        try {
            executor.schedule(() -> {
                manifestoAgendado.set(false);
                passo("manifesto", this::publicarManifesto);
            }, 200, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException erro) {
            manifestoAgendado.set(false); // a fechar
        }
    }

    private synchronized boolean ativoAgora() {
        return ativo;
    }

    // ------------------------------------------------------------------ ronda

    void ronda() {
        passo("reparar", this::repararSubreplicados);
        passo("excesso", this::removerExcesso);
        passo("posse", this::desafiarPosse);
        passo("manifesto", this::publicarManifesto);
    }

    private void passo(String nome, Passo passo) {
        try {
            passo.correr();
        } catch (InterruptedException erro) {
            Thread.currentThread().interrupt();
        } catch (Exception erro) {
            // Uma ronda que falha nunca pode matar as seguintes (scheduleWithFixedDelay pararia).
            eventos.tentar("ERRO", "reconciliador/" + nome + ": " + erro);
        }
    }

    /** Número de cópias em réplicas que não estão MORTA (ou só VIVA, na Falha 4). */
    private static int contar(List<String> replicas, Map<String, HeartbeatMonitor.Estado> estados,
                              boolean soVivas) {
        int n = 0;
        for (String id : replicas) {
            HeartbeatMonitor.Estado e = estados.get(id);
            if (e == HeartbeatMonitor.Estado.VIVA || (!soVivas && e == HeartbeatMonitor.Estado.SUSPEITA)) {
                n++;
            }
        }
        return n;
    }

    // ------------------------------------------------------------------ 1. reparar

    void repararSubreplicados() throws Exception {
        int r = catalogo.r();
        // Falha 4 (experiência 8): só as VIVA contam, por isso uma réplica SUSPEITA já provoca reparações.
        boolean soVivas = Wire.falha("so-vivas");
        Map<String, HeartbeatMonitor.Estado> estados = registo.estados();
        record Sub(EntradaCatalogo entrada, int copias) {
        }
        List<Sub> subs = new ArrayList<>();
        Set<String> subIds = new HashSet<>();
        for (EntradaCatalogo e : catalogo.entradas()) {
            int n = contar(e.replicas(), estados, soVivas);
            if (n < r) {
                subs.add(new Sub(e, n));
                subIds.add(e.chunkId());
            }
        }
        subreplicadoVisto.keySet().retainAll(subIds);
        // Os que têm menos cópias primeiro; a ordem de LSN desempata.
        subs.sort(Comparator.comparingInt(Sub::copias).thenComparingLong(s -> s.entrada().lsnDe()));
        int reparados = 0;
        for (Sub s : subs) {
            String id = s.entrada().chunkId();
            Integer visto = subreplicadoVisto.put(id, s.copias());
            if (visto == null || visto != s.copias()) {
                eventos.tentar("SUBREPLICADO", id + " " + s.copias() + "/" + r);
            }
            if (reparados >= Wire.REPARACOES_POR_RONDA) {
                continue; // fica para a ronda seguinte
            }
            if (replicacao.emReparacao(id)) {
                continue;
            }
            if (repararUm(s.entrada())) {
                reparados++;
            }
        }
    }

    /** Obtém os bytes (de {@code selados/} ou de um FETCH) e entrega-os à thread dona. */
    private boolean repararUm(EntradaCatalogo e) throws InterruptedException {
        String id = e.chunkId();
        byte[] hdr = null;
        byte[] bin = null;
        String origem = null;
        Path ficheiroBin = pastaSelados.resolve(id + ".bin");
        Path ficheiroHdr = pastaSelados.resolve(id + ".hdr");
        if (Files.isRegularFile(ficheiroBin) && Files.isRegularFile(ficheiroHdr)) {
            try {
                byte[] lido = Files.readAllBytes(ficheiroBin);
                if (Placement.hex(lido).equals(id)) {
                    bin = lido;
                    hdr = Files.readAllBytes(ficheiroHdr);
                    origem = "selados";
                } else {
                    eventos.tentar("INTEGRIDADE", id + ";selados");
                }
            } catch (IOException erro) {
                eventos.tentar("ERRO", "reparação: " + erro.getMessage());
            }
        }
        if (bin == null) {
            Recovery.Obtido o = recovery.obter(id, recovery.candidatas(id), false, e, new ArrayList<>());
            if (o == null) {
                eventos.tentar("ERRO", "reparação de " + id + ": nenhuma réplica com o chunk respondeu");
                return false;
            }
            hdr = (o.selado().cabecalho() + "\n").getBytes(StandardCharsets.US_ASCII);
            bin = o.selado().cifrado();
            origem = o.replica();
        }
        replicacao.reparar(id, hdr, bin, origem);
        return true;
    }

    // ------------------------------------------------------------------ 2. excesso

    void removerExcesso() throws Exception {
        int r = catalogo.r();
        Map<String, HeartbeatMonitor.Estado> estados = registo.estados();
        for (EntradaCatalogo e : catalogo.entradas()) {
            if (contar(e.replicas(), estados, false) > r) {
                String id = e.chunkId();
                replicacao.executarEEsperar(() -> {
                    removerExcessoAgora(id);
                    return null;
                });
            }
        }
    }

    /** Corre na thread dona. Relê as cópias: um ACK ou inventário pode ter mudado o número entretanto. */
    private void removerExcessoAgora(String chunkId) {
        EntradaCatalogo e = catalogo.entrada(chunkId);
        if (e == null || replicacao.emReparacao(chunkId)) {
            return;
        }
        List<String> naoMortas = catalogo.copiasNaoMortas(chunkId, registo);
        int r = catalogo.r();
        if (naoMortas.size() <= r) {
            return;
        }
        eventos.tentar("EXCESSO", chunkId + ";" + naoMortas.size() + "/" + r);
        // Apaga das réplicas com menos espaço livre: ficam as que ainda têm mais folga.
        List<ReplicaRegistry.Vista> vistas = new ArrayList<>();
        for (String id : naoMortas) {
            ReplicaRegistry.Vista v = registo.vista(id);
            if (v != null) {
                vistas.add(v);
            }
        }
        vistas.sort(Comparator.comparingLong(ReplicaRegistry.Vista::livre).thenComparing(ReplicaRegistry.Vista::id));
        int apagar = naoMortas.size() - r;
        for (int i = 0; i < apagar && i < vistas.size(); i++) {
            String replica = vistas.get(i).id();
            try {
                catalogo.removerReplica(chunkId, replica);
            } catch (IOException erro) {
                eventos.tentar("ERRO", "catálogo: " + erro.getMessage());
                return;
            }
            publicador.publish(Wire.topicoReplica(replica), new Wire.Delete(chunkId).encode());
            registo.libertarUsados(replica, e.tamanho());
            eventos.tentar("REMOVIDO", chunkId + ";" + replica);
        }
        catalogoMudou();
    }

    // ------------------------------------------------------------------ inventário de uma réplica

    /** Corre na thread dona. */
    private void aplicarInventario(String replica, List<String> chunkIds) {
        try {
            Set<String> tem = new HashSet<>(chunkIds);
            if (registo.estado(replica) == HeartbeatMonitor.Estado.MORTA) {
                eventos.tentar("REGRESSO", replica);
            }
            List<String> comMais = new ArrayList<>();
            for (String chunkId : chunkIds) {
                EntradaCatalogo e = catalogo.entrada(chunkId);
                if (e == null) {
                    if (Files.exists(pastaSelados.resolve(chunkId + ".bin"))) {
                        continue; // o líder ainda o vai registar (sincronização do arranque)
                    }
                    eventos.tentar("DESCONHECIDO", chunkId + ";" + replica);
                    publicador.publish(Wire.topicoReplica(replica), new Wire.Delete(chunkId).encode());
                    eventos.tentar("REMOVIDO", chunkId + ";" + replica);
                } else if (!e.replicas().contains(replica)) {
                    catalogo.adicionarReplica(chunkId, replica);
                    comMais.add(chunkId);
                }
            }
            // Cópias que o catálogo atribui à réplica e ela já não tem.
            for (EntradaCatalogo e : catalogo.entradas()) {
                if (e.replicas().contains(replica) && !tem.contains(e.chunkId())) {
                    catalogo.removerReplica(e.chunkId(), replica);
                    eventos.tentar("COPIA-EM-FALTA", e.chunkId() + ";" + replica);
                }
            }
            for (String chunkId : comMais) {
                removerExcessoAgora(chunkId);
            }
            String manifesto = ultimoManifesto;
            if (manifesto != null) {
                publicador.publish(Wire.topicoReplica(replica), manifesto); // põe a réplica em dia
            }
            catalogoMudou();
        } catch (IOException erro) {
            eventos.tentar("ERRO", "inventário de " + replica + ": " + erro.getMessage());
        }
    }

    // ------------------------------------------------------------------ 3. posse

    void desafiarPosse() throws Exception {
        Set<String> vivas = new HashSet<>(registo.vivas());
        if (vivas.isEmpty()) {
            return;
        }
        List<String[]> pares = new ArrayList<>(); // {chunkId, replica}
        for (EntradaCatalogo e : catalogo.entradas()) {
            for (String replica : e.replicas()) {
                if (vivas.contains(replica) && garantirDesafios(e.chunkId())) {
                    pares.add(new String[]{e.chunkId(), replica});
                }
            }
        }
        if (pares.isEmpty()) {
            return;
        }
        String[] par = pares.get(aleatorio.nextInt(pares.size()));
        String chunkId = par[0];
        String replica = par[1];
        Desafios.Desafio desafio = desafios.usar(chunkId);
        if (desafio == null) {
            return;
        }
        String pedido = pedidos.novoId();
        CompletableFuture<Wire.Posse> futuro = pedidos.esperar(pedido, replica);
        String resposta = null;
        try {
            if (publicador.publish(Wire.topicoReplica(replica), desafio.pedido(pedido).encode()) > 0) {
                try {
                    resposta = futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS).sha256();
                } catch (TimeoutException erro) {
                    resposta = null;
                }
            }
        } finally {
            pedidos.fechar(pedido);
        }
        if (desafio.esperado().equals(resposta)) {
            eventos.tentar("POSSE", chunkId + ";" + replica);
            return;
        }
        eventos.tentar("POSSE_FALHOU", chunkId + ";" + replica);
        // Resposta errada: o ficheiro está corrompido, apaga-se. Sem resposta: só se retira do catálogo.
        replicacao.descartarCopia(chunkId, replica, resposta != null);
    }

    /** Há um desafio por usar para o chunk? Se não, gera outros a partir de {@code selados/}, se lá estiver. */
    private boolean garantirDesafios(String chunkId) {
        if (desafios.temLivre(chunkId)) {
            return true;
        }
        try {
            Path bin = pastaSelados.resolve(chunkId + ".bin");
            if (!Files.isRegularFile(bin)) {
                return false;
            }
            byte[] bytes = Files.readAllBytes(bin);
            if (!Placement.hex(bytes).equals(chunkId)) {
                return false;
            }
            desafios.gerar(chunkId, bytes);
            return desafios.temLivre(chunkId);
        } catch (IOException erro) {
            return false;
        }
    }

    // ------------------------------------------------------------------ 4. manifesto

    void publicarManifesto() throws IOException, GeneralSecurityException {
        long agora = System.currentTimeMillis();
        long geracao = catalogo.geracao();
        boolean mudou = geracao != geracaoPublicada;
        if (!mudou && agora - ultimaPublicacao < Wire.MANIFESTO_MS) {
            return;
        }
        List<String> destinos = new ArrayList<>();
        registo.estados().forEach((id, estado) -> {
            if (estado != HeartbeatMonitor.Estado.MORTA) {
                destinos.add(id);
            }
        });
        byte[] corpo = catalogo.paraManifesto();
        if (corpo.length == 0 || destinos.isEmpty()) {
            return;
        }
        String mensagem;
        if (mudou || ultimoManifesto == null) {
            long versao = manifestos.proxima(registo.versaoManifestoMaxima());
            Sealed s = Manifestos.selar(crypto, versao, corpo);
            mensagem = new Wire.Manifesto(versao, s.chunkId(), s.keyVersion(), s.salt(), s.nonce(),
                    s.cifrado()).encode();
            ultimoManifesto = mensagem;
            eventos.tentar("MANIFESTO", Long.toString(versao));
        } else {
            mensagem = ultimoManifesto; // sem alterações: repete-se a mesma versão
        }
        for (String id : destinos) {
            publicador.publish(Wire.topicoReplica(id), mensagem);
        }
        geracaoPublicada = geracao;
        ultimaPublicacao = agora;
    }

    // ------------------------------------------------------------------ estado

    Contagem contagem() {
        int r = catalogo.r();
        Map<String, HeartbeatMonitor.Estado> estados = registo.estados();
        int menos = 0;
        int igual = 0;
        int mais = 0;
        for (EntradaCatalogo e : catalogo.entradas()) {
            int n = contar(e.replicas(), estados, false);
            if (n < r) {
                menos++;
            } else if (n == r) {
                igual++;
            } else {
                mais++;
            }
        }
        return new Contagem(menos, igual, mais, replicacao.reparacoesEmCurso(), manifestos.versao());
    }
}
