package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Caminho de escrita replicada: catálogo, reserva e escolha, {@code STORE}, validação dos {@code ACK}
 * e rondas depois de {@code ACK_TIMEOUT_MS}.
 *
 * <p>Todo o estado das escritas em curso ({@code pendentes}) só é tocado pela thread única
 * {@code replicacao-lider}: o fim da selagem, os ACK que chegam pelo WebSocket e os temporizadores
 * apenas submetem tarefas a esse executor. O {@link Catalog} e o {@link ReplicaRegistry} têm o seu
 * próprio lock porque também são lidos por outras threads.
 *
 * <p>E2-04: esta thread é também a dona das alterações às cópias. As reparações, as remoções de
 * cópias em excesso e os inventários correm aqui (via {@link #executar}), na mesma ordem dos ACK. Assim
 * o reconciliador decide com um instantâneo do catálogo, mas cada ação volta a ler as cópias já dentro
 * desta thread, onde nenhum ACK pode chegar a meio.
 */
final class Replicacao implements AutoCloseable {

    /** Escrita de um chunk. Só acedido pela thread {@code replicacao-lider}. */
    private static final class Pendente {
        final EntradaCatalogo entrada;
        /** Réplicas que já receberam STORE deste chunk, em qualquer ronda. */
        final Set<String> enviadas = new LinkedHashSet<>();
        /** Réplicas da ronda atual que ainda têm espaço reservado à espera do ACK. */
        final Set<String> aguardam = new HashSet<>();
        /** Reparação: a mensagem STORE já montada (os bytes vieram de um FETCH, não de selados/). */
        String storeFixa;
        /** Reparação: de onde vieram os bytes ({@code selados} ou o id da réplica do FETCH). */
        String origem;
        int ronda;
        boolean terminado;
        ScheduledFuture<?> prazo;

        Pendente(EntradaCatalogo entrada) {
            this.entrada = entrada;
        }
    }

    private final Catalog catalogo;
    private final ReplicaRegistry registo;
    private final Eventos eventos;
    private final Path pastaSelados;
    private Publicador publicador;
    private Desafios desafios;
    private volatile Runnable aoMudar = () -> { };
    private final Map<String, Pendente> pendentes = new HashMap<>();
    /** Chunks com uma reparação em curso: escrita pela thread dona, lida por qualquer thread (/estado). */
    private final Set<String> emReparacao = ConcurrentHashMap.newKeySet();
    private volatile Thread dono;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(tarefa -> {
        Thread thread = new Thread(tarefa, "replicacao-lider");
        thread.setDaemon(true);
        dono = thread;
        return thread;
    });

    /** Como o STORE chega às réplicas: o hub em produção, uma lista nos testes. */
    interface Publicador {
        int publish(String topico, String mensagem);
    }

    Replicacao(Catalog catalogo, ReplicaRegistry registo, Eventos eventos, Path pastaSelados) {
        this.catalogo = catalogo;
        this.registo = registo;
        this.eventos = eventos;
        this.pastaSelados = pastaSelados;
    }

    /** R atual: pode mudar com {@code /config r}, por isso lê-se do catálogo a cada uso. */
    private int r() {
        return catalogo.r();
    }

    /** O hub só existe depois da replicação (precisa dela como recetor), por isso liga-se aqui. */
    void ligar(Publicador publicador) {
        this.publicador = publicador;
    }

    /** Os desafios de posse de cada chunk novo são gerados aqui, onde os bytes ainda estão à mão. */
    void usarDesafios(Desafios desafios) {
        this.desafios = desafios;
    }

    /** Chamado (na thread dona) sempre que o catálogo muda, para o manifesto ser republicado. */
    void aoMudarCatalogo(Runnable aviso) {
        this.aoMudar = aviso;
    }

    /** Há uma reparação deste chunk em curso? */
    boolean emReparacao(String chunkId) {
        return emReparacao.contains(chunkId);
    }

    int reparacoesEmCurso() {
        return emReparacao.size();
    }

    /** Corre {@code tarefa} na thread dona, depois das tarefas já submetidas. */
    void executar(Runnable tarefa) {
        executor.execute(() -> {
            try {
                tarefa.run();
            } catch (RuntimeException erro) {
                eventos.tentar("ERRO", "replicação: " + erro);
            }
        });
    }

    /** Como {@link #executar}, mas espera o resultado. Chamado da própria thread dona, corre logo. */
    <T> T executarEEsperar(Callable<T> tarefa) throws Exception {
        if (Thread.currentThread() == dono) {
            return tarefa.call();
        }
        return executor.submit(tarefa).get();
    }

    /**
     * Retira a cópia de {@code replica} do catálogo (cópia perdida ou corrompida) e, se {@code apagar},
     * manda-a apagar o ficheiro para o inventário seguinte não a voltar a registar.
     */
    void descartarCopia(String chunkId, String replica, boolean apagar) {
        executar(() -> {
            EntradaCatalogo entrada = catalogo.entrada(chunkId);
            if (entrada == null) {
                return;
            }
            try {
                catalogo.removerReplica(chunkId, replica);
            } catch (IOException erro) {
                eventos.tentar("ERRO", "catálogo: " + erro.getMessage());
                return;
            }
            if (apagar) {
                publicador.publish(Wire.topicoReplica(replica), new Wire.Delete(chunkId).encode());
                registo.libertarUsados(replica, entrada.tamanho());
            }
            aoMudar.run();
        });
    }

    /**
     * Reparação: o reconciliador já obteve (e verificou o hash de) os bytes do chunk, de {@code selados/}
     * ou de um FETCH. A decisão final é tomada aqui, na thread dona, com as cópias lidas de novo.
     */
    void reparar(String chunkId, byte[] hdr, byte[] bin, String origem) {
        executar(() -> repararAgora(chunkId, hdr, bin, origem));
    }

    // ------------------------------------------------------------------ entradas (qualquer thread)

    /** Fim da selagem: chamado com o lock do ArquivoLider, por isso só submete. */
    void aoSelar(ChunkSelado chunk) {
        executor.execute(() -> iniciar(chunk));
    }

    /** No arranque: chunks em {@code selados/} que ainda não estavam no catálogo. */
    void sincronizar(List<ChunkSelado> selados) {
        executor.execute(() -> {
            for (ChunkSelado chunk : selados) {
                if (catalogo.entrada(chunk.chunkId()) == null) {
                    iniciar(chunk);
                }
            }
        });
    }

    /** {@code ACK;<id>;<chunkId>;<sha256>} publicado em tpf-lider pela ligação {@code idLigacao}. */
    void onAck(String idLigacao, String idMensagem, String chunkId, String sha256) {
        executor.execute(() -> tratarAck(idLigacao, idMensagem, chunkId, sha256));
    }

    /** Espera que as tarefas já submetidas terminem (testes e experiências). */
    void esperar() throws InterruptedException {
        try {
            executor.submit(() -> { }).get();
        } catch (java.util.concurrent.ExecutionException erro) {
            throw new IllegalStateException(erro.getCause());
        }
    }

    // ------------------------------------------------------------------ thread replicacao-lider

    private void iniciar(ChunkSelado chunk) {
        EntradaCatalogo entrada = EntradaCatalogo.nova(chunk);
        try {
            catalogo.adicionar(entrada);
        } catch (IOException erro) {
            eventos.tentar("ERRO", "catálogo: " + erro.getMessage());
            return;
        }
        gerarDesafios(chunk.chunkId());
        aoMudar.run();
        Pendente p = new Pendente(entrada);
        pendentes.put(chunk.chunkId(), p);
        ronda(p);
    }

    private void gerarDesafios(String chunkId) {
        if (desafios == null) {
            return;
        }
        try {
            desafios.gerar(chunkId, Files.readAllBytes(pastaSelados.resolve(chunkId + ".bin")));
        } catch (IOException erro) {
            eventos.tentar("ERRO", "desafios de " + chunkId + ": " + erro.getMessage());
        }
    }

    private void repararAgora(String chunkId, byte[] hdr, byte[] bin, String origem) {
        EntradaCatalogo entrada = catalogo.entrada(chunkId);
        if (entrada == null) {
            return;
        }
        Pendente existente = pendentes.get(chunkId);
        if (existente != null && !existente.terminado) {
            return; // já há uma escrita deste chunk em curso
        }
        if (copiasVivas(chunkId) >= r()) {
            return; // entretanto um ACK ou um inventário trouxe as cópias que faltavam
        }
        Pendente p = new Pendente(entrada);
        Base64.Encoder b64 = Base64.getEncoder();
        p.storeFixa = "STORE;" + chunkId + ";" + b64.encodeToString(hdr) + ";" + b64.encodeToString(bin);
        p.origem = origem;
        pendentes.put(chunkId, p);
        emReparacao.add(chunkId);
        ronda(p);
    }

    /** Cópias do chunk em réplicas que não estão MORTA. */
    private int copiasVivas(String chunkId) {
        return catalogo.copiasNaoMortas(chunkId, registo).size();
    }

    private void terminar(Pendente p) {
        p.terminado = true;
        emReparacao.remove(p.entrada.chunkId());
    }

    private void ronda(Pendente p) {
        p.ronda++;
        String chunkId = p.entrada.chunkId();
        long tamanho = p.entrada.tamanho();
        int r = r();
        // Cópias em réplicas MORTA não contam, mas essas réplicas continuam excluídas: já têm o chunk.
        List<String> confirmadas = catalogo.copias(chunkId);
        int vivas = copiasVivas(chunkId);
        int faltam = r - vivas;
        Set<String> exclude = new HashSet<>(p.enviadas);
        exclude.addAll(confirmadas);
        eventos.tentar("RONDA", chunkId + " " + p.ronda);
        List<String> escolhidas = faltam > 0
                ? registo.reserveAndChoose(chunkId, tamanho, faltam, exclude) : List.of();
        if (vivas + escolhidas.size() < r) {
            eventos.tentar("SUBREPLICADO", chunkId + " " + (vivas + escolhidas.size()) + "/" + r);
        }
        if (!escolhidas.isEmpty()) {
            String store;
            try {
                store = p.storeFixa != null ? p.storeFixa : mensagemStore(chunkId);
            } catch (IOException erro) {
                for (String id : escolhidas) {
                    registo.libertar(id, tamanho);
                }
                eventos.tentar("ERRO", "não foi possível ler " + chunkId + ": " + erro.getMessage());
                terminar(p);
                return;
            }
            for (String id : escolhidas) {
                p.enviadas.add(id);
                p.aguardam.add(id);
                publicador.publish(Wire.topicoReplica(id), store);
                eventos.tentar("STORE", chunkId + " -> " + id);
                if (p.origem != null) {
                    eventos.tentar("REPARACAO", chunkId + ";" + p.origem + ";" + id);
                }
            }
        }
        int ronda = p.ronda;
        p.prazo = executor.schedule(() -> expirou(p, ronda), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private String mensagemStore(String chunkId) throws IOException {
        byte[] hdr = Files.readAllBytes(pastaSelados.resolve(chunkId + ".hdr"));
        byte[] bin = Files.readAllBytes(pastaSelados.resolve(chunkId + ".bin"));
        Base64.Encoder b64 = Base64.getEncoder();
        return "STORE;" + chunkId + ";" + b64.encodeToString(hdr) + ";" + b64.encodeToString(bin);
    }

    private void expirou(Pendente p, int ronda) {
        if (p.terminado || p.ronda != ronda) {
            return;
        }
        for (String id : p.aguardam) {
            registo.libertar(id, p.entrada.tamanho());
        }
        p.aguardam.clear();
        int copias = copiasVivas(p.entrada.chunkId());
        if (copias < r() && p.ronda < Wire.MAX_RONDAS) {
            ronda(p);
        } else {
            terminar(p);
            if (copias < r()) {
                eventos.tentar("SUBREPLICADO", p.entrada.chunkId() + " " + copias + "/" + r());
            }
        }
    }

    private void tratarAck(String idLigacao, String idMensagem, String chunkId, String sha256) {
        Pendente p = pendentes.get(chunkId);
        if (!sha256.equals(chunkId)) {
            rejeitar(chunkId, idLigacao, "hash-diferente");
            return;
        }
        if (!idMensagem.equals(idLigacao)) {
            rejeitar(chunkId, idLigacao, "id-" + idMensagem + "-diferente-da-ligacao");
            return;
        }
        if (p == null || !p.enviadas.contains(idLigacao)) {
            rejeitar(chunkId, idLigacao, "sem-store");
            return;
        }
        if (catalogo.copias(chunkId).contains(idLigacao)) {
            return;
        }
        EntradaCatalogo antes = catalogo.entrada(chunkId);
        EntradaCatalogo depois;
        try {
            depois = catalogo.confirmar(chunkId, idLigacao);
        } catch (IOException erro) {
            eventos.tentar("ERRO", "catálogo: " + erro.getMessage());
            return;
        }
        if (p.aguardam.remove(idLigacao)) {
            registo.confirmarReserva(idLigacao, p.entrada.tamanho());
        } else {
            registo.acrescentarUsados(idLigacao, p.entrada.tamanho());
        }
        eventos.tentar("ACK", chunkId + " " + idLigacao);
        if (antes.estado() != EntradaCatalogo.Estado.DURAVEL && depois.estado() == EntradaCatalogo.Estado.DURAVEL) {
            eventos.tentar("DURAVEL", chunkId);
        }
        aoMudar.run();
        if (copiasVivas(chunkId) >= r() && !p.terminado) {
            terminar(p);
            if (p.prazo != null) {
                p.prazo.cancel(false);
            }
            for (String id : p.aguardam) {
                registo.libertar(id, p.entrada.tamanho());
            }
            p.aguardam.clear();
        }
    }

    private void rejeitar(String chunkId, String id, String motivo) {
        eventos.tentar("ACK-REJEITADO", chunkId + " " + id + " " + motivo);
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
