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
 */
final class Replicacao implements AutoCloseable {

    /** Escrita de um chunk. Só acedido pela thread {@code replicacao-lider}. */
    private static final class Pendente {
        final EntradaCatalogo entrada;
        /** Réplicas que já receberam STORE deste chunk, em qualquer ronda. */
        final Set<String> enviadas = new LinkedHashSet<>();
        /** Réplicas da ronda atual que ainda têm espaço reservado à espera do ACK. */
        final Set<String> aguardam = new HashSet<>();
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
    private final int r;
    private Publicador publicador;
    private final Map<String, Pendente> pendentes = new HashMap<>();
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(tarefa -> {
        Thread thread = new Thread(tarefa, "replicacao-lider");
        thread.setDaemon(true);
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
        this.r = catalogo.r();
    }

    /** O hub só existe depois da replicação (precisa dela como recetor), por isso liga-se aqui. */
    void ligar(Publicador publicador) {
        this.publicador = publicador;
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
        Pendente p = new Pendente(entrada);
        pendentes.put(chunk.chunkId(), p);
        ronda(p);
    }

    private void ronda(Pendente p) {
        p.ronda++;
        String chunkId = p.entrada.chunkId();
        long tamanho = p.entrada.tamanho();
        List<String> confirmadas = catalogo.copias(chunkId);
        int faltam = r - confirmadas.size();
        Set<String> exclude = new HashSet<>(p.enviadas);
        exclude.addAll(confirmadas);
        eventos.tentar("RONDA", chunkId + " " + p.ronda);
        List<String> escolhidas = registo.reserveAndChoose(chunkId, tamanho, faltam, exclude);
        if (confirmadas.size() + escolhidas.size() < r) {
            eventos.tentar("SUBREPLICADO", chunkId + " " + (confirmadas.size() + escolhidas.size()) + "/" + r);
        }
        if (!escolhidas.isEmpty()) {
            String store;
            try {
                store = mensagemStore(chunkId);
            } catch (IOException erro) {
                for (String id : escolhidas) {
                    registo.libertar(id, tamanho);
                }
                eventos.tentar("ERRO", "não foi possível ler " + chunkId + ": " + erro.getMessage());
                p.terminado = true;
                return;
            }
            for (String id : escolhidas) {
                p.enviadas.add(id);
                p.aguardam.add(id);
                publicador.publish(Wire.topicoReplica(id), store);
                eventos.tentar("STORE", chunkId + " -> " + id);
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
        int copias = catalogo.copias(p.entrada.chunkId()).size();
        if (copias < r && p.ronda < Wire.MAX_RONDAS) {
            ronda(p);
        } else {
            p.terminado = true;
            if (copias < r) {
                eventos.tentar("SUBREPLICADO", p.entrada.chunkId() + " " + copias + "/" + r);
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
        if (depois.replicas().size() >= r && !p.terminado) {
            p.terminado = true;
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
