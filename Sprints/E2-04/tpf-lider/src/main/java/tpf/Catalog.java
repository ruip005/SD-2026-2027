package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Catálogo do líder: para cada chunk, onde estão as cópias confirmadas. Fica em {@code catalogo.txt}
 * e é reescrito por inteiro, de forma atómica, a cada alteração.
 *
 * <p>Escrevem a thread de replicação (ACK, reparações, inventários) e o reconciliador; lêem os eventos
 * JDA ({@code /estado}, {@code /recuperar}). Todos os métodos são {@code synchronized}, por isso cada
 * leitura vê o catálogo antes ou depois de uma alteração, nunca a meio. A memória só muda depois de o
 * ficheiro novo estar gravado. Nenhum método chama o {@link ReplicaRegistry} com o lock do catálogo:
 * quem precisa de cruzar os dois copia primeiro o que quer e consulta depois.
 */
final class Catalog {
    private final Path ficheiro;
    private volatile int r;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    /** Sobe a cada alteração: o reconciliador compara-a com a do último manifesto publicado. */
    private long geracao;

    private Catalog(Path ficheiro, int r) {
        this.ficheiro = ficheiro;
        this.r = r;
    }

    static Catalog carregar(Path ficheiro, int r) throws IOException {
        Catalog catalogo = new Catalog(ficheiro, r);
        if (Files.exists(ficheiro)) {
            int numero = 0;
            for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                numero++;
                if (linha.isBlank()) {
                    continue;
                }
                try {
                    EntradaCatalogo e = EntradaCatalogo.daLinha(linha);
                    catalogo.entradas.put(e.chunkId(), e);
                } catch (RuntimeException erro) {
                    throw new IOException("catalogo.txt: linha " + numero + " inválida", erro);
                }
            }
        }
        return catalogo;
    }

    /** Acrescenta um chunk com estado SELADO. Devolve false se já lá estava. */
    synchronized boolean adicionar(EntradaCatalogo entrada) throws IOException {
        if (entradas.containsKey(entrada.chunkId())) {
            return false;
        }
        aplicar(entrada);
        return true;
    }

    /** Regista uma cópia confirmada e devolve a entrada resultante (null se o chunk não existir). */
    synchronized EntradaCatalogo confirmar(String chunkId, String replica) throws IOException {
        return adicionarReplica(chunkId, replica);
    }

    /**
     * Regista que {@code replica} tem o chunk (ACK válido, ou inventário de uma réplica que regressou).
     * Devolve a entrada resultante, ou null se o chunk não existir.
     */
    synchronized EntradaCatalogo adicionarReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo atual = entradas.get(chunkId);
        if (atual == null) {
            return null;
        }
        EntradaCatalogo nova = atual.comCopia(replica, Wire.acksDuravel(r));
        if (nova != atual) {
            aplicar(nova);
        }
        return nova;
    }

    /** Retira a cópia de {@code replica} (cópia perdida, corrompida ou apagada). Null se o chunk não existir. */
    synchronized EntradaCatalogo removerReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo atual = entradas.get(chunkId);
        if (atual == null) {
            return null;
        }
        EntradaCatalogo nova = atual.semCopia(replica);
        if (nova != atual) {
            aplicar(nova);
        }
        return nova;
    }

    synchronized List<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? List.of() : e.replicas();
    }

    /**
     * As cópias do chunk em réplicas que não estão {@code MORTA}. Copia a lista com o lock do catálogo e
     * só depois consulta o registo, para os dois locks nunca estarem presos ao mesmo tempo.
     */
    List<String> copiasNaoMortas(String chunkId, ReplicaRegistry registo) {
        return registo.naoMortas(copias(chunkId));
    }

    synchronized EntradaCatalogo entrada(String chunkId) {
        return entradas.get(chunkId);
    }

    synchronized List<EntradaCatalogo> entradas() {
        return new ArrayList<>(entradas.values());
    }

    /** Os chunks cujo intervalo de LSN cobre algum LSN de {@code [lsnDe, lsnAte]}, por ordem de LSN. */
    synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> lista = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.lsnDe() <= lsnAte && e.lsnAte() >= lsnDe) {
                lista.add(e);
            }
        }
        lista.sort(java.util.Comparator.comparingLong(EntradaCatalogo::lsnDe));
        return lista;
    }

    synchronized long geracao() {
        return geracao;
    }

    int r() {
        return r;
    }

    /** {@code /config r <n>}: o reconciliador converge para o novo valor nas rondas seguintes. */
    void definirR(int novo) {
        if (novo < 1) {
            throw new IllegalArgumentException("R tem de ser positivo");
        }
        r = novo;
    }

    // ------------------------------------------------------------------ manifesto

    /**
     * O catálogo completo, serializado: uma linha por chunk, no mesmo formato de {@code catalogo.txt}
     * ({@code chunkId;lsnDe;lsnAte;tamanho;replicas;estado}), por ordem de inserção. É o corpo que o
     * manifesto cifra; a versão vai à frente dele (ver {@link Manifestos}).
     */
    synchronized byte[] paraManifesto() {
        return texto(entradas).getBytes(StandardCharsets.UTF_8);
    }

    /** Reconstrói as entradas a partir do corpo de um manifesto. Recusa linhas inválidas. */
    static List<EntradaCatalogo> deManifesto(byte[] corpo) {
        List<EntradaCatalogo> lista = new ArrayList<>();
        for (String linha : new String(corpo, StandardCharsets.UTF_8).split("\n", -1)) {
            if (!linha.isBlank()) {
                lista.add(EntradaCatalogo.daLinha(linha));
            }
        }
        return lista;
    }

    /**
     * Substitui o catálogo inteiro (recuperação total): grava o ficheiro de forma atómica e só depois
     * troca a memória.
     */
    synchronized void substituir(List<EntradaCatalogo> novas) throws IOException {
        Map<String, EntradaCatalogo> novo = new LinkedHashMap<>();
        for (EntradaCatalogo e : novas) {
            novo.put(e.chunkId(), e);
        }
        Ficheiros.substituirAtomico(ficheiro, texto(novo).getBytes(StandardCharsets.UTF_8));
        entradas.clear();
        entradas.putAll(novo);
        geracao++;
    }

    // ------------------------------------------------------------------ interno

    private static String texto(Map<String, EntradaCatalogo> mapa) {
        StringBuilder texto = new StringBuilder();
        for (EntradaCatalogo e : mapa.values()) {
            texto.append(e.linha()).append('\n');
        }
        return texto.toString();
    }

    private void aplicar(EntradaCatalogo entrada) throws IOException {
        EntradaCatalogo anterior = entradas.put(entrada.chunkId(), entrada);
        try {
            gravarAtomico();
            geracao++;
        } catch (IOException erro) {
            if (anterior == null) {
                entradas.remove(entrada.chunkId());
            } else {
                entradas.put(entrada.chunkId(), anterior);
            }
            throw erro;
        }
    }

    synchronized void gravarAtomico() throws IOException {
        Ficheiros.substituirAtomico(ficheiro, texto(entradas).getBytes(StandardCharsets.UTF_8));
    }
}
