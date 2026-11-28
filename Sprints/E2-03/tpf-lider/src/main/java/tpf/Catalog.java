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
 * <p>Escreve a thread de replicação; lêem os eventos JDA ({@code /estado}). Todos os métodos são
 * {@code synchronized}. A memória só muda depois de o ficheiro novo estar gravado.
 */
final class Catalog {
    private final Path ficheiro;
    private final int r;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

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

    synchronized List<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? List.of() : e.replicas();
    }

    synchronized EntradaCatalogo entrada(String chunkId) {
        return entradas.get(chunkId);
    }

    synchronized List<EntradaCatalogo> entradas() {
        return new ArrayList<>(entradas.values());
    }

    int r() {
        return r;
    }

    private void aplicar(EntradaCatalogo entrada) throws IOException {
        EntradaCatalogo anterior = entradas.put(entrada.chunkId(), entrada);
        try {
            gravarAtomico();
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
        StringBuilder texto = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) {
            texto.append(e.linha()).append('\n');
        }
        Ficheiros.substituirAtomico(ficheiro, texto.toString().getBytes(StandardCharsets.UTF_8));
    }
}
