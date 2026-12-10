package tpf;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Uma linha de {@code catalogo.txt}: {@code chunkId;lsnDe;lsnAte;tamanho;replicas;estado}.
 * Imutável: cada alteração cria uma entrada nova.
 */
record EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho, List<String> replicas,
                       Estado estado) {

    enum Estado { SELADO, DURAVEL }

    EntradaCatalogo {
        if (!chunkId.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("chunkId inválido: " + chunkId);
        }
        if (lsnDe < 1 || lsnAte < lsnDe || tamanho <= 0) {
            throw new IllegalArgumentException("entrada de catálogo inválida: " + chunkId);
        }
        replicas = List.copyOf(replicas);
    }

    static EntradaCatalogo nova(ChunkSelado chunk) {
        return new EntradaCatalogo(chunk.chunkId(), chunk.lsnDe(), chunk.lsnAte(), chunk.tamanho(), List.of(),
                Estado.SELADO);
    }

    /** Nova entrada com mais uma cópia confirmada; o estado é recalculado com {@code acksDuravel}. */
    EntradaCatalogo comCopia(String replica, int acksDuravel) {
        if (replicas.contains(replica)) {
            return this;
        }
        List<String> novas = new ArrayList<>(replicas);
        novas.add(replica);
        Estado novo = novas.size() >= acksDuravel ? Estado.DURAVEL : estado;
        return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, novas, novo);
    }

    /**
     * Nova entrada sem a cópia de {@code replica}. O estado não regride: um chunk que chegou a DURAVEL
     * continua DURAVEL (a durabilidade foi alcançada); quem trata das cópias em falta é o reconciliador.
     */
    EntradaCatalogo semCopia(String replica) {
        if (!replicas.contains(replica)) {
            return this;
        }
        List<String> novas = new ArrayList<>(replicas);
        novas.remove(replica);
        return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, novas, estado);
    }

    String linha() {
        return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";" + String.join(",", replicas) + ";" + estado;
    }

    static EntradaCatalogo daLinha(String linha) {
        String[] c = linha.split(";", -1);
        if (c.length != 6) {
            throw new IllegalArgumentException("linha de catálogo com " + c.length + " campos");
        }
        List<String> replicas = c[4].isEmpty() ? List.of() : Arrays.asList(c[4].split(","));
        return new EntradaCatalogo(c[0], Long.parseLong(c[1]), Long.parseLong(c[2]), Long.parseLong(c[3]),
                replicas, Estado.valueOf(c[5]));
    }
}
