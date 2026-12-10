package tpf;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Liga cada resposta (DATA, POSSE, INVENTARIO) ao pedido que a originou, pelo {@code pedido} da
 * mensagem. Uma resposta só conta se vier da réplica a quem o pedido foi feito (o id <em>autenticado</em>
 * da ligação, não o que está escrito na mensagem). Respostas atrasadas, de pedidos já fechados, são
 * descartadas. Usado por muitas threads: os hubs entregam, o reconciliador espera.
 */
final class Pedidos {
    private record Espera(String replica, CompletableFuture<Object> futuro) {
    }

    /** Respostas de vários destinatários ao mesmo pedido (difusão em {@code tpf-ctl}). */
    static final class Coleta<T> {
        private final List<T> respostas = new CopyOnWriteArrayList<>();

        List<T> respostas() {
            return new ArrayList<>(respostas);
        }
    }

    private final ConcurrentHashMap<String, Espera> esperas = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Coleta<Object>> coletas = new ConcurrentHashMap<>();
    private final AtomicLong contador = new AtomicLong();
    private final String prefixo;

    Pedidos() {
        byte[] b = new byte[3];
        new SecureRandom().nextBytes(b);
        prefixo = String.format("%02x%02x%02x", b[0], b[1], b[2]);
    }

    /** Um id de pedido novo: {@code [A-Za-z0-9_-]{1,64}}, único neste arranque. */
    String novoId() {
        return "p" + prefixo + Long.toString(contador.incrementAndGet(), 36);
    }

    /** Espera uma resposta de {@code replica} ao pedido {@code id}. */
    @SuppressWarnings("unchecked")
    <T> CompletableFuture<T> esperar(String id, String replica) {
        CompletableFuture<Object> f = new CompletableFuture<>();
        esperas.put(id, new Espera(replica, f));
        return (CompletableFuture<T>) (CompletableFuture<?>) f;
    }

    /** Aceita respostas de qualquer réplica ao pedido {@code id} até {@link #fechar}. */
    @SuppressWarnings("unchecked")
    <T> Coleta<T> coletar(String id) {
        Coleta<Object> c = new Coleta<>();
        coletas.put(id, c);
        return (Coleta<T>) (Coleta<?>) c;
    }

    /**
     * Entrega uma resposta. Devolve false se o pedido já não existe (resposta atrasada) ou se a réplica
     * autenticada não é a que foi interrogada.
     */
    boolean completar(String id, String replicaAutenticada, Object resposta) {
        Espera e = esperas.get(id);
        if (e != null) {
            if (!e.replica().equals(replicaAutenticada)) {
                return false;
            }
            return esperas.remove(id, e) && e.futuro().complete(resposta);
        }
        Coleta<Object> c = coletas.get(id);
        if (c != null) {
            c.respostas.add(resposta);
            return true;
        }
        return false;
    }

    void fechar(String id) {
        esperas.remove(id);
        coletas.remove(id);
    }
}
