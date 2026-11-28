package tpf;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Estado das réplicas conhecidas pelo líder: estado de vida, quota, usados e reservas.
 *
 * <p>É partilhado pelas callbacks do WebSocket ({@code HB}), pela thread de replicação (reservas e
 * ACK), pelo temporizador de heartbeats e pelos eventos JDA ({@code /estado}, {@code /replica-remover}).
 * Todos os métodos públicos são {@code synchronized} no próprio objeto.
 */
final class ReplicaRegistry {

    /** Cópia imutável do estado de uma réplica, para mostrar fora do lock. */
    record Vista(String id, HeartbeatMonitor.Estado estado, long quota, long usados, long reservados) {
        long livre() {
            return quota - usados - reservados;
        }
    }

    private static final class Info {
        final String id;
        final HeartbeatMonitor monitor;
        HeartbeatMonitor.Estado estado = HeartbeatMonitor.Estado.VIVA;
        long quota;
        long usados;
        long reservados;

        Info(String id, long agora) {
            this.id = id;
            this.monitor = new HeartbeatMonitor(agora);
        }

        long livre() {
            return quota - usados - reservados;
        }
    }

    private final Map<String, Info> replicas = new TreeMap<>();
    private final Eventos eventos;

    ReplicaRegistry(Eventos eventos) {
        this.eventos = eventos;
    }

    synchronized void onHeartbeat(String id, long usados, long quota, long agora) {
        Info info = replicas.get(id);
        if (info == null) {
            info = new Info(id, agora);
            replicas.put(id, info);
            eventos.tentar("ESTADO", id + " NOVA -> VIVA");
        }
        info.usados = usados;
        info.quota = quota;
        info.monitor.onHeartbeat(agora);
        mudar(info, HeartbeatMonitor.Estado.VIVA);
    }

    synchronized void atualizarEstados(long agora) {
        for (Info info : replicas.values()) {
            mudar(info, info.monitor.estado(agora));
        }
    }

    private void mudar(Info info, HeartbeatMonitor.Estado novo) {
        if (info.estado != novo) {
            eventos.tentar("ESTADO", info.id + " " + info.estado + " -> " + novo);
            info.estado = novo;
        }
    }

    /**
     * Escolhe até {@code count} réplicas para o chunk e reserva-lhes {@code tamanho} bytes.
     * Construir os candidatos, escolher e reservar acontecem sob o mesmo lock.
     */
    synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        List<Placement.Candidato> candidatos = new ArrayList<>();
        for (Info info : replicas.values()) {
            if (info.estado != HeartbeatMonitor.Estado.MORTA) {
                candidatos.add(new Placement.Candidato(info.id, info.livre()));
            }
        }
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatos, exclude);
        for (String id : escolhidas) {
            replicas.get(id).reservados += tamanho;
        }
        return escolhidas;
    }

    /** ACK válido: a reserva passa a ocupação, até o HB seguinte trazer o valor medido pela réplica. */
    synchronized void confirmarReserva(String id, long tamanho) {
        Info info = replicas.get(id);
        if (info != null) {
            info.reservados = Math.max(0, info.reservados - tamanho);
            info.usados += tamanho;
        }
    }

    /** ACK que chegou depois de a reserva ter sido libertada: só conta a ocupação. */
    synchronized void acrescentarUsados(String id, long tamanho) {
        Info info = replicas.get(id);
        if (info != null) {
            info.usados += tamanho;
        }
    }

    /** Fim de {@code ACK_TIMEOUT_MS} sem ACK: devolve o espaço reservado. */
    synchronized void libertar(String id, long tamanho) {
        Info info = replicas.get(id);
        if (info != null) {
            info.reservados = Math.max(0, info.reservados - tamanho);
        }
    }

    synchronized boolean remover(String id) {
        return replicas.remove(id) != null;
    }

    synchronized List<Vista> vistas() {
        List<Vista> lista = new ArrayList<>();
        for (Info info : replicas.values()) {
            lista.add(new Vista(info.id, info.estado, info.quota, info.usados, info.reservados));
        }
        return lista;
    }

    synchronized Vista vista(String id) {
        Info info = replicas.get(id);
        return info == null ? null : new Vista(info.id, info.estado, info.quota, info.usados, info.reservados);
    }
}
