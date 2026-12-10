package tpf;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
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
    record Vista(String id, HeartbeatMonitor.Estado estado, long quota, long usados, long reservados,
                 long versaoManifesto) {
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
        /** Versão do manifesto que a réplica anunciou no último HB. */
        long versaoManifesto;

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
        onHeartbeat(id, usados, quota, 0, agora);
    }

    synchronized void onHeartbeat(String id, long usados, long quota, long versaoManifesto, long agora) {
        Info info = replicas.get(id);
        if (info == null) {
            info = new Info(id, agora);
            replicas.put(id, info);
            eventos.tentar("ESTADO", id + " NOVA -> VIVA");
        }
        info.usados = usados;
        info.quota = quota;
        info.versaoManifesto = versaoManifesto;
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
        if (!Wire.falha("sem-reserva")) {
            // Falha 1 (experiência 8): sem esta reserva, duas escolhas seguidas veem o mesmo espaço livre
            // e as quotas deixam de ser respeitadas.
            for (String id : escolhidas) {
                replicas.get(id).reservados += tamanho;
            }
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

    /** {@code DELETE} enviado: o espaço do chunk fica livre até o HB seguinte trazer o valor medido. */
    synchronized void libertarUsados(String id, long tamanho) {
        Info info = replicas.get(id);
        if (info != null) {
            info.usados = Math.max(0, info.usados - tamanho);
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
            lista.add(vista(info));
        }
        return lista;
    }

    synchronized Vista vista(String id) {
        Info info = replicas.get(id);
        return info == null ? null : vista(info);
    }

    private static Vista vista(Info info) {
        return new Vista(info.id, info.estado, info.quota, info.usados, info.reservados, info.versaoManifesto);
    }

    // ------------------------------------------------------------------ consultas do reconciliador

    /** Estado de cada réplica conhecida, numa cópia consistente. */
    synchronized Map<String, HeartbeatMonitor.Estado> estados() {
        Map<String, HeartbeatMonitor.Estado> copia = new LinkedHashMap<>();
        for (Info info : replicas.values()) {
            copia.put(info.id, info.estado);
        }
        return copia;
    }

    /** Estado de uma réplica, ou null se não a conhecemos (nunca enviou HB, ou foi removida). */
    synchronized HeartbeatMonitor.Estado estado(String id) {
        Info info = replicas.get(id);
        return info == null ? null : info.estado;
    }

    /**
     * Das réplicas dadas, as que não estão {@code MORTA} (VIVA e SUSPEITA). Uma réplica desconhecida
     * conta como morta. Devolve uma cópia: quem chama não segura o lock do registo.
     */
    synchronized List<String> naoMortas(Collection<String> ids) {
        List<String> vivas = new ArrayList<>();
        for (String id : ids) {
            Info info = replicas.get(id);
            if (info != null && info.estado != HeartbeatMonitor.Estado.MORTA) {
                vivas.add(id);
            }
        }
        return vivas;
    }

    /** Ids das réplicas só no estado VIVA. */
    synchronized List<String> vivas() {
        List<String> ids = new ArrayList<>();
        for (Info info : replicas.values()) {
            if (info.estado == HeartbeatMonitor.Estado.VIVA) {
                ids.add(info.id);
            }
        }
        return ids;
    }

    /** Estimativa do tempo de resposta (ms): menor é melhor. Réplicas desconhecidas ficam no fim. */
    synchronized double tempoRespostaMs(String id) {
        Info info = replicas.get(id);
        return info == null ? Double.MAX_VALUE : info.monitor.tempoRespostaMs();
    }

    synchronized void registarLatencia(String id, long ms) {
        Info info = replicas.get(id);
        if (info != null) {
            info.monitor.registarLatencia(ms);
        }
    }

    /** A versão de manifesto mais alta que alguma réplica anunciou. */
    synchronized long versaoManifestoMaxima() {
        long maxima = 0;
        for (Info info : replicas.values()) {
            maxima = Math.max(maxima, info.versaoManifesto);
        }
        return maxima;
    }
}
