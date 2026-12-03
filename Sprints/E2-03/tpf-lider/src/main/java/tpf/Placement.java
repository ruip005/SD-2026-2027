package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/**
 * Rendezvous hashing ponderado pelo espaço livre. Função pura: não guarda estado nem faz reservas.
 */
final class Placement {

    /** Uma réplica candidata e o seu espaço livre efetivo ({@code quota − usados − reservados}). */
    record Candidato(String id, long livre) {
    }

    private static final double DOIS_53 = 0x1p53;

    private Placement() {
    }

    static List<String> choose(String chunkId, long tamanho, int count, Collection<Candidato> vivas,
                               Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.ALFA);
    }

    /** Versão com α explícito, usada na experiência 5 para comparar α = 0, 1 e 2. */
    static List<String> choose(String chunkId, long tamanho, int count, Collection<Candidato> vivas,
                               Set<String> exclude, double alfa) {
        record Pontuado(String id, double pontuacao) {
        }
        List<Pontuado> pontuados = new ArrayList<>();
        for (Candidato c : vivas) {
            if (exclude.contains(c.id()) || c.livre() < tamanho + Wire.MARGEM_BYTES) {
                continue;
            }
            pontuados.add(new Pontuado(c.id(), pontuacao(chunkId, c.id(), c.livre(), alfa)));
        }
        // Desempate pelo id: a mesma entrada dá sempre a mesma ordem.
        pontuados.sort(Comparator.comparingDouble(Pontuado::pontuacao).reversed()
                .thenComparing(Pontuado::id));
        List<String> escolhidas = new ArrayList<>();
        for (int i = 0; i < pontuados.size() && escolhidas.size() < count; i++) {
            escolhidas.add(pontuados.get(i).id());
        }
        return escolhidas;
    }

    /** {@code livre^α / −ln(u)}. */
    static double pontuacao(String chunkId, String replicaId, long livre, double alfa) {
        return Math.pow(livre, alfa) / -Math.log(u(chunkId, replicaId));
    }

    /** Primeiros 53 bits de SHA-256(chunkId|replicaId), mapeados para ]0,1[ como (v + 0.5) / 2^53. */
    static double u(String chunkId, String replicaId) {
        byte[] h = sha256((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
        long primeiros64 = 0;
        for (int i = 0; i < 8; i++) {
            primeiros64 = (primeiros64 << 8) | (h[i] & 0xff);
        }
        long v = primeiros64 >>> 11;
        return (v + 0.5) / DOIS_53;
    }

    /** SHA-256 em hexadecimal (o formato dos chunkId). */
    static String hex(byte[] dados) {
        StringBuilder t = new StringBuilder(64);
        for (byte b : sha256(dados)) {
            t.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
        }
        return t.toString();
    }

    private static byte[] sha256(byte[] dados) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(dados);
        } catch (NoSuchAlgorithmException erro) {
            throw new IllegalStateException(erro);
        }
    }
}
