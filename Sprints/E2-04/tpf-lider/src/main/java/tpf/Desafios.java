package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.Base64;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Desafios de posse ({@code POSSE?}), calculados quando o líder ainda tem os bytes do chunk. Cada um
 * é {@code chunkId;inicio;comprimento;nonce;esperado}, com {@code esperado = SHA-256(nonce || bytes)}
 * em hexadecimal, e guarda-se em {@code desafios.txt}. Um desafio só se usa uma vez: ao usá-lo sai do
 * ficheiro, para a réplica não poder responder com uma resposta antiga. Tudo {@code synchronized}.
 */
final class Desafios {
    record Desafio(String chunkId, long inicio, int comprimento, byte[] nonce, String esperado) {
        String linha() {
            return chunkId + ";" + inicio + ";" + comprimento + ";" + Base64.getEncoder().encodeToString(nonce)
                    + ";" + esperado;
        }

        static Desafio daLinha(String linha) {
            String[] c = linha.split(";", -1);
            if (c.length != 5) {
                throw new IllegalArgumentException("desafio com " + c.length + " campos");
            }
            return new Desafio(c[0], Long.parseLong(c[1]), Integer.parseInt(c[2]),
                    Base64.getDecoder().decode(c[3]), c[4]);
        }

        Wire.PossePedido pedido(String idPedido) {
            return new Wire.PossePedido(idPedido, chunkId, inicio, comprimento, nonce);
        }
    }

    private static final SecureRandom ALEATORIO = new SecureRandom();

    private final Path ficheiro;
    private final Map<String, Deque<Desafio>> porChunk = new LinkedHashMap<>();

    Desafios(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro;
        if (Files.exists(ficheiro)) {
            for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                if (!linha.isBlank()) {
                    Desafio d = Desafio.daLinha(linha);
                    porChunk.computeIfAbsent(d.chunkId(), k -> new ArrayDeque<>()).add(d);
                }
            }
        }
    }

    /** Gera {@code DESAFIOS_POR_CHUNK} desafios novos a partir dos bytes do {@code .bin}. */
    synchronized void gerar(String chunkId, byte[] bin) throws IOException {
        if (bin.length == 0) {
            return;
        }
        int comprimento = Math.min(Wire.DESAFIO_BYTES, bin.length);
        Deque<Desafio> fila = porChunk.computeIfAbsent(chunkId, k -> new ArrayDeque<>());
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            long inicio = bin.length == comprimento ? 0 : ALEATORIO.nextInt(bin.length - comprimento + 1);
            byte[] nonce = new byte[16];
            ALEATORIO.nextBytes(nonce);
            fila.add(new Desafio(chunkId, inicio, comprimento, nonce,
                    esperado(nonce, bin, (int) inicio, comprimento)));
        }
        gravar();
    }

    /** O que a réplica deve responder: {@code SHA-256(nonce || bytes)} em hexadecimal. */
    static String esperado(byte[] nonce, byte[] bytes, int inicio, int comprimento) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(nonce);
            sha.update(bytes, inicio, comprimento);
            return HexFormat.of().formatHex(sha.digest());
        } catch (NoSuchAlgorithmException erro) {
            throw new IllegalStateException(erro);
        }
    }

    synchronized boolean temLivre(String chunkId) {
        Deque<Desafio> fila = porChunk.get(chunkId);
        return fila != null && !fila.isEmpty();
    }

    /** Tira um desafio ainda não usado (e grava a remoção). Null se não houver. */
    synchronized Desafio usar(String chunkId) throws IOException {
        Deque<Desafio> fila = porChunk.get(chunkId);
        if (fila == null || fila.isEmpty()) {
            return null;
        }
        Desafio d = fila.poll();
        gravar();
        return d;
    }

    synchronized int total() {
        return porChunk.values().stream().mapToInt(Deque::size).sum();
    }

    private void gravar() throws IOException {
        StringBuilder t = new StringBuilder();
        for (Deque<Desafio> fila : porChunk.values()) {
            for (Desafio d : fila) {
                t.append(d.linha()).append('\n');
            }
        }
        Ficheiros.substituirAtomico(ficheiro, t.toString().getBytes(StandardCharsets.UTF_8));
    }
}
