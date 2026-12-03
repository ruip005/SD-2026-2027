package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Chunks cifrados guardados pela réplica em {@code dados-<id>/}: {@code <chunkId>.bin} e
 * {@code <chunkId>.hdr}. A réplica nunca vê texto em claro nem chaves de cifra.
 *
 * <p>Os métodos são {@code synchronized}: o {@code STORE} corre na thread de trabalho e o
 * heartbeat lê {@code usados} noutra.
 */
final class Armazem {

    enum Tipo { ACK, JA_EXISTIA, QUOTA, HASH, INVALIDO }

    record Resposta(Tipo tipo, String sha256, String detalhe) {
    }

    private final Path pasta;
    private final long quota;
    private long usados;

    Armazem(Path pasta, long quota) throws IOException {
        this.pasta = pasta;
        this.quota = quota;
        Files.createDirectories(pasta);
        for (String id : inventario()) {
            usados += Files.size(pasta.resolve(id + ".bin"));
        }
    }

    synchronized long usados() {
        return usados;
    }

    long quota() {
        return quota;
    }

    synchronized List<String> inventario() throws IOException {
        List<String> ids = new ArrayList<>();
        try (Stream<Path> ficheiros = Files.list(pasta)) {
            for (Path f : (Iterable<Path>) ficheiros::iterator) {
                String nome = f.getFileName().toString();
                if (nome.endsWith(".bin") && nome.substring(0, nome.length() - 4).matches("[0-9a-f]{64}")) {
                    ids.add(nome.substring(0, nome.length() - 4));
                }
            }
        }
        ids.sort(null);
        return ids;
    }

    synchronized Resposta store(String chunkId, byte[] hdr, byte[] bin) throws IOException {
        // O chunkId vira nome de ficheiro: só 64 algarismos hexadecimais, nada de "../".
        if (!chunkId.matches("[0-9a-f]{64}")) {
            return new Resposta(Tipo.INVALIDO, null, "chunkId inválido");
        }
        Path destinoBin = pasta.resolve(chunkId + ".bin");
        Path destinoHdr = pasta.resolve(chunkId + ".hdr");
        if (Files.exists(destinoBin) && Files.exists(destinoHdr)) {
            String existente = sha256Hex(Files.readAllBytes(destinoBin));
            if (existente.equals(chunkId)) {
                return new Resposta(Tipo.JA_EXISTIA, existente, "já existia, não reescrito");
            }
        }
        // Um .bin corrompido com o mesmo nome é substituído; o seu tamanho deixa de contar.
        long antigo = Files.exists(destinoBin) ? Files.size(destinoBin) : 0;
        if (usados - antigo + bin.length > quota) {
            return new Resposta(Tipo.QUOTA, null, "precisa de " + bin.length + " bytes, livres "
                    + (quota - usados + antigo));
        }
        String sha = sha256Hex(bin);
        if (!sha.equals(chunkId)) {
            return new Resposta(Tipo.HASH, sha, "SHA-256 do .bin diferente do chunkId");
        }
        // O .hdr primeiro: um .bin com o nome final significa que o chunk está completo.
        escreverAtomico(destinoHdr, hdr);
        escreverAtomico(destinoBin, bin);
        usados += bin.length - antigo;
        return new Resposta(Tipo.ACK, sha, bin.length + " bytes");
    }

    private void escreverAtomico(Path destino, byte[] dados) throws IOException {
        Path temporario = Files.createTempFile(pasta, ".store-", ".tmp");
        try {
            try (FileChannel canal = FileChannel.open(temporario, StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(dados);
                while (buffer.hasRemaining()) {
                    canal.write(buffer);
                }
                canal.force(true);
            }
            Files.move(temporario, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporario);
        }
    }

    static String sha256Hex(byte[] dados) {
        try {
            byte[] h = MessageDigest.getInstance("SHA-256").digest(dados);
            StringBuilder hex = new StringBuilder(64);
            for (byte b : h) {
                hex.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException erro) {
            throw new IllegalStateException(erro);
        }
    }
}
