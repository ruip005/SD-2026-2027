package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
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
 * <p>Guarda também o manifesto de maior versão recebido ({@code manifesto.bin}, texto cifrado que a
 * réplica nunca abre) e a quota ({@code quota.txt}, para a ferramenta {@code ArquivoCheck}).
 *
 * <p>Os métodos são {@code synchronized}: as mensagens do líder correm na thread de trabalho e o
 * heartbeat lê {@code usados} e a versão do manifesto noutra.
 */
final class Armazem {

    enum Tipo { ACK, JA_EXISTIA, QUOTA, HASH, INVALIDO }

    record Resposta(Tipo tipo, String sha256, String detalhe) {
    }

    /** Os dois ficheiros de um chunk, tal como estão em disco. */
    record Lido(byte[] hdr, byte[] bin) {
    }

    private static final String HEX64 = "[0-9a-f]{64}";

    private final Path pasta;
    private final long quota;
    private long usados;
    private long versaoManifesto;

    Armazem(Path pasta, long quota) throws IOException {
        this.pasta = pasta;
        this.quota = quota;
        Files.createDirectories(pasta);
        Files.writeString(pasta.resolve("quota.txt"), quota + "\n", StandardCharsets.US_ASCII);
        for (String id : inventario()) {
            usados += Files.size(pasta.resolve(id + ".bin"));
        }
        versaoManifesto = lerVersaoManifesto();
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

    /**
     * {@code FETCH}: devolve os ficheiros tal como estão, sem verificar nem corrigir nada (quem
     * verifica é o líder). Null se o chunk não existir.
     */
    synchronized Lido ler(String chunkId) throws IOException {
        if (!chunkId.matches(HEX64)) {
            return null;
        }
        Path bin = pasta.resolve(chunkId + ".bin");
        Path hdr = pasta.resolve(chunkId + ".hdr");
        if (!Files.isRegularFile(bin) || !Files.isRegularFile(hdr)) {
            return null;
        }
        return new Lido(Files.readAllBytes(hdr), Files.readAllBytes(bin));
    }

    /** {@code DELETE}: apaga o {@code .bin} e o {@code .hdr} e atualiza o espaço usado. */
    synchronized boolean apagar(String chunkId) throws IOException {
        if (!chunkId.matches(HEX64)) {
            return false;
        }
        Path bin = pasta.resolve(chunkId + ".bin");
        long tamanho = Files.isRegularFile(bin) ? Files.size(bin) : 0;
        // O .bin primeiro: sem ele o chunk deixa logo de constar do inventário.
        boolean existia = Files.deleteIfExists(bin);
        Files.deleteIfExists(pasta.resolve(chunkId + ".hdr"));
        if (existia) {
            usados = Math.max(0, usados - tamanho);
        }
        return existia;
    }

    /**
     * {@code POSSE?}: {@code comprimento} bytes do {@code .bin} a partir de {@code inicio}. Null se o chunk
     * não existir ou o intervalo não couber no ficheiro.
     */
    synchronized byte[] lerIntervalo(String chunkId, long inicio, int comprimento) throws IOException {
        if (!chunkId.matches(HEX64) || inicio < 0 || comprimento <= 0) {
            return null;
        }
        Path bin = pasta.resolve(chunkId + ".bin");
        if (!Files.isRegularFile(bin)) {
            return null;
        }
        try (FileChannel canal = FileChannel.open(bin, StandardOpenOption.READ)) {
            if (inicio + comprimento > canal.size()) {
                return null;
            }
            ByteBuffer dados = ByteBuffer.allocate(comprimento);
            long posicao = inicio;
            while (dados.hasRemaining()) {
                int lidos = canal.read(dados, posicao);
                if (lidos < 0) {
                    return null;
                }
                posicao += lidos;
            }
            return dados.array();
        }
    }

    // ------------------------------------------------------------------ manifesto

    synchronized long versaoManifesto() {
        return versaoManifesto;
    }

    /**
     * Guarda o manifesto só se a versão for superior à guardada, com escrita atómica. A réplica não o
     * abre (não tem a chave), mas confirma que o SHA-256 dos dados é o {@code chunkId}.
     */
    synchronized boolean guardarManifesto(Wire.Manifesto manifesto) throws IOException {
        if (manifesto.versao() <= versaoManifesto) {
            return false;
        }
        if (!sha256Hex(manifesto.dados()).equals(manifesto.chunkId())) {
            throw new IllegalArgumentException("SHA-256 do manifesto diferente do chunkId");
        }
        escreverAtomico(pasta.resolve("manifesto.bin"), manifesto.encode().getBytes(StandardCharsets.UTF_8));
        versaoManifesto = manifesto.versao();
        return true;
    }

    /** {@code MANIFESTO?}: o manifesto guardado, ou null se não houver. */
    synchronized Wire.Manifesto manifesto() throws IOException {
        Path ficheiro = pasta.resolve("manifesto.bin");
        if (!Files.isRegularFile(ficheiro)) {
            return null;
        }
        return Wire.Manifesto.decode(Files.readString(ficheiro, StandardCharsets.UTF_8));
    }

    private long lerVersaoManifesto() {
        try {
            Wire.Manifesto guardado = manifesto();
            return guardado == null ? 0 : guardado.versao();
        } catch (IOException | RuntimeException erro) {
            // Um manifesto ilegível vale como ausente: o líder envia outro, de versão superior.
            System.err.println("manifesto.bin ilegível, ignorado: " + erro.getMessage());
            return 0;
        }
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
