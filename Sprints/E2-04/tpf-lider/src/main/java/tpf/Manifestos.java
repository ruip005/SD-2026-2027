package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.List;

/**
 * O manifesto: o catálogo completo, cifrado com a mesma chave mestra dos chunks ({@link ChunkCrypto}:
 * HKDF, AES-256-GCM e o mesmo {@code aad}). O texto em claro é {@code versao;<n>} numa primeira linha e
 * depois o corpo de {@link Catalog#paraManifesto()}.
 *
 * <p>A versão vai também <em>dentro</em> do cifrado: uma réplica que mude o número da mensagem para
 * fazer passar um manifesto antigo por recente é apanhada, porque o número de fora tem de coincidir
 * com o de dentro. A versão é um inteiro crescente, persistido em {@code manifesto.versao}.
 */
final class Manifestos {
    /** Um manifesto autenticado e aberto. */
    record Aberto(long versao, List<EntradaCatalogo> entradas) {
    }

    private final Path ficheiro;
    private long versao;

    Manifestos(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro;
        if (Files.exists(ficheiro)) {
            versao = Long.parseLong(Files.readString(ficheiro, StandardCharsets.US_ASCII).strip());
        }
    }

    synchronized long versao() {
        return versao;
    }

    /**
     * Reserva a versão seguinte: {@code max(atual, minimo) + 1}, gravada antes de ser usada, para uma
     * falha a meio nunca repetir um número.
     */
    synchronized long proxima(long minimo) throws IOException {
        long nova = Math.max(versao, minimo) + 1;
        gravar(nova);
        return nova;
    }

    /** Depois de uma recuperação total: a versão passa a ser, pelo menos, a mais alta recuperada. */
    synchronized void garantirMinimo(long minimo) throws IOException {
        if (minimo > versao) {
            gravar(minimo);
        }
    }

    private void gravar(long nova) throws IOException {
        Ficheiros.substituirAtomico(ficheiro, (nova + "\n").getBytes(StandardCharsets.US_ASCII));
        versao = nova;
    }

    static Sealed selar(ChunkCrypto crypto, long versao, byte[] corpo) throws GeneralSecurityException {
        byte[] cabeca = ("versao;" + versao + "\n").getBytes(StandardCharsets.US_ASCII);
        byte[] claro = new byte[cabeca.length + corpo.length];
        System.arraycopy(cabeca, 0, claro, 0, cabeca.length);
        System.arraycopy(corpo, 0, claro, cabeca.length, corpo.length);
        return crypto.seal(claro);
    }

    /**
     * Verifica o hash, autentica (GCM) e abre. Lança {@link GeneralSecurityException} se o hash ou a
     * etiqueta GCM falharem, e {@link IllegalArgumentException} se o conteúdo ou a versão não baterem.
     */
    static Aberto abrir(ChunkCrypto crypto, Wire.Manifesto m) throws GeneralSecurityException {
        Sealed selado = new Sealed(m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), m.dados());
        byte[] claro = crypto.open(selado);
        int fim = -1;
        for (int i = 0; i < claro.length; i++) {
            if (claro[i] == '\n') {
                fim = i;
                break;
            }
        }
        if (fim < 0) {
            throw new IllegalArgumentException("manifesto sem cabeçalho");
        }
        String[] cabeca = new String(claro, 0, fim, StandardCharsets.US_ASCII).split(";", -1);
        if (cabeca.length != 2 || !cabeca[0].equals("versao")) {
            throw new IllegalArgumentException("cabeçalho de manifesto inválido");
        }
        long dentro = Long.parseLong(cabeca[1]);
        if (dentro != m.versao()) {
            throw new IllegalArgumentException("versão " + m.versao() + " na mensagem, " + dentro + " no manifesto");
        }
        byte[] corpo = java.util.Arrays.copyOfRange(claro, fim + 1, claro.length);
        return new Aberto(dentro, Catalog.deManifesto(corpo));
    }
}
