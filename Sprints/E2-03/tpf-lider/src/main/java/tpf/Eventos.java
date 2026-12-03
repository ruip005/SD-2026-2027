package tpf;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;

/**
 * {@code eventos-lider.txt}: uma linha {@code instante;evento;detalhe} por evento.
 *
 * <p>Escrevem aqui o arquivo, o hub, o registo de réplicas e a replicação, a partir de threads
 * diferentes. O método é {@code synchronized} para que as linhas não se misturem.
 */
final class Eventos {
    private final Path ficheiro;

    Eventos(Path ficheiro) {
        this.ficheiro = ficheiro;
    }

    synchronized void registar(String evento, String detalhe) throws IOException {
        String linha = Instant.now() + ";" + evento + ";" + detalhe;
        System.out.println(linha);
        try (FileChannel canal = FileChannel.open(ficheiro, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            canal.position(canal.size());
            var dados = StandardCharsets.UTF_8.encode(linha + "\n");
            while (dados.hasRemaining()) {
                canal.write(dados);
            }
            canal.force(true);
        }
    }

    /** Versão para quem não pode propagar a exceção (callbacks do WebSocket, temporizadores). */
    void tentar(String evento, String detalhe) {
        try {
            registar(evento, detalhe);
        } catch (IOException erro) {
            System.err.println("Falha a gravar evento " + evento + ": " + erro.getMessage());
        }
    }
}
