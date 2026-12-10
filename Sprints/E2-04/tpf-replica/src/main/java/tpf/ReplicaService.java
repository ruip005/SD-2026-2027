package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Réplica voluntária: {@code ReplicaService <id> <url> <quotaBytes> [token]}.
 *
 * <p>Threads: {@code ligacao-<id>} (ciclo de ligação e backoff), as callbacks do HttpClient
 * (só juntam fragmentos e passam a mensagem), {@code trabalho-<id>} (DESAFIO e STORE, por ordem),
 * {@code envio-<id>} (envios, um de cada vez como exige {@link WebSocket}) e {@code hb-<id>}.
 */
public final class ReplicaService {

    private final String id;
    private final URI url;
    private final String token;
    private final KeyPair chaves;
    private final Armazem armazem;
    private final Path marcaRegisto;
    private final Path ficheiroEventos;
    // As falhas das experiências ({@code -Dtpf.falha=...}) lêem-se com Wire.falha(...): hash-errado,
    // id-alheio:<id> (E2-03) e ack-antes-de-gravar (Falha 3 da E2-04).

    private final HttpClient cliente = HttpClient.newHttpClient();
    private final ExecutorService trabalho = Executors.newSingleThreadExecutor(t -> daemon(t, "trabalho"));
    private final ExecutorService envio = Executors.newSingleThreadExecutor(t -> daemon(t, "envio"));
    private final ScheduledExecutorService batimento = Executors.newSingleThreadScheduledExecutor(t -> daemon(t, "hb"));

    /** Ligação atual e se já enviámos a PROVA nela. Mudam juntas, sob o lock deste objeto. */
    private WebSocket atual;
    private boolean autenticada;
    private long provaEnviadaEm;

    private ReplicaService(String id, URI url, String token, KeyPair chaves, Armazem armazem, Path pasta) {
        this.id = id;
        this.url = url;
        this.token = token;
        this.chaves = chaves;
        this.armazem = armazem;
        this.marcaRegisto = pasta.resolve("registada");
        this.ficheiroEventos = Path.of("eventos-" + id + ".txt");
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            System.exit(2);
        }
        String id = args[0];
        if (!id.matches(Wire.ID_VALIDO)) {
            throw new IllegalArgumentException("id inválido: só letras, números, '-' e '_' (máx. 64)");
        }
        long quota = Long.parseLong(args[2]);
        if (quota <= 0) {
            throw new IllegalArgumentException("quotaBytes tem de ser positiva");
        }
        Path pasta = Path.of("dados-" + id);
        Files.createDirectories(pasta);
        KeyPair chaves = Chaves.carregarOuCriar(pasta);
        Armazem armazem = new Armazem(pasta, quota);
        String token = args.length == 4 ? args[3] : null;
        if (token == null && Files.notExists(pasta.resolve("registada"))) {
            System.err.println("Aviso: sem token. Só funciona se esta réplica já estiver registada no líder.");
        }
        new ReplicaService(id, URI.create(args[1]), token, chaves, armazem, pasta).correr();
    }

    private Thread daemon(Runnable tarefa, String nome) {
        Thread t = new Thread(tarefa, nome + "-" + id);
        t.setDaemon(true);
        return t;
    }

    // ------------------------------------------------------------------ ligação e backoff

    private void correr() throws InterruptedException {
        batimento.scheduleAtFixedRate(this::enviarHeartbeat, Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS,
                TimeUnit.MILLISECONDS);
        long espera = Wire.BACKOFF_MIN_MS;
        while (true) {
            CompletableFuture<String> fechou = new CompletableFuture<>();
            try {
                WebSocket ws = cliente.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5))
                        .buildAsync(url, new Ouvinte(fechou)).join();
                synchronized (this) {
                    atual = ws;
                    autenticada = false;
                }
                evento("LIGADO", url.toString());
                enviar(ws, ola());
                String motivo = fechou.join();
                boolean sucesso;
                synchronized (this) {
                    // Bem-sucedida: autenticou e o hub manteve-a aberta pelo menos um período de HB.
                    sucesso = autenticada && System.currentTimeMillis() - provaEnviadaEm >= Wire.PERIODO_HB_MS;
                    atual = null;
                    autenticada = false;
                }
                evento("DESLIGADO", motivo);
                if (sucesso) {
                    espera = Wire.BACKOFF_MIN_MS;
                }
            } catch (RuntimeException erro) {
                evento("ERRO", "ligação falhou: " + causa(erro));
            }
            evento("RELIGAR", Long.toString(espera));
            Thread.sleep(espera);
            espera = Math.min(espera * 2, Wire.BACKOFF_MAX_MS);
        }
    }

    private String ola() {
        if (token != null && Files.notExists(marcaRegisto)) {
            return "OLA;" + id + ";" + Chaves.publicaB64(chaves) + ";" + token;
        }
        return "OLA;" + id;
    }

    private void marcarRegistada() {
        if (Files.notExists(marcaRegisto)) {
            try {
                Files.writeString(marcaRegisto, Instant.now() + "\n");
            } catch (IOException erro) {
                evento("ERRO", "não foi possível gravar " + marcaRegisto + ": " + erro.getMessage());
            }
        }
    }

    /** Junta os fragmentos de cada mensagem e passa-a à thread de trabalho. */
    private final class Ouvinte implements WebSocket.Listener {
        private final CompletableFuture<String> fechou;
        private final StringBuilder parcial = new StringBuilder();

        Ouvinte(CompletableFuture<String> fechou) {
            this.fechou = fechou;
        }

        @Override
        public CompletionStage<?> onText(WebSocket ws, CharSequence dados, boolean ultimo) {
            parcial.append(dados);
            if (ultimo) {
                String mensagem = parcial.toString();
                parcial.setLength(0);
                trabalho.execute(() -> tratar(ws, mensagem));
            }
            ws.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket ws, int codigo, String motivo) {
            fechou.complete(codigo + " " + motivo);
            return null;
        }

        @Override
        public void onError(WebSocket ws, Throwable erro) {
            fechou.complete("erro: " + causa(erro));
        }
    }

    // ------------------------------------------------------------------ mensagens do hub

    private void tratar(WebSocket ws, String mensagem) {
        String[] c = mensagem.split(";", -1);
        try {
            switch (c[0]) {
                case "DESAFIO" -> responderDesafio(ws, c);
                case "STORE" -> guardar(ws, c);
                case "FETCH" -> buscar(ws, mensagem);
                case "DELETE" -> apagar(mensagem);
                case "MANIFESTO" -> guardarManifesto(mensagem);
                case "MANIFESTO?" -> responderManifesto(ws, mensagem);
                case "INVENTARIO?" -> responderInventario(ws, mensagem);
                case "POSSE?" -> responderPosse(ws, mensagem);
                default -> evento("ERRO", "mensagem desconhecida " + c[0]);
            }
        } catch (IOException | GeneralSecurityException | IllegalArgumentException erro) {
            evento("ERRO", c[0] + ": " + erro.getMessage());
        }
    }

    private void responderDesafio(WebSocket ws, String[] c) throws GeneralSecurityException, IOException {
        if (c.length != 2) {
            throw new IllegalArgumentException("DESAFIO mal formado");
        }
        enviar(ws, "PROVA;" + id + ";" + Chaves.assinar(chaves.getPrivate(), id, c[1]));
        enviar(ws, "SUB;" + Wire.topicoReplica(id));
        enviar(ws, "SUB;" + Wire.TOPICO_CTL);
        enviarAoLider(ws, new Wire.Inventario(id, Wire.Inventario.SEM_PEDIDO, armazem.inventario()).encode());
        synchronized (this) {
            if (atual == ws) {
                autenticada = true;
                provaEnviadaEm = System.currentTimeMillis();
            }
        }
        enviarHeartbeat();
    }

    private void guardar(WebSocket ws, String[] c) throws IOException {
        if (c.length != 4) {
            throw new IllegalArgumentException("STORE mal formado");
        }
        String chunkId = c[1];
        Base64.Decoder b64 = Base64.getDecoder();
        byte[] hdr = b64.decode(c[2]);
        byte[] bin = b64.decode(c[3]);
        if (Wire.falha("ack-antes-de-gravar") && Armazem.sha256Hex(bin).equals(chunkId)) {
            // Falha 3: o ACK sai antes de o chunk estar em disco. Quem terminar esta réplica nesta janela
            // (kill -9) deixa o catálogo do líder a apontar para uma cópia que não existe.
            evento("FALHA", "ack-antes-de-gravar " + chunkId);
            enviarAoLider(ws, ack(chunkId, chunkId));
            try {
                Thread.sleep(Wire.ATRASO_GRAVACAO_MS);
            } catch (InterruptedException erro) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        Armazem.Resposta r = armazem.store(chunkId, hdr, bin);
        switch (r.tipo()) {
            case ACK, JA_EXISTIA -> {
                evento("STORE", chunkId + " " + r.detalhe());
                // Só aqui, com os dois ficheiros já no nome final, é que o ACK sai (exceto na Falha 3).
                if (!Wire.falha("ack-antes-de-gravar")) {
                    enviarAoLider(ws, ack(chunkId, r.sha256()));
                }
            }
            case QUOTA -> evento("QUOTA", chunkId + " " + r.detalhe());
            case HASH, INVALIDO -> evento("ERRO", "STORE " + chunkId + " recusado: " + r.detalhe());
        }
    }

    private String ack(String chunkId, String sha256) {
        String idAck = id;
        String hash = sha256;
        String alheio = Wire.falhaComArgumento("id-alheio");
        if (Wire.falha("hash-errado")) {
            hash = Armazem.sha256Hex(("errado|" + chunkId).getBytes(StandardCharsets.UTF_8));
        } else if (alheio != null) {
            idAck = alheio;
        }
        return "ACK;" + idAck + ";" + chunkId + ";" + hash;
    }

    private void enviarHeartbeat() {
        WebSocket ws;
        boolean confirmada;
        synchronized (this) {
            ws = autenticada ? atual : null;
            confirmada = autenticada && System.currentTimeMillis() - provaEnviadaEm >= Wire.PERIODO_HB_MS;
        }
        if (confirmada) {
            // O hub desliga logo quem falha a PROVA: ainda ligada um período depois, ficou registada.
            marcarRegistada();
        }
        if (ws != null) {
            enviarAoLider(ws, "HB;" + id + ";" + armazem.usados() + ";" + armazem.quota() + ";"
                    + armazem.versaoManifesto());
        }
    }

    // ------------------------------------------------------------------ E2-04: reparação e recuperação

    /** {@code FETCH}: devolve o chunk sem o verificar. Se não existir, não responde. */
    private void buscar(WebSocket ws, String mensagem) throws IOException {
        Wire.Fetch pedido = Wire.Fetch.decode(mensagem);
        Armazem.Lido lido = armazem.ler(pedido.chunkId());
        if (lido == null) {
            evento("FETCH", pedido.chunkId() + " inexistente, sem resposta");
            return;
        }
        String[] h = new String(lido.hdr(), StandardCharsets.US_ASCII).strip().split(";", -1);
        if (h.length != 3) {
            evento("ERRO", "FETCH " + pedido.chunkId() + ": .hdr ilegível");
            return;
        }
        Base64.Decoder b64 = Base64.getDecoder();
        Wire.Data data = new Wire.Data(id, pedido.pedido(), pedido.chunkId(), Integer.parseInt(h[0]),
                b64.decode(h[1]), b64.decode(h[2]), lido.bin());
        enviarAoLider(ws, data.encode());
        evento("FETCH", pedido.chunkId() + " " + lido.bin().length + " bytes");
    }

    /** {@code DELETE}: apaga o chunk (cópia em excesso, desconhecida ou corrompida). */
    private void apagar(String mensagem) throws IOException {
        String chunkId = Wire.Delete.decode(mensagem).chunkId();
        if (armazem.apagar(chunkId)) {
            evento("REMOVIDO", chunkId);
        } else {
            evento("REMOVIDO", chunkId + " (já não existia)");
        }
    }

    /** {@code MANIFESTO} do líder: só fica se a versão for superior à guardada. */
    private void guardarManifesto(String mensagem) throws IOException {
        Wire.Manifesto manifesto = Wire.Manifesto.decode(mensagem);
        if (armazem.guardarManifesto(manifesto)) {
            evento("MANIFESTO", "v" + manifesto.versao() + " guardado");
        } else {
            evento("MANIFESTO", "v" + manifesto.versao() + " ignorado (guardada v" + armazem.versaoManifesto() + ")");
        }
    }

    /** {@code MANIFESTO?}: responde com o manifesto guardado, se houver. */
    private void responderManifesto(WebSocket ws, String mensagem) throws IOException {
        Wire.ManifestoPedido.decode(mensagem);
        Wire.Manifesto guardado = armazem.manifesto();
        if (guardado == null) {
            evento("MANIFESTO?", "sem manifesto guardado");
            return;
        }
        enviarAoLider(ws, guardado.encode());
        evento("MANIFESTO?", "enviado v" + guardado.versao());
    }

    /** {@code INVENTARIO?}: a lista de chunkId que a réplica tem. */
    private void responderInventario(WebSocket ws, String mensagem) throws IOException {
        Wire.InventarioPedido pedido = Wire.InventarioPedido.decode(mensagem);
        enviarAoLider(ws, new Wire.Inventario(id, pedido.pedido(), armazem.inventario()).encode());
    }

    /** {@code POSSE?}: SHA-256(nonce || bytes) do intervalo pedido. Sem os bytes, não responde. */
    private void responderPosse(WebSocket ws, String mensagem) throws IOException, GeneralSecurityException {
        Wire.PossePedido pedido = Wire.PossePedido.decode(mensagem);
        byte[] bytes = armazem.lerIntervalo(pedido.chunkId(), pedido.inicio(), pedido.comprimento());
        if (bytes == null) {
            evento("POSSE", pedido.chunkId() + " sem os bytes pedidos, sem resposta");
            return;
        }
        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        sha.update(pedido.nonce());
        sha.update(bytes);
        enviarAoLider(ws, new Wire.Posse(id, pedido.pedido(), HexFormat.of().formatHex(sha.digest())).encode());
    }

    private void enviarAoLider(WebSocket ws, String mensagem) {
        enviar(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + mensagem);
    }

    /**
     * Envia pela ligação {@code ws}, se ainda for a atual. Uma mensagem de uma ligação antiga
     * nunca segue pela nova (o hub desligaria uma PUB antes da PROVA).
     */
    private void enviar(WebSocket ws, String mensagem) {
        envio.execute(() -> {
            synchronized (this) {
                if (ws != atual) {
                    return;
                }
            }
            try {
                ws.sendText(mensagem, true).join();
            } catch (RuntimeException erro) {
                evento("ERRO", "envio falhou: " + causa(erro));
            }
        });
    }

    // ------------------------------------------------------------------ eventos

    private synchronized void evento(String nome, String detalhe) {
        String linha = Instant.now() + ";" + nome + ";" + detalhe;
        System.out.println(linha);
        try (FileChannel canal = FileChannel.open(ficheiroEventos, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            canal.write(StandardCharsets.UTF_8.encode(linha + "\n"));
        } catch (IOException erro) {
            System.err.println("Falha a gravar evento: " + erro.getMessage());
        }
    }

    private static String causa(Throwable erro) {
        Throwable c = erro;
        while (c.getCause() != null) {
            c = c.getCause();
        }
        return c.getClass().getSimpleName() + (c.getMessage() == null ? "" : " " + c.getMessage());
    }
}
