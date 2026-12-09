package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.framing.CloseFrame;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * Hub pub/sub sobre WebSocket, no mesmo processo do líder. Autentica as réplicas por desafio-resposta
 * Ed25519 e encaminha mensagens por tópico.
 *
 * <p>Locks: cada ligação tem o seu ({@code synchronized (ligacao)}), para o estado
 * NOVA → DESAFIADA → AUTENTICADA; o próprio hub ({@code synchronized (this)}) protege
 * {@code registadas} e a escrita de {@code replicas.txt}. A ordem é sempre ligação → hub, e nunca
 * se fecha uma ligação com o lock do hub.
 */
final class PubSubHub extends WebSocketServer {

    /** Recebe as mensagens publicadas em {@code tpf-lider}, com o id autenticado da ligação. */
    interface Recetor {
        void mensagem(String idAutenticado, String mensagem);
    }

    enum EstadoLigacao { NOVA, DESAFIADA, AUTENTICADA }

    private static final class Ligacao {
        final String endereco;
        EstadoLigacao estado = EstadoLigacao.NOVA;
        String id;
        String nonceB64;
        PublicKey chave;
        String chaveB64;
        String token;
        boolean fechada;
        final Set<String> topicos = new HashSet<>();

        Ligacao(String endereco) {
            this.endereco = endereco;
        }

        String quem() {
            return id != null ? id : endereco;
        }
    }

    /** Recusa de uma mensagem: desliga o cliente e regista ERRO. */
    private static final class Recusa extends Exception {
        Recusa(String motivo) {
            super(motivo);
        }
    }

    /** tópico → ligações que o subscreveram. */
    final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();
    /** token → instante (ms) em que expira. Um token sai daqui quando é consumido. */
    final Map<String, Long> tokens = new ConcurrentHashMap<>();
    /** id → chave pública X.509 em Base64, espelho de {@code replicas.txt}. Protegido por {@code this}. */
    private final Map<String, String> registadas = new TreeMap<>();
    /** id → ligação autenticada atual. */
    private final Map<String, WebSocket> ligadas = new ConcurrentHashMap<>();

    private final Path ficheiroReplicas;
    private final Eventos eventos;
    private final Recetor recetor;
    private final LongSupplier relogio;
    private final SecureRandom aleatorio = new SecureRandom();
    private final CompletableFuture<Void> arranque = new CompletableFuture<>();

    PubSubHub(int porto, Path ficheiroReplicas, Eventos eventos, Recetor recetor, LongSupplier relogio)
            throws IOException {
        super(new InetSocketAddress(porto));
        this.ficheiroReplicas = ficheiroReplicas;
        this.eventos = eventos;
        this.recetor = recetor;
        this.relogio = relogio;
        setReuseAddr(true);
        carregarReplicas();
    }

    /** Arranca o servidor e espera até estar a escutar (ou falhar, por exemplo com o porto ocupado). */
    void iniciarEEsperar() throws IOException {
        start();
        try {
            arranque.get();
        } catch (InterruptedException erro) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrompido a arrancar o hub", erro);
        } catch (java.util.concurrent.ExecutionException erro) {
            throw new IOException("O hub não arrancou no porto " + getPort() + ": " + erro.getCause().getMessage(),
                    erro.getCause());
        }
    }

    // ------------------------------------------------------------------ tokens e réplicas registadas

    String gerarToken() {
        long agora = relogio.getAsLong();
        tokens.values().removeIf(expira -> expira <= agora);
        byte[] bytes = new byte[32];
        aleatorio.nextBytes(bytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        long expira = agora + Wire.TOKEN_VALIDADE_MS;
        tokens.put(token, expira);
        eventos.tentar("TOKEN", "gerado, válido até " + Instant.ofEpochMilli(expira));
        return token;
    }

    synchronized List<String> registadas() {
        return List.copyOf(registadas.keySet());
    }

    /** Ids das réplicas com uma ligação autenticada neste momento. */
    Set<String> ligadas() {
        return Set.copyOf(ligadas.keySet());
    }

    private synchronized String chaveRegistada(String id) {
        return registadas.get(id);
    }

    /** Revoga a chave da réplica e desliga-a se estiver ligada. */
    boolean removerReplica(String id) throws IOException {
        synchronized (this) {
            String chave = registadas.remove(id);
            if (chave == null) {
                return false;
            }
            try {
                gravarReplicas();
            } catch (IOException erro) {
                registadas.put(id, chave);
                throw erro;
            }
        }
        eventos.tentar("REMOVIDA", id);
        WebSocket ligacao = ligadas.remove(id);
        if (ligacao != null) {
            ligacao.close(CloseFrame.POLICY_VALIDATION, "réplica removida");
        }
        return true;
    }

    private void carregarReplicas() throws IOException {
        if (!Files.exists(ficheiroReplicas)) {
            return;
        }
        for (String linha : Files.readAllLines(ficheiroReplicas, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) {
                continue;
            }
            String[] c = linha.split(";", -1);
            if (c.length != 2 || !c[0].matches(Wire.ID_VALIDO)) {
                throw new IOException("replicas.txt: linha inválida");
            }
            registadas.put(c[0], c[1]);
        }
    }

    /** Chamado com o lock do hub. */
    private void gravarReplicas() throws IOException {
        StringBuilder texto = new StringBuilder();
        for (var e : registadas.entrySet()) {
            texto.append(e.getKey()).append(';').append(e.getValue()).append('\n');
        }
        Ficheiros.substituirAtomico(ficheiroReplicas, texto.toString().getBytes(StandardCharsets.UTF_8));
    }

    // ------------------------------------------------------------------ publicação

    /** Envia {@code mensagem} só às ligações que subscreveram {@code topico}. Devolve quantas a receberam. */
    int publish(String topico, String mensagem) {
        Set<WebSocket> destinos = subscricoes.get(topico);
        if (destinos == null) {
            return 0;
        }
        int enviadas = 0;
        for (WebSocket ligacao : destinos) {
            if (ligacao.isOpen()) {
                ligacao.send(mensagem);
                enviadas++;
            }
        }
        return enviadas;
    }

    // ------------------------------------------------------------------ callbacks do WebSocket

    @Override
    public void onStart() {
        eventos.tentar("HUB", "a escutar no porto " + getPort());
        arranque.complete(null);
    }

    @Override
    public void onOpen(WebSocket ligacao, ClientHandshake handshake) {
        ligacao.setAttachment(new Ligacao(String.valueOf(ligacao.getRemoteSocketAddress())));
    }

    @Override
    public void onMessage(WebSocket ligacao, String mensagem) {
        Ligacao estado = ligacao.getAttachment();
        synchronized (estado) {
            if (estado.fechada) {
                return;
            }
            try {
                tratar(ligacao, estado, mensagem);
            } catch (Recusa recusa) {
                recusar(ligacao, estado, recusa.getMessage());
            }
        }
    }

    @Override
    public void onMessage(WebSocket ligacao, ByteBuffer mensagem) {
        Ligacao estado = ligacao.getAttachment();
        synchronized (estado) {
            if (!estado.fechada) {
                recusar(ligacao, estado, "mensagem binária");
            }
        }
    }

    @Override
    public void onClose(WebSocket ligacao, int codigo, String motivo, boolean remoto) {
        Ligacao estado = ligacao.getAttachment();
        if (estado == null) {
            return;
        }
        Set<String> topicos;
        boolean autenticada;
        synchronized (estado) {
            estado.fechada = true;
            topicos = Set.copyOf(estado.topicos);
            autenticada = estado.estado == EstadoLigacao.AUTENTICADA;
        }
        for (String topico : topicos) {
            Set<WebSocket> s = subscricoes.get(topico);
            if (s != null) {
                s.remove(ligacao);
            }
        }
        if (autenticada) {
            ligadas.remove(estado.id, ligacao);
            eventos.tentar("DESLIGADA", estado.id);
        }
    }

    @Override
    public void onError(WebSocket ligacao, Exception erro) {
        if (ligacao == null) {
            eventos.tentar("ERRO", "hub: " + erro.getMessage());
            arranque.completeExceptionally(erro);
        } else {
            Ligacao estado = ligacao.getAttachment();
            eventos.tentar("ERRO", (estado == null ? "?" : estado.quem()) + " " + erro.getMessage());
        }
    }

    // ------------------------------------------------------------------ protocolo

    private void tratar(WebSocket ligacao, Ligacao estado, String mensagem) throws Recusa {
        String tipo = mensagem.split(";", 2)[0];
        switch (estado.estado) {
            case NOVA -> {
                if (!tipo.equals("OLA")) {
                    throw new Recusa(tipo + " antes de OLA");
                }
                tratarOla(ligacao, estado, mensagem.split(";", -1));
            }
            case DESAFIADA -> {
                if (!tipo.equals("PROVA")) {
                    throw new Recusa(tipo + " antes da PROVA");
                }
                tratarProva(ligacao, estado, mensagem.split(";", -1));
            }
            case AUTENTICADA -> {
                switch (tipo) {
                    case "SUB" -> tratarSub(ligacao, estado, mensagem.split(";", -1));
                    case "PUB" -> tratarPub(estado, mensagem.split(";", 3));
                    default -> throw new Recusa(tipo + " numa ligação já autenticada");
                }
            }
        }
    }

    private void tratarOla(WebSocket ligacao, Ligacao estado, String[] c) throws Recusa {
        if (c.length != 2 && c.length != 4) {
            throw new Recusa("OLA mal formado");
        }
        String id = c[1];
        if (!id.matches(Wire.ID_VALIDO)) {
            throw new Recusa("OLA com id inválido");
        }
        estado.id = id;
        String registada = chaveRegistada(id);
        if (c.length == 4) {
            PublicKey chave = lerChave(c[2]);
            if (registada != null && !registada.equals(c[2])) {
                throw new Recusa("id já registado com outra chave");
            }
            if (registada == null) {
                if (!tokenValido(c[3])) {
                    throw new Recusa("token inválido, já usado ou expirado");
                }
                estado.token = c[3];
            }
            estado.chave = chave;
            estado.chaveB64 = c[2];
        } else {
            if (registada == null) {
                throw new Recusa("id não registado");
            }
            estado.chave = lerChave(registada);
            estado.chaveB64 = registada;
        }
        byte[] nonce = new byte[32];
        aleatorio.nextBytes(nonce);
        estado.nonceB64 = Base64.getEncoder().encodeToString(nonce);
        estado.estado = EstadoLigacao.DESAFIADA;
        ligacao.send("DESAFIO;" + estado.nonceB64);
    }

    private void tratarProva(WebSocket ligacao, Ligacao estado, String[] c) throws Recusa {
        // O nonce só serve para uma tentativa, seja qual for o resultado.
        String nonce = estado.nonceB64;
        estado.nonceB64 = null;
        if (c.length != 3 || !c[1].equals(estado.id)) {
            throw new Recusa("PROVA com id diferente do OLA");
        }
        if (nonce == null || !verificarProva(estado.chave, estado.id, nonce, c[2])) {
            throw new Recusa("PROVA inválida");
        }
        if (estado.token != null) {
            registarNova(estado);
        } else if (!estado.chaveB64.equals(chaveRegistada(estado.id))) {
            throw new Recusa("réplica removida durante a autenticação");
        }
        estado.estado = EstadoLigacao.AUTENTICADA;
        WebSocket anterior = ligadas.put(estado.id, ligacao);
        if (anterior != null && anterior != ligacao) {
            anterior.close(CloseFrame.NORMAL, "substituída por uma ligação nova");
        }
        eventos.tentar("AUTENTICADA", estado.id + " " + estado.endereco);
    }

    /** 1.º registo: só aqui, depois de uma PROVA válida, o token é consumido e a réplica gravada. */
    private void registarNova(Ligacao estado) throws Recusa {
        synchronized (this) {
            String existente = registadas.get(estado.id);
            if (existente != null) {
                if (!existente.equals(estado.chaveB64)) {
                    throw new Recusa("id já registado com outra chave");
                }
                return;
            }
            Long expira = tokens.remove(estado.token);
            if (expira == null || expira <= relogio.getAsLong()) {
                throw new Recusa("token já usado ou expirado");
            }
            registadas.put(estado.id, estado.chaveB64);
            try {
                gravarReplicas();
            } catch (IOException erro) {
                registadas.remove(estado.id);
                tokens.put(estado.token, expira);
                throw new Recusa("falha a gravar replicas.txt: " + erro.getMessage());
            }
        }
        eventos.tentar("REGISTADA", estado.id);
    }

    private boolean tokenValido(String token) {
        Long expira = tokens.get(token);
        return expira != null && expira > relogio.getAsLong();
    }

    private void tratarSub(WebSocket ligacao, Ligacao estado, String[] c) throws Recusa {
        if (c.length != 2) {
            throw new Recusa("SUB mal formado");
        }
        String topico = c[1];
        if (!topico.equals(Wire.topicoReplica(estado.id)) && !topico.equals(Wire.TOPICO_CTL)) {
            throw new Recusa("SUB em tópico não autorizado: " + topico);
        }
        subscricoes.computeIfAbsent(topico, t -> ConcurrentHashMap.newKeySet()).add(ligacao);
        estado.topicos.add(topico);
    }

    private void tratarPub(Ligacao estado, String[] c) throws Recusa {
        if (c.length != 3) {
            throw new Recusa("PUB mal formado");
        }
        if (!c[1].equals(Wire.TOPICO_LIDER)) {
            throw new Recusa("PUB em tópico não autorizado: " + c[1]);
        }
        recetor.mensagem(estado.id, c[2]);
    }

    private void recusar(WebSocket ligacao, Ligacao estado, String motivo) {
        estado.fechada = true;
        eventos.tentar("ERRO", estado.quem() + " " + motivo);
        ligacao.close(CloseFrame.POLICY_VALIDATION, motivo);
    }

    // ------------------------------------------------------------------ Ed25519

    /** Bytes que a réplica assina: {@code "tpf-registo|" + id + "|" + nonceB64} em UTF-8. */
    static byte[] mensagemProva(String id, String nonceB64) {
        return (Wire.PREFIXO_PROVA + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);
    }

    static boolean verificarProva(PublicKey chave, String id, String nonceB64, String assinaturaB64) {
        try {
            Signature verificador = Signature.getInstance("Ed25519");
            verificador.initVerify(chave);
            verificador.update(mensagemProva(id, nonceB64));
            return verificador.verify(Base64.getDecoder().decode(assinaturaB64));
        } catch (GeneralSecurityException | IllegalArgumentException erro) {
            return false;
        }
    }

    private static PublicKey lerChave(String chaveB64) throws Recusa {
        try {
            return KeyFactory.getInstance("Ed25519")
                    .generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(chaveB64)));
        } catch (GeneralSecurityException | IllegalArgumentException erro) {
            throw new Recusa("chave pública inválida");
        }
    }
}
