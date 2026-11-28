package tpf;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Testes do E2-03 sem Discord e sem réplicas reais. Corre-se como aplicação; termina com código 1 se
 * algum falhar. Encurta os prazos antes de a classe Wire ser carregada.
 */
public class TestesReplicacao {
    private static int total;
    private static int falhas;

    public static void main(String[] args) throws Exception {
        System.setProperty("tpf.ackTimeoutMs", "1000");
        System.setProperty("tpf.margemBytes", "0");
        colocacao();
        heartbeats();
        reservaAtomica();
        catalogo();
        hub();
        caminhoDeEscrita();
        System.out.println();
        System.out.println(total + " verificações, " + falhas + " falhas.");
        System.exit(falhas > 0 ? 1 : 0);
    }

    // ------------------------------------------------------------------ Placement

    static void colocacao() {
        List<Placement.Candidato> c = List.of(new Placement.Candidato("r8", 8_000_000),
                new Placement.Candidato("r2", 2_000_000), new Placement.Candidato("r4", 4_000_000),
                new Placement.Candidato("r6", 6_000_000));
        List<Placement.Candidato> invertidos = new ArrayList<>(c);
        Collections.reverse(invertidos);
        verificar("determinística", Placement.choose("abc", 10, 3, c, Set.of())
                .equals(Placement.choose("abc", 10, 3, invertidos, Set.of())));
        verificar("respeita exclude", !Placement.choose("abc", 10, 4, c, Set.of("r8")).contains("r8"));
        verificar("filtra quem não tem espaço", Placement.choose("abc", 3_000_000, 4, c, Set.of()).size() == 3);
        double u = Placement.u("x", "y");
        verificar("u em ]0,1[", u > 0 && u < 1);
        Map<String, Integer> primeiras = new HashMap<>();
        for (int i = 0; i < 10_000; i++) {
            primeiras.merge(Placement.choose("chunk-" + i, 1, 1, c, Set.of(), 1.0).get(0), 1, Integer::sum);
        }
        verificar("α=1: r8 ≈ 40% (" + primeiras.get("r8") / 100.0 + "%)", Math.abs(primeiras.get("r8") - 4000) < 300);
        verificar("α=1: r2 ≈ 10% (" + primeiras.get("r2") / 100.0 + "%)", Math.abs(primeiras.get("r2") - 1000) < 200);
    }

    // ------------------------------------------------------------------ HeartbeatMonitor

    static void heartbeats() {
        HeartbeatMonitor m = new HeartbeatMonitor(0, 6000, 10000);
        verificar("VIVA aos 5999 ms", m.estado(5999) == HeartbeatMonitor.Estado.VIVA);
        verificar("SUSPEITA aos 6000 ms", m.estado(6000) == HeartbeatMonitor.Estado.SUSPEITA);
        verificar("MORTA aos 10000 ms", m.estado(10000) == HeartbeatMonitor.Estado.MORTA);
        m.onHeartbeat(10000);
        verificar("volta a VIVA com HB", m.estado(10001) == HeartbeatMonitor.Estado.VIVA);
    }

    // ------------------------------------------------------------------ ReplicaRegistry

    static void reservaAtomica() throws Exception {
        Path pasta = Files.createTempDirectory("tpf-reg");
        ReplicaRegistry reg = new ReplicaRegistry(new Eventos(pasta.resolve("eventos.txt")));
        reg.onHeartbeat("a", 0, 1000, System.currentTimeMillis());
        // Espaço para 10 chunks de 100: 50 threads a tentar ao mesmo tempo só podem ficar com 10.
        int threads = 50;
        CountDownLatch partida = new CountDownLatch(1);
        List<Thread> lista = new ArrayList<>();
        List<String> ganhas = Collections.synchronizedList(new ArrayList<>());
        for (int i = 0; i < threads; i++) {
            String chunk = "c" + i;
            Thread t = new Thread(() -> {
                try {
                    partida.await();
                } catch (InterruptedException e) {
                    return;
                }
                ganhas.addAll(reg.reserveAndChoose(chunk, 100, 1, Set.of()));
            });
            lista.add(t);
            t.start();
        }
        partida.countDown();
        for (Thread t : lista) {
            t.join();
        }
        verificar("reservas concorrentes não passam a quota (" + ganhas.size() + ")", ganhas.size() == 10);
        verificar("livre = 0 depois das reservas", reg.vista("a").livre() == 0);
        reg.confirmarReserva("a", 100);
        verificar("ACK passa reserva a usados", reg.vista("a").usados() == 100 && reg.vista("a").reservados() == 900);
        reg.libertar("a", 100);
        verificar("timeout liberta a reserva", reg.vista("a").reservados() == 800);
        reg.atualizarEstados(System.currentTimeMillis() + 11_000);
        verificar("MORTA não é candidata", reg.reserveAndChoose("z", 1, 1, Set.of()).isEmpty());
    }

    // ------------------------------------------------------------------ Catalog

    static void catalogo() throws Exception {
        Path pasta = Files.createTempDirectory("tpf-cat");
        Path f = pasta.resolve("catalogo.txt");
        String id = "a".repeat(64);
        Catalog cat = Catalog.carregar(f, 3);
        cat.adicionar(EntradaCatalogo.nova(new ChunkSelado(id, 1, 10, 4112)));
        verificar("1 ACK com R=3: SELADO", cat.confirmar(id, "r1").estado() == EntradaCatalogo.Estado.SELADO);
        verificar("ACK repetido não duplica", cat.confirmar(id, "r1").replicas().size() == 1);
        verificar("2 ACK com R=3: DURAVEL", cat.confirmar(id, "r2").estado() == EntradaCatalogo.Estado.DURAVEL);
        Catalog lido = Catalog.carregar(f, 3);
        verificar("sobrevive a reinício", lido.entrada(id).equals(cat.entrada(id)));
        verificar("linha no formato pedido",
                Files.readString(f).equals(id + ";1;10;4112;r1,r2;DURAVEL\n"));
        try (var nomes = Files.list(pasta)) {
            verificar("sem temporários", nomes.count() == 1);
        }
        Catalog cinco = Catalog.carregar(pasta.resolve("c5.txt"), 5);
        String id5 = "b".repeat(64);
        cinco.adicionar(EntradaCatalogo.nova(new ChunkSelado(id5, 1, 1, 10)));
        cinco.confirmar(id5, "r1");
        verificar("2 ACK com R=5: SELADO", cinco.confirmar(id5, "r2").estado() == EntradaCatalogo.Estado.SELADO);
        verificar("3 ACK com R=5: DURAVEL", cinco.confirmar(id5, "r3").estado() == EntradaCatalogo.Estado.DURAVEL);
    }

    // ------------------------------------------------------------------ PubSubHub

    static void hub() throws Exception {
        Path pasta = Files.createTempDirectory("tpf-hub");
        AtomicLong relogio = new AtomicLong(1_000_000);
        LinkedBlockingQueue<String> recebidas = new LinkedBlockingQueue<>();
        int porto = 20000 + (int) (Math.random() * 20000);
        PubSubHub hub = new PubSubHub(porto, pasta.resolve("replicas.txt"), new Eventos(pasta.resolve("ev.txt")),
                (id, m) -> recebidas.add(id + "|" + m), relogio::get);
        hub.iniciarEEsperar();
        URI uri = URI.create("ws://127.0.0.1:" + porto);
        try {
            KeyPair a = par();
            KeyPair outra = par();
            String t1 = hub.gerarToken();

            Cliente c = Cliente.ligar(uri);
            c.enviar("OLA;ra;" + pub(a) + ";" + t1);
            String nonce = c.desafio();
            c.enviar("PROVA;ra;" + assinar(outra, "ra", nonce));
            verificar("PROVA com outra chave desliga", c.fechado());
            verificar("PROVA inválida não regista", hub.registadas().isEmpty());
            verificar("PROVA inválida não consome o token", hub.tokens.containsKey(t1));

            c = Cliente.ligar(uri);
            c.enviar("OLA;ra;" + pub(a) + ";" + t1);
            String nonceA = c.desafio();
            String provaA = assinar(a, "ra", nonceA);
            c.enviar("PROVA;ra;" + provaA);
            c.enviar("SUB;tpf-r-ra");
            c.enviar("PUB;tpf-lider;HB;ra;0;100");
            verificar("1.º registo com token válido",
                    "ra|HB;ra;0;100".equals(recebidas.poll(2, TimeUnit.SECONDS)));
            verificar("replicas.txt tem a réplica", Files.readString(pasta.resolve("replicas.txt"))
                    .equals("ra;" + pub(a) + "\n"));
            verificar("publish só chega a quem subscreveu", hub.publish("tpf-r-ra", "X") == 1
                    && "X".equals(c.proxima()) && hub.publish("tpf-r-rb", "Y") == 0);
            c.enviar("SUB;tpf-r-rb");
            verificar("SUB no tópico de outra desliga", c.fechado());

            Cliente d = Cliente.ligar(uri);
            d.enviar("OLA;rb;" + pub(outra) + ";" + t1);
            verificar("token reutilizado é recusado", d.fechado());

            String t2 = hub.gerarToken();
            relogio.addAndGet(Wire.TOKEN_VALIDADE_MS + 1);
            d = Cliente.ligar(uri);
            d.enviar("OLA;rb;" + pub(outra) + ";" + t2);
            verificar("token expirado é recusado", d.fechado() && !hub.registadas().contains("rb"));

            d = Cliente.ligar(uri);
            d.enviar("OLA;ra;" + pub(outra) + ";" + hub.gerarToken());
            verificar("id registado com outra chave é recusado", d.fechado());

            Cliente e = Cliente.ligar(uri);
            e.enviar("OLA;ra");
            String novoNonce = e.desafio();
            e.enviar("PROVA;ra;" + provaA);
            verificar("PROVA repetida de ligação anterior é recusada", e.fechado());

            e = Cliente.ligar(uri);
            e.enviar("OLA;ra");
            e.enviar("PROVA;rb;" + assinar(a, "rb", e.desafio()));
            verificar("PROVA com outro id é recusada", e.fechado());

            e = Cliente.ligar(uri);
            e.enviar("OLA;ra");
            e.enviar("PROVA;ra;" + assinar(a, "ra", e.desafio()));
            e.enviar("PUB;tpf-lider;INVENTARIO;ra;");
            verificar("religação só com OLA;<id>", "ra|INVENTARIO;ra;".equals(recebidas.poll(2, TimeUnit.SECONDS)));
            e.enviar("PUB;tpf-r-ra;x");
            verificar("PUB fora de tpf-lider desliga", e.fechado());

            Cliente f = Cliente.ligar(uri);
            f.enviar("SUB;tpf-ctl");
            verificar("SUB antes de OLA desliga", f.fechado());
            f = Cliente.ligar(uri);
            f.enviar("OLA;ra");
            f.desafio();
            f.enviar("PUB;tpf-lider;HB;ra;0;1");
            verificar("PUB antes da PROVA desliga", f.fechado() && recebidas.isEmpty());

            String ev = Files.readString(pasta.resolve("ev.txt"));
            verificar("recusas ficam como ERRO", ev.contains(";ERRO;ra SUB em tópico não autorizado: tpf-r-rb"));
            verificar("o token nunca vai para os eventos", !ev.contains(t1) && !ev.contains(t2));
            verificar("novoNonce é diferente", !novoNonce.equals(nonceA));

            verificar("remover revoga a chave", hub.removerReplica("ra") && hub.registadas().isEmpty());
        } finally {
            hub.stop(500);
        }
    }

    // ------------------------------------------------------------------ Replicacao

    static void caminhoDeEscrita() throws Exception {
        Path pasta = Files.createTempDirectory("tpf-rep");
        Path selados = Files.createDirectories(pasta.resolve("selados"));
        byte[] bin = "cifrado".getBytes(StandardCharsets.UTF_8);
        String id = hex(java.security.MessageDigest.getInstance("SHA-256").digest(bin));
        Files.write(selados.resolve(id + ".bin"), bin);
        Files.writeString(selados.resolve(id + ".hdr"), "1;s;n\n");
        Eventos ev = new Eventos(pasta.resolve("eventos.txt"));
        Catalog cat = Catalog.carregar(pasta.resolve("catalogo.txt"), 3);
        ReplicaRegistry reg = new ReplicaRegistry(ev);
        long agora = System.currentTimeMillis();
        for (String r : List.of("r1", "r2", "r3", "r4")) {
            reg.onHeartbeat(r, 0, 1_000_000, agora);
        }
        List<String> enviados = Collections.synchronizedList(new ArrayList<>());
        try (Replicacao rep = new Replicacao(cat, reg, ev, selados)) {
            rep.ligar((topico, m) -> {
                enviados.add(topico);
                return 1;
            });
            rep.aoSelar(new ChunkSelado(id, 1, 3, bin.length));
            rep.esperar();
            verificar("STORE para R réplicas distintas", Set.copyOf(enviados).size() == 3 && enviados.size() == 3);
            List<String> ronda1 = enviados.stream().map(t -> t.substring("tpf-r-".length())).toList();
            String fora = List.of("r1", "r2", "r3", "r4").stream().filter(r -> !ronda1.contains(r)).findFirst().get();
            String a = ronda1.get(0), b = ronda1.get(1), c = ronda1.get(2);

            rep.onAck(a, a, id, "0".repeat(64));
            rep.onAck(fora, fora, id, id);
            rep.onAck(b, c, id, id);
            rep.esperar();
            verificar("ACK com hash errado, sem STORE ou id alheio não conta", cat.copias(id).isEmpty());
            verificar("reserva mantém-se até ao ACK", reg.vista(a).reservados() == bin.length);

            rep.onAck(b, b, id, id);
            rep.esperar();
            verificar("1 ACK: SELADO", cat.entrada(id).estado() == EntradaCatalogo.Estado.SELADO);
            verificar("ACK confirma a reserva", reg.vista(b).usados() == bin.length && reg.vista(b).reservados() == 0);
            rep.onAck(c, c, id, id);
            rep.esperar();
            verificar("2 ACK: DURAVEL", cat.entrada(id).estado() == EntradaCatalogo.Estado.DURAVEL);

            Thread.sleep(Wire.ACK_TIMEOUT_MS + 200);
            rep.esperar();
            verificar("nova ronda vai para a 4.ª réplica", enviados.size() == 4
                    && enviados.get(3).equals("tpf-r-" + fora));
            verificar("timeout liberta a reserva de quem não respondeu", reg.vista(a).reservados() == 0);
            rep.onAck(fora, fora, id, id);
            rep.esperar();
            verificar("3.ª cópia confirmada", cat.copias(id).size() == 3);
            String eventos = Files.readString(pasta.resolve("eventos.txt"));
            verificar("eventos ACK-REJEITADO com motivo", eventos.contains("ACK-REJEITADO;" + id + " " + a + " hash-diferente")
                    && eventos.contains(id + " " + b + " id-" + c + "-diferente-da-ligacao")
                    && eventos.contains(id + " " + fora + " sem-store"));
            verificar("eventos DURAVEL e RONDA 2", eventos.contains("DURAVEL;" + id) && eventos.contains("RONDA;" + id + " 2"));
        }
    }

    // ------------------------------------------------------------------ auxiliares

    /** Cliente WebSocket mínimo para falar com o hub. */
    static final class Cliente implements WebSocket.Listener {
        final LinkedBlockingQueue<String> mensagens = new LinkedBlockingQueue<>();
        final CompletableFuture<Integer> fecho = new CompletableFuture<>();
        WebSocket ws;

        static Cliente ligar(URI uri) {
            Cliente c = new Cliente();
            c.ws = HttpClient.newHttpClient().newWebSocketBuilder().buildAsync(uri, c).join();
            return c;
        }

        void enviar(String m) {
            ws.sendText(m, true).join();
        }

        String proxima() throws InterruptedException {
            return mensagens.poll(2, TimeUnit.SECONDS);
        }

        String desafio() throws InterruptedException {
            String m = proxima();
            if (m == null || !m.startsWith("DESAFIO;")) {
                throw new IllegalStateException("esperava DESAFIO, veio " + m);
            }
            return m.substring("DESAFIO;".length());
        }

        boolean fechado() {
            try {
                fecho.get(2, TimeUnit.SECONDS);
                return true;
            } catch (Exception e) {
                return false;
            }
        }

        @Override
        public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
            mensagens.add(data.toString());
            ws.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket ws, int code, String reason) {
            fecho.complete(code);
            return null;
        }

        @Override
        public void onError(WebSocket ws, Throwable error) {
            fecho.complete(-1);
        }
    }

    static KeyPair par() throws Exception {
        return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    static String pub(KeyPair p) {
        return Base64.getEncoder().encodeToString(p.getPublic().getEncoded());
    }

    static String assinar(KeyPair p, String id, String nonce) throws Exception {
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(p.getPrivate());
        s.update(PubSubHub.mensagemProva(id, nonce));
        return Base64.getEncoder().encodeToString(s.sign());
    }

    static String hex(byte[] b) {
        StringBuilder t = new StringBuilder();
        for (byte x : b) {
            t.append(String.format("%02x", x));
        }
        return t.toString();
    }

    static void verificar(String nome, boolean ok) {
        total++;
        if (!ok) {
            falhas++;
        }
        System.out.println((ok ? "  OK   " : "  FALHA ") + nome);
    }
}
