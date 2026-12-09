package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Testes unitários da E2-04, sem rede nem réplicas reais: mensagens, catálogo e manifesto, desafios,
 * pedidos e deteção de falhas. Os testes com réplicas reais estão em {@link TestesRecuperacao}.
 */
public class TestesE204 {
    private static int total;
    private static int falhas;

    public static void main(String[] args) throws Exception {
        mensagens();
        catalogo();
        manifesto();
        desafios();
        pedidos();
        monitor();
        intervalos();
        falhasInjetadas();
        System.out.println();
        System.out.println(total + " verificações, " + falhas + " falhas.");
        System.exit(falhas > 0 ? 1 : 0);
    }

    static final String ID = "ab".repeat(32);

    static void mensagens() {
        byte[] b = "bytes".getBytes(StandardCharsets.UTF_8);
        Wire.Fetch f = Wire.Fetch.decode(new Wire.Fetch("p1", ID).encode());
        verificar("FETCH ida e volta", f.pedido().equals("p1") && f.chunkId().equals(ID));
        Wire.Data d = Wire.Data.decode(new Wire.Data("r1", "p1", ID, 1, b, b, b).encode());
        verificar("DATA ida e volta", d.replica().equals("r1") && d.versaoChave() == 1 && new String(d.dados()).equals("bytes"));
        verificar("DELETE ida e volta", Wire.Delete.decode(new Wire.Delete(ID).encode()).chunkId().equals(ID));
        Wire.Manifesto m = Wire.Manifesto.decode(new Wire.Manifesto(7, ID, 1, b, b, b).encode());
        verificar("MANIFESTO ida e volta", m.versao() == 7 && m.chunkId().equals(ID));
        verificar("MANIFESTO? ida e volta", Wire.ManifestoPedido.decode(new Wire.ManifestoPedido("p2").encode()).pedido().equals("p2"));
        verificar("INVENTARIO? ida e volta", Wire.InventarioPedido.decode(new Wire.InventarioPedido("p3").encode()).pedido().equals("p3"));
        Wire.Inventario i = Wire.Inventario.decode(new Wire.Inventario("r1", "-", List.of(ID, "cd".repeat(32))).encode());
        verificar("INVENTARIO ida e volta", i.chunkIds().size() == 2 && i.pedido().equals(Wire.Inventario.SEM_PEDIDO));
        verificar("INVENTARIO vazio", Wire.Inventario.decode(new Wire.Inventario("r1", "p", List.of()).encode()).chunkIds().isEmpty());
        Wire.PossePedido pp = Wire.PossePedido.decode(new Wire.PossePedido("p4", ID, 10, 1024, b).encode());
        verificar("POSSE? ida e volta", pp.inicio() == 10 && pp.comprimento() == 1024);
        verificar("POSSE ida e volta", Wire.Posse.decode(new Wire.Posse("r1", "p4", ID).encode()).sha256().equals(ID));

        verificar("FETCH com chunkId curto é recusado", recusa(() -> Wire.Fetch.decode("FETCH;p1;abc")));
        verificar("FETCH com campos a mais é recusado", recusa(() -> Wire.Fetch.decode("FETCH;p1;" + ID + ";x")));
        verificar("INVENTARIO com n errado é recusado", recusa(() -> Wire.Inventario.decode("INVENTARIO;r1;p;5;" + ID)));
        verificar("pedido com ';' é recusado", recusa(() -> new Wire.Fetch("a;b", ID)));
        verificar("POSSE? gigante é recusado", recusa(() -> new Wire.PossePedido("p", ID, 0, 1 << 25, b)));
        verificar("MANIFESTO versão 0 é recusado", recusa(() -> new Wire.Manifesto(0, ID, 1, b, b, b)));
        verificar("DATA com Base64 inválido é recusado", recusa(() -> Wire.Data.decode("DATA;r1;p;" + ID + ";1;***;x;y")));
    }

    static boolean recusa(Runnable r) {
        try {
            r.run();
            return false;
        } catch (IllegalArgumentException erro) {
            return true;
        }
    }

    static void catalogo() throws Exception {
        Path pasta = Files.createTempDirectory("tpf-e204");
        Path f = pasta.resolve("catalogo.txt");
        Catalog cat = Catalog.carregar(f, 3);
        String a = "a".repeat(64);
        String b = "b".repeat(64);
        cat.adicionar(EntradaCatalogo.nova(new ChunkSelado(a, 1, 10, 4112)));
        cat.adicionar(EntradaCatalogo.nova(new ChunkSelado(b, 11, 20, 4112)));
        long g0 = cat.geracao();
        cat.adicionarReplica(a, "r1");
        cat.adicionarReplica(a, "r2");
        cat.adicionarReplica(a, "r3");
        verificar("geração sobe a cada alteração", cat.geracao() == g0 + 3);
        verificar("DURAVEL com 2 cópias", cat.entrada(a).estado() == EntradaCatalogo.Estado.DURAVEL);
        EntradaCatalogo menos = cat.removerReplica(a, "r1");
        verificar("removerReplica retira a cópia", menos.replicas().equals(List.of("r2", "r3")));
        verificar("o estado não regride", menos.estado() == EntradaCatalogo.Estado.DURAVEL);
        verificar("remover cópia inexistente não altera", cat.removerReplica(a, "r9") == cat.entrada(a)
                || cat.removerReplica(a, "r9").equals(cat.entrada(a)));
        verificar("chunk inexistente dá null", cat.removerReplica("c".repeat(64), "r1") == null);
        verificar("chunksEntre(5,12) apanha os dois", cat.chunksEntre(5, 12).size() == 2);
        verificar("chunksEntre(11,11) só o segundo", cat.chunksEntre(11, 11).size() == 1
                && cat.chunksEntre(11, 11).get(0).chunkId().equals(b));
        verificar("chunksEntre fora do intervalo", cat.chunksEntre(21, 30).isEmpty());

        byte[] corpo = cat.paraManifesto();
        List<EntradaCatalogo> lidas = Catalog.deManifesto(corpo);
        verificar("manifesto ida e volta", lidas.equals(cat.entradas()));
        Catalog outro = Catalog.carregar(pasta.resolve("outro.txt"), 3);
        outro.substituir(lidas);
        verificar("substituir grava o ficheiro", Files.readString(pasta.resolve("outro.txt")).equals(Files.readString(f)));
        verificar("deManifesto recusa linhas inválidas", recusa(() -> Catalog.deManifesto("lixo\n".getBytes())));

        ReplicaRegistry reg = new ReplicaRegistry(new Eventos(pasta.resolve("ev.txt")));
        long agora = System.currentTimeMillis();
        reg.onHeartbeat("r2", 0, 100, 5, agora);
        reg.onHeartbeat("r3", 0, 100, 9, agora);
        reg.atualizarEstados(agora + Wire.SUSPEITA_MS + 1);
        verificar("copiasNaoMortas conta SUSPEITA", cat.copiasNaoMortas(a, reg).size() == 2);
        reg.atualizarEstados(agora + Wire.MORTA_MS + 1);
        verificar("copiasNaoMortas ignora MORTA", cat.copiasNaoMortas(a, reg).isEmpty());
        verificar("versão de manifesto mais alta vista nos HB", reg.versaoManifestoMaxima() == 9);

        cat.definirR(2);
        verificar("definirR muda R", cat.r() == 2 && Wire.acksDuravel(2) == 2);
        verificar("com R=1 um chunk pode ficar DURAVEL", Wire.acksDuravel(1) == 1);
    }

    static void manifesto() throws Exception {
        Path pasta = Files.createTempDirectory("tpf-man");
        ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        ChunkCrypto outra = new ChunkCrypto(new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18,
                19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32});
        Catalog cat = Catalog.carregar(pasta.resolve("c.txt"), 3);
        cat.adicionar(EntradaCatalogo.nova(new ChunkSelado("a".repeat(64), 1, 10, 4112)));
        Sealed s = Manifestos.selar(crypto, 4, cat.paraManifesto());
        Wire.Manifesto m = new Wire.Manifesto(4, s.chunkId(), s.keyVersion(), s.salt(), s.nonce(), s.cifrado());
        Manifestos.Aberto aberto = Manifestos.abrir(crypto, Wire.Manifesto.decode(m.encode()));
        verificar("manifesto abre com a mesma chave", aberto.versao() == 4 && aberto.entradas().equals(cat.entradas()));
        verificar("o cifrado não contém o texto do catálogo",
                !new String(s.cifrado(), StandardCharsets.ISO_8859_1).contains("aaaaaaaaaa"));
        verificar("chave errada não abre", abre(outra, m) == false);
        Wire.Manifesto etiqueta = new Wire.Manifesto(99, s.chunkId(), s.keyVersion(), s.salt(), s.nonce(), s.cifrado());
        verificar("versão da mensagem diferente da de dentro é recusada", abre(crypto, etiqueta) == false);
        byte[] adulterado = s.cifrado();
        adulterado[10] ^= 1;
        Wire.Manifesto mexido = new Wire.Manifesto(4, Placement.hex(adulterado), s.keyVersion(), s.salt(), s.nonce(), adulterado);
        verificar("byte alterado (mesmo com o hash refeito) falha a etiqueta GCM", abre(crypto, mexido) == false);
        Wire.Manifesto hashMau = new Wire.Manifesto(4, s.chunkId(), s.keyVersion(), s.salt(), s.nonce(), adulterado);
        verificar("byte alterado falha o hash", abre(crypto, hashMau) == false);

        Manifestos versoes = new Manifestos(pasta.resolve("v.txt"));
        verificar("versão inicial 0", versoes.versao() == 0);
        verificar("próxima é 1", versoes.proxima(0) == 1);
        verificar("próxima respeita o mínimo visto nos HB", versoes.proxima(10) == 11);
        versoes.garantirMinimo(30);
        verificar("versão persistida", new Manifestos(pasta.resolve("v.txt")).versao() == 30);
        versoes.garantirMinimo(5);
        verificar("garantirMinimo nunca desce", versoes.versao() == 30);
    }

    static boolean abre(ChunkCrypto crypto, Wire.Manifesto m) {
        try {
            Manifestos.abrir(crypto, m);
            return true;
        } catch (java.security.GeneralSecurityException | RuntimeException erro) {
            return false;
        }
    }

    static void desafios() throws Exception {
        Path pasta = Files.createTempDirectory("tpf-des");
        Desafios d = new Desafios(pasta.resolve("desafios.txt"));
        byte[] bin = new byte[5000];
        new java.util.Random(1).nextBytes(bin);
        String id = Placement.hex(bin);
        d.gerar(id, bin);
        verificar("gera DESAFIOS_POR_CHUNK desafios", d.total() == Wire.DESAFIOS_POR_CHUNK);
        Desafios lido = new Desafios(pasta.resolve("desafios.txt"));
        verificar("desafios persistidos", lido.total() == Wire.DESAFIOS_POR_CHUNK);
        Desafios.Desafio x = lido.usar(id);
        verificar("o esperado é SHA-256(nonce || bytes)", x.esperado().equals(
                Desafios.esperado(x.nonce(), bin, (int) x.inicio(), x.comprimento())));
        verificar("intervalo dentro do ficheiro", x.inicio() + x.comprimento() <= bin.length
                && x.comprimento() == Wire.DESAFIO_BYTES);
        verificar("um desafio usado não volta", new Desafios(pasta.resolve("desafios.txt")).total()
                == Wire.DESAFIOS_POR_CHUNK - 1);
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            lido.usar(id);
        }
        verificar("sem desafios livres devolve null", lido.usar(id) == null && !lido.temLivre(id));
        byte[] pequeno = "pequeno".getBytes(StandardCharsets.UTF_8);
        d.gerar(Placement.hex(pequeno), pequeno);
        Desafios.Desafio p = d.usar(Placement.hex(pequeno));
        verificar("chunk menor que DESAFIO_BYTES", p.comprimento() == pequeno.length && p.inicio() == 0);
    }

    static void pedidos() throws Exception {
        Pedidos p = new Pedidos();
        String id = p.novoId();
        verificar("id de pedido válido", id.matches("[A-Za-z0-9_-]{1,64}") && !id.equals(p.novoId()));
        CompletableFuture<String> f = p.esperar(id, "r1");
        verificar("resposta de outra réplica é recusada", !p.completar(id, "r2", "x") && !f.isDone());
        verificar("resposta da réplica certa", p.completar(id, "r1", "ok") && f.get().equals("ok"));
        verificar("resposta atrasada é descartada", !p.completar(id, "r1", "outra"));
        String c = p.novoId();
        Pedidos.Coleta<String> coleta = p.coletar(c);
        p.completar(c, "r1", "a");
        p.completar(c, "r2", "b");
        p.fechar(c);
        verificar("coleta junta as respostas", coleta.respostas().equals(List.of("a", "b")) && !p.completar(c, "r3", "c"));
    }

    static void monitor() {
        HeartbeatMonitor m = new HeartbeatMonitor(0, 6000, 10000);
        m.onHeartbeat(Wire.PERIODO_HB_MS);
        m.onHeartbeat(2 * Wire.PERIODO_HB_MS);
        verificar("HB a horas: tempo de resposta 0", m.tempoRespostaMs() == 0);
        HeartbeatMonitor lento = new HeartbeatMonitor(0, 6000, 10000);
        lento.onHeartbeat(Wire.PERIODO_HB_MS + 800);
        verificar("HB atrasado 800 ms", lento.tempoRespostaMs() == 800);
        lento.registarLatencia(0);
        verificar("média móvel desce com respostas rápidas", lento.tempoRespostaMs() == 400);
    }

    static void intervalos() {
        List<long[]> livres = Recovery.subtrair(1, 100, List.of(new long[]{1, 30}, new long[]{51, 70}));
        verificar("subtrair deixa 31-50 e 71-100", livres.size() == 2 && livres.get(0)[0] == 31
                && livres.get(0)[1] == 50 && livres.get(1)[0] == 71 && livres.get(1)[1] == 100);
        verificar("subtrair tudo coberto", Recovery.subtrair(5, 10, List.of(new long[]{1, 20})).isEmpty());
        verificar("subtrair nada coberto", Recovery.subtrair(5, 10, List.of()).size() == 1);
    }

    static void falhasInjetadas() throws Exception {
        ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        byte[] claro = "texto em claro do chunk".getBytes(StandardCharsets.UTF_8);
        try {
            System.setProperty("tpf.falha", "nonce-zero");
            Sealed a = crypto.seal(claro);
            Sealed b = crypto.seal("outro texto".getBytes(StandardCharsets.UTF_8));
            verificar("Falha 6: nonce a zero em todos os chunks", java.util.Arrays.equals(a.nonce(), new byte[12])
                    && java.util.Arrays.equals(b.nonce(), a.nonce()));
            verificar("Falha 6: ainda abre", new String(crypto.open(a), StandardCharsets.UTF_8).equals("texto em claro do chunk"));
            System.setProperty("tpf.falha", "chunkid-claro");
            Sealed c = crypto.seal(claro);
            verificar("Falha 2: chunkId é o SHA-256 do texto em claro", c.chunkId().equals(Placement.hex(claro))
                    && !c.chunkId().equals(Placement.hex(c.cifrado())));
            verificar("Falha 2: abre e confirma o id depois de decifrar", crypto.open(c).length == claro.length);
            System.setProperty("tpf.falha", "outra,so-vivas");
            verificar("várias falhas na mesma propriedade", Wire.falha("so-vivas") && !Wire.falha("nonce-zero"));
            System.setProperty("tpf.falha", "id-alheio:r9");
            verificar("falha com argumento", "r9".equals(Wire.falhaComArgumento("id-alheio")) && Wire.falhaComArgumento("x") == null);
        } finally {
            System.clearProperty("tpf.falha");
        }
        Sealed normal = crypto.seal(claro);
        verificar("sem falhas o chunkId é o hash do cifrado", normal.chunkId().equals(Placement.hex(normal.cifrado())));
    }

    static void verificar(String nome, boolean ok) {
        total++;
        if (!ok) {
            falhas++;
        }
        System.out.println((ok ? "  OK   " : "  FALHA ") + nome);
    }
}

