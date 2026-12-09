package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

/**
 * Testes de ponta a ponta da E2-04: um {@link Lider} real e réplicas reais (processos {@code ReplicaService}),
 * com os prazos encurtados. Mostra a reparação depois de uma falha, o regresso e a remoção do excesso, a
 * deteção de cópias corrompidas ou apagadas (POSSE) e a recuperação total sem disco do líder.
 *
 * <p>Precisa das classes da réplica: {@code -Dtpf.replicaClasses=<pasta>} (por omissão
 * {@code ../tpf-replica/target/classes}). Corre com {@code java -cp <líder>;<testes> tpf.TestesRecuperacao}.
 */
public class TestesRecuperacao {
    private static int total;
    private static int falhas;

    private static final String CLASSES_REPLICA = System.getProperty("tpf.replicaClasses",
            "../tpf-replica/target/classes");

    public static void main(String[] args) throws Exception {
        // Têm de estar definidas antes de a classe Wire ser carregada.
        String[][] prazos = {{"tpf.selagemMs", "800"}, {"tpf.periodoHbMs", "300"}, {"tpf.suspeitaMs", "1200"},
                {"tpf.mortaMs", "2000"}, {"tpf.ackTimeoutMs", "1500"}, {"tpf.reconciliacao", "700"},
                {"tpf.manifesto", "3000"}, {"tpf.esperaManifesto", "2500"}, {"tpf.margemBytes", "0"},
                {"tpf.backoffMaxMs", "800"}, {"tpf.backoffMinMs", "300"}};
        for (String[] p : prazos) {
            System.setProperty(p[0], p[1]);
        }
        try {
            reparacaoRegressoEPosse();
            recuperacaoTotalComManifestoAntigo();
        } finally {
            for (Replica r : todas) {
                r.parar();
            }
        }
        System.out.println();
        System.out.println(total + " verificações, " + falhas + " falhas.");
        System.exit(falhas > 0 ? 1 : 0);
    }

    // ------------------------------------------------------------------ cenário 1

    static void reparacaoRegressoEPosse() throws Exception {
        titulo("reparação, regresso e POSSE");
        Path base = Files.createTempDirectory("tpf-e204-1");
        Path pastaLider = Files.createDirectories(base.resolve("lider"));
        Path pastaReplicas = Files.createDirectories(base.resolve("replicas"));
        int porto = 20000 + (int) (Math.random() * 20000);
        try (Lider lider = new Lider(pastaLider, porto)) {
            Map<String, Replica> replicas = arrancar(lider, porto, pastaReplicas, "r1", "r2", "r3", "r4");
            esperar("4 réplicas VIVA", 15000, () -> lider.estado().contains("`r4`: VIVA")
                    && lider.estado().contains("`r1`: VIVA") && lider.estado().contains("`r2`: VIVA")
                    && lider.estado().contains("`r3`: VIVA"));

            registar(lider, 4, 3);
            Catalog cat = catalogo(pastaLider);
            esperar("4 chunks com 3 cópias", 20000, () -> copiasCompletas(pastaLider, 4, 3));
            verificar("catálogo com 4 chunks DURAVEL", catalogo(pastaLider).entradas().stream()
                    .allMatch(e -> e.estado() == EntradaCatalogo.Estado.DURAVEL));

            // r1 falha (kill -9): os chunks que lá estavam ficam com 2 cópias vivas e são reparados.
            replicas.get("r1").matar();
            esperar("r1 MORTA", 10000, () -> eventos(pastaLider).contains("ESTADO;r1 SUSPEITA -> MORTA"));
            esperar("todos os chunks de volta a 3 cópias em réplicas vivas", 25000,
                    () -> copiasVivasCompletas(pastaLider, Set3.sem("r1"), 4));
            String ev = eventos(pastaLider);
            boolean tinhaR1 = catalogo(pastaLider).entradas().stream().anyMatch(e -> e.replicas().contains("r1"));
            verificar("houve reparações (REPARACAO) se r1 guardava chunks", !tinhaR1 || ev.contains(";REPARACAO;"));
            verificar("eventos SUBREPLICADO registados", !tinhaR1 || ev.contains(";SUBREPLICADO;"));

            // r1 regressa com as suas cópias: INVENTARIO, REGRESSO e remoção do que ficou a mais.
            replicas.get("r1").arrancar(null);
            esperar("regresso e excesso removido: exatamente 3 cópias em disco", 25000,
                    () -> copiasCompletas(pastaLider, 4, 3));
            ev = eventos(pastaLider);
            verificar("REGRESSO registado", ev.contains(";REGRESSO;r1"));
            verificar("EXCESSO e REMOVIDO registados (se r1 tinha chunks)", !tinhaR1
                    || (ev.contains(";EXCESSO;") && ev.contains(";REMOVIDO;")));
            verificar("manifesto publicado", ev.contains(";MANIFESTO;"));
            esperar("todas as réplicas com o manifesto mais recente", 15000, () -> {
                long v = lider.estado().contains("manifesto v") ? versao(lider.estado()) : -1;
                return v > 0 && replicas.values().stream().allMatch(r -> manifestoDe(pastaReplicas, r.id) == v);
            });

            // POSSE: uma cópia apagada e outra corrompida devem ser detetadas e repostas.
            EntradaCatalogo alvo = catalogo(pastaLider).entradas().get(0);
            String donoApagada = alvo.replicas().get(0);
            String donoCorrompida = alvo.replicas().get(1);
            Files.delete(pastaReplicas.resolve("dados-" + donoApagada).resolve(alvo.chunkId() + ".bin"));
            Path corrompido = pastaReplicas.resolve("dados-" + donoCorrompida).resolve(alvo.chunkId() + ".bin");
            Files.write(corrompido, new byte[(int) Files.size(corrompido)]);
            esperar("POSSE_FALHOU nas duas cópias", 60000, () -> {
                String e = eventos(pastaLider);
                return e.contains("POSSE_FALHOU;" + alvo.chunkId() + ";" + donoApagada)
                        && e.contains("POSSE_FALHOU;" + alvo.chunkId() + ";" + donoCorrompida);
            });
            esperar("o chunk volta a ter 3 cópias válidas (hash correto)", 40000, () -> {
                try {
                    return copiasValidas(pastaReplicas, alvo.chunkId()) >= 3;
                } catch (IOException erro) {
                    return false;
                }
            });
            verificar("a cópia corrompida foi apagada ou reposta (hash igual ao chunkId)", copiasInvalidas(pastaReplicas) == 0);
        }
        // ArquivoCheck sobre o estado final.
        verificar("ArquivoCheck: sem violações", correrArquivoCheck(pastaLider, pastaReplicas, "r1", "r2", "r3", "r4"));
    }

    // ------------------------------------------------------------------ cenário 2

    static void recuperacaoTotalComManifestoAntigo() throws Exception {
        titulo("recuperação total (Figura 4: manifesto antigo numa réplica)");
        Path base = Files.createTempDirectory("tpf-e204-2");
        Path pastaLider = Files.createDirectories(base.resolve("lider"));
        Path pastaReplicas = Files.createDirectories(base.resolve("replicas"));
        int porto = 20000 + (int) (Math.random() * 20000);
        List<Registo> originais;
        Map<String, Replica> replicas;
        try (Lider lider = new Lider(pastaLider, porto)) {
            replicas = arrancar(lider, porto, pastaReplicas, "a", "b", "c", "d");
            esperar("4 réplicas VIVA", 15000, () -> todasVivas(lider, "a", "b", "c", "d"));
            registar(lider, 3, 3);
            esperar("3 chunks com 3 cópias", 20000, () -> copiasCompletas(pastaLider, 3, 3, pastaReplicas, "a", "b", "c", "d"));
            esperar("manifesto estável em todas", 15000, () -> {
                long v = versao(lider.estado());
                return v > 0 && replicas.values().stream().allMatch(r -> manifestoDe(pastaReplicas, r.id) == v);
            });
            long versaoAntiga = manifestoDe(pastaReplicas, "a");

            // "a" falha e fica parada; entretanto o líder continua a selar e a publicar manifestos novos.
            replicas.get("a").matar();
            esperar("a MORTA", 10000, () -> eventos(pastaLider).contains("ESTADO;a SUSPEITA -> MORTA"));
            registar(lider, 2, 3);
            esperar("5 chunks com 3 cópias vivas", 30000, () -> copiasVivasCompletas(pastaLider, Set3.sem("a"), 5));
            esperar("manifesto novo nas vivas", 15000, () -> {
                long v = versao(lider.estado());
                return v > versaoAntiga && manifestoDe(pastaReplicas, "b") == v && manifestoDe(pastaReplicas, "c") == v
                        && manifestoDe(pastaReplicas, "d") == v;
            });
            verificar("a réplica parada ficou com o manifesto antigo", manifestoDe(pastaReplicas, "a") == versaoAntiga);
            originais = lerRegistos(pastaLider.resolve("registos.log"));
            Files.copy(pastaLider.resolve("eventos-lider.txt"), pastaLider.getParent().resolve("eventos-antes.txt"));
        }
        long ultimoSelado = ultimoLsnSelado(pastaLider);
        verificar("há registos selados antes da perda do disco", ultimoSelado >= 5 * 3);

        // O disco do líder perde-se: só ficam master.key e replicas.txt.
        Path pastaNova = Files.createDirectories(base.resolve("lider2"));
        Files.copy(pastaLider.resolve("master.key"), pastaNova.resolve("master.key"));
        Files.copy(pastaLider.resolve("replicas.txt"), pastaNova.resolve("replicas.txt"));
        Files.copy(base.resolve("eventos-antes.txt"), pastaNova.resolve("eventos-lider-antes.txt"));
        for (Replica r : replicas.values()) {
            if (r.id.equals("a")) {
                r.arrancar(null); // regressa com o manifesto antigo
            }
        }
        try (Lider lider = new Lider(pastaNova, porto)) {
            String ev = eventos(pastaNova);
            verificar("RECUPERADO registado", ev.contains(";RECUPERADO;1;" + ultimoSelado + ";" + ultimoSelado));
            verificar("manifesto antigo ignorado", ev.contains(";MANIFESTO-IGNORADO;") || ev.contains(";MANIFESTO-RECUPERADO;"));
            List<Registo> recuperados = lerRegistos(pastaNova.resolve("registos.log"));
            verificar("registos.log recuperado = os registos selados (LSN 1.." + ultimoSelado + ")",
                    recuperados.size() == ultimoSelado && recuperados.equals(originais.subList(0, (int) ultimoSelado)));
            verificar("catálogo recuperado com 5 chunks", catalogo(pastaNova).entradas().size() == 5);
            verificar("selados/ repostos", contar(pastaNova.resolve("selados"), ".bin") == 5);
            verificar("sem marca de recuperação em curso", Files.notExists(pastaNova.resolve("recuperacao.em-curso")));

            // /recuperar só das réplicas
            Recovery.Relatorio r = lider.recuperar(4, 20);
            verificar("/recuperar 4..20 devolve os registos selados desse intervalo, por ordem",
                    r.registos().size() == ultimoSelado - 3 && r.registos().get(0).lsn() == 4
                            && r.registos().get((int) ultimoSelado - 4).lsn() == ultimoSelado
                            && r.registos().equals(originais.subList(3, (int) ultimoSelado)));
            verificar("/recuperar indica as réplicas usadas", !r.replicas().isEmpty() && r.emFalta().isEmpty());
            Recovery.Relatorio alem = lider.recuperar(ultimoSelado - 2, ultimoSelado + 50);
            verificar("/recuperar além dos selados assinala LSN sem chunk",
                    !alem.semChunk().isEmpty() && alem.semChunk().get(0)[0] == ultimoSelado + 1);

            // o líder retoma: o próximo LSN é o seguinte ao último recuperado
            long lsn = lider.arquivo().registar("t", "arquivo", "depois da recuperação total");
            verificar("a numeração continua depois do último LSN recuperado", lsn == ultimoSelado + 1);
            esperar("a réplica antiga recebe o manifesto novo", 20000, () -> {
                long v = versao(lider.estado());
                return v > 0 && manifestoDe(pastaReplicas, "a") == v;
            });
            esperar("depois do regresso, cada chunk tem exatamente 3 cópias em disco", 30000,
                    () -> copiasCompletas(pastaNova, -1, 3, pastaReplicas, "a", "b", "c", "d"));
        }
        verificar("ArquivoCheck: sem violações e 0 duráveis perdidos",
                correrArquivoCheck(pastaNova, pastaReplicas, "a", "b", "c", "d"));
    }

    // ------------------------------------------------------------------ cenário: auxiliares do líder

    static void registar(Lider lider, int chunks, int registosPorChunk) throws Exception {
        for (int c = 0; c < chunks; c++) {
            for (int i = 0; i < registosPorChunk; i++) {
                lider.arquivo().registar("teste", "arquivo", "registo " + c + "." + i
                        + " com texto suficientemente longo para a verificação de zero-knowledge");
            }
            Thread.sleep(Wire.SELAGEM_MS + 400); // o chunk fecha por tempo
        }
    }

    static boolean todasVivas(Lider lider, String... ids) {
        String e = lider.estado();
        for (String id : ids) {
            if (!e.contains("`" + id + "`: VIVA")) {
                return false;
            }
        }
        return true;
    }

    static Catalog catalogo(Path pasta) {
        try {
            return Catalog.carregar(pasta.resolve("catalogo.txt"), Wire.R);
        } catch (IOException erro) {
            throw new IllegalStateException(erro);
        }
    }

    static long versao(String estado) {
        int i = estado.lastIndexOf("manifesto v");
        return i < 0 ? -1 : Long.parseLong(estado.substring(i + "manifesto v".length()).strip().split("\\s")[0]);
    }

    static String eventos(Path pasta) {
        try {
            return Files.readString(pasta.resolve("eventos-lider.txt"));
        } catch (IOException erro) {
            return "";
        }
    }

    /** Cada um dos {@code n} chunks tem exatamente {@code copias} ficheiros {@code .bin} nas réplicas de {@code replicas/}. */
    static boolean copiasCompletas(Path lider, int n, int copias) {
        return copiasCompletas(lider, n, copias, lider.getParent().resolve("replicas"),
                "r1", "r2", "r3", "r4");
    }

    static boolean copiasCompletas(Path lider, int n, int copias, Path replicas, String... ids) {
        try {
            List<EntradaCatalogo> entradas = catalogo(lider).entradas();
            if (n >= 0 ? entradas.size() != n : entradas.size() < 5) {
                return false;
            }
            for (EntradaCatalogo e : entradas) {
                int emDisco = 0;
                for (String id : ids) {
                    if (Files.exists(replicas.resolve("dados-" + id).resolve(e.chunkId() + ".bin"))) {
                        emDisco++;
                    }
                }
                if (emDisco != copias || e.replicas().size() != copias) {
                    return false;
                }
            }
            return true;
        } catch (RuntimeException erro) {
            return false;
        }
    }

    /** Cada um dos {@code n} chunks tem {@code R} cópias em disco nas réplicas {@code vivas}. */
    static boolean copiasVivasCompletas(Path lider, String[] vivas, int n) {
        Path replicas = lider.getParent().resolve("replicas");
        try {
            List<EntradaCatalogo> entradas = catalogo(lider).entradas();
            if (entradas.size() != n) {
                return false;
            }
            for (EntradaCatalogo e : entradas) {
                int emDisco = 0;
                for (String id : vivas) {
                    if (Files.exists(replicas.resolve("dados-" + id).resolve(e.chunkId() + ".bin"))
                            && e.replicas().contains(id)) {
                        emDisco++;
                    }
                }
                if (emDisco < Wire.R) {
                    return false;
                }
            }
            return true;
        } catch (RuntimeException erro) {
            return false;
        }
    }

    /** Auxiliar para escrever os ids das réplicas vivas. */
    static final class Set3 {
        static String[] sem(String morta) {
            List<String> r = new ArrayList<>(List.of("r1", "r2", "r3", "r4", "a", "b", "c", "d"));
            r.remove(morta);
            return r.toArray(new String[0]);
        }
    }

    static long manifestoDe(Path replicas, String id) {
        Path f = replicas.resolve("dados-" + id).resolve("manifesto.bin");
        try {
            return Files.exists(f) ? Wire.Manifesto.decode(Files.readString(f)).versao() : 0;
        } catch (IOException | RuntimeException erro) {
            return -1;
        }
    }

    static int copiasValidas(Path replicas, String chunkId) throws IOException {
        int n = 0;
        try (Stream<Path> pastas = Files.list(replicas)) {
            for (Path p : (Iterable<Path>) pastas::iterator) {
                Path bin = p.resolve(chunkId + ".bin");
                if (Files.exists(bin) && Placement.hex(Files.readAllBytes(bin)).equals(chunkId)) {
                    n++;
                }
            }
        }
        return n;
    }

    static int copiasInvalidas(Path replicas) throws IOException {
        int n = 0;
        try (Stream<Path> pastas = Files.list(replicas)) {
            for (Path p : (Iterable<Path>) pastas::iterator) {
                if (!Files.isDirectory(p)) {
                    continue;
                }
                try (Stream<Path> bins = Files.list(p)) {
                    for (Path bin : (Iterable<Path>) bins.filter(x -> x.getFileName().toString()
                            .matches("[0-9a-f]{64}\\.bin"))::iterator) {
                        String nome = bin.getFileName().toString();
                        if (!Placement.hex(Files.readAllBytes(bin)).equals(nome.substring(0, 64))) {
                            n++;
                        }
                    }
                }
            }
        }
        return n;
    }

    static int contar(Path pasta, String sufixo) throws IOException {
        try (Stream<Path> l = Files.list(pasta)) {
            return (int) l.filter(p -> p.getFileName().toString().endsWith(sufixo)).count();
        }
    }

    static List<Registo> lerRegistos(Path ficheiro) throws IOException {
        List<Registo> lista = new ArrayList<>();
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (!linha.isBlank()) {
                lista.add(Registo.daLinha(linha));
            }
        }
        return lista;
    }

    static long ultimoLsnSelado(Path lider) throws IOException {
        long maximo = 0;
        for (EntradaCatalogo e : Catalog.carregar(lider.resolve("catalogo.txt"), Wire.R).entradas()) {
            maximo = Math.max(maximo, e.lsnAte());
        }
        return maximo;
    }

    static boolean correrArquivoCheck(Path lider, Path replicas, String... ids) throws Exception {
        List<String> comando = new ArrayList<>(List.of("java", "-cp", System.getProperty("java.class.path"),
                "tpf.ArquivoCheck", lider.toString()));
        for (String id : ids) {
            comando.add(replicas.resolve("dados-" + id).toString());
        }
        Process p = new ProcessBuilder(comando).redirectErrorStream(true).start();
        String saida = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int codigo = p.waitFor();
        System.out.println(saida.lines().map(l -> "      | " + l).reduce("", (a, b) -> a + b + "\n"));
        return codigo == 0;
    }

    // ------------------------------------------------------------------ réplicas reais

    static final List<Replica> todas = new ArrayList<>();

    /** Uma réplica real, como processo. */
    static final class Replica {
        final String id;
        final Path pasta;
        final int porto;
        final String token;
        Process processo;

        Replica(String id, Path pasta, int porto, String token) {
            this.id = id;
            this.pasta = pasta;
            this.porto = porto;
            this.token = token;
        }

        void arrancar(String tokenInicial) throws IOException {
            List<String> c = new ArrayList<>(List.of("java", "-Dtpf.periodoHbMs=" + Wire.PERIODO_HB_MS,
                    "-Dtpf.backoffMinMs=300", "-Dtpf.backoffMaxMs=800", "-cp", CLASSES_REPLICA, "tpf.ReplicaService",
                    id, "ws://127.0.0.1:" + porto, "8000000"));
            if (tokenInicial != null) {
                c.add(tokenInicial);
            }
            processo = new ProcessBuilder(c).directory(pasta.toFile()).redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(pasta.resolve("saida-" + id + ".log").toFile()))
                    .start();
        }

        /** kill -9. */
        void matar() throws InterruptedException {
            processo.destroyForcibly().waitFor();
        }

        void parar() {
            if (processo != null) {
                processo.destroyForcibly();
            }
        }
    }

    static Map<String, Replica> arrancar(Lider lider, int porto, Path pasta, String... ids) throws Exception {
        Map<String, Replica> mapa = new LinkedHashMap<>();
        for (String id : ids) {
            Replica r = new Replica(id, pasta, porto, null);
            r.arrancar(lider.gerarToken());
            mapa.put(id, r);
            todas.add(r);
        }
        return mapa;
    }

    // ------------------------------------------------------------------ verificações

    static void esperar(String nome, long limiteMs, BooleanSupplier condicao) throws InterruptedException {
        long fim = System.currentTimeMillis() + limiteMs;
        boolean ok = false;
        while (System.currentTimeMillis() < fim) {
            try {
                ok = condicao.getAsBoolean();
            } catch (RuntimeException erro) {
                ok = false;
            }
            if (ok) {
                break;
            }
            Thread.sleep(150);
        }
        verificar(nome, ok);
    }

    static void titulo(String t) {
        System.out.println();
        System.out.println("=== " + t);
    }

    static void verificar(String nome, boolean ok) {
        total++;
        if (!ok) {
            falhas++;
        }
        System.out.println((ok ? "  OK   " : "  FALHA ") + nome);
    }
}
