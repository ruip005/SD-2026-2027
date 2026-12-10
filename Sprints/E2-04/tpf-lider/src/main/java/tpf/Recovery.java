package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Recuperação a partir das réplicas: {@code /recuperar} (um intervalo de LSN) e {@code recuperarTudo}
 * (o líder arranca sem disco).
 *
 * <p>Só lê das réplicas, por {@code FETCH}. Em cada resposta verifica primeiro o SHA-256 (o
 * {@code chunkId}), depois a etiqueta GCM ao abrir, e só então confia nos registos. Uma cópia que falhe é
 * registada ({@code INTEGRIDADE}), retirada do catálogo e contornada com a réplica seguinte.
 *
 * <p>Corre na thread que o chama (JDA, consola ou arranque), nunca na {@code replicacao-lider}: espera
 * respostas da rede. As alterações ao catálogo que decide voltam a essa thread via {@link Replicacao}.
 */
final class Recovery {

    /** Ligação à rede: o hub em produção. */
    interface Rede {
        int publish(String topico, String mensagem);

        Set<String> registadas();

        Set<String> ligadas();
    }

    /** Um chunk obtido e verificado. {@code registos} é null quando só se verificou o hash (reparação). */
    record Obtido(Sealed selado, List<Registo> registos, String replica) {
    }

    /** Resultado de {@code /recuperar}. Os intervalos são pares {@code [de, ate]} de LSN. */
    record Relatorio(long de, long ate, List<Registo> registos, List<String> replicas, List<String> integridade,
                     List<long[]> emFalta, List<long[]> semChunk) {
    }

    /** Resumo de uma recuperação total. */
    record Resumo(long lsnDe, long lsnAte, int registos, long versaoManifesto) {
    }

    private static final String MARCA = "recuperacao.em-curso";

    private final Catalog catalogo;
    private final ReplicaRegistry registo;
    private final Pedidos pedidos;
    private final Rede rede;
    private final ChunkCrypto crypto;
    private final Eventos eventos;
    private final Replicacao replicacao;
    /** Manifestos recebidos durante uma recuperação total (null fora dela), por ordem de chegada. */
    private volatile Map<String, Wire.Manifesto> manifestosRecebidos;

    Recovery(Catalog catalogo, ReplicaRegistry registo, Pedidos pedidos, Rede rede, ChunkCrypto crypto,
             Eventos eventos, Replicacao replicacao) {
        this.catalogo = catalogo;
        this.registo = registo;
        this.pedidos = pedidos;
        this.rede = rede;
        this.crypto = crypto;
        this.eventos = eventos;
        this.replicacao = replicacao;
    }

    // ------------------------------------------------------------------ respostas da rede

    /** {@code MANIFESTO} publicado por uma réplica em tpf-lider, com o id autenticado da ligação. */
    void onManifesto(String replica, Wire.Manifesto manifesto) {
        Map<String, Wire.Manifesto> recebidos = manifestosRecebidos;
        if (recebidos != null) {
            recebidos.putIfAbsent(replica, manifesto);
        } // fora de uma recuperação: resposta atrasada, descartada
    }

    // ------------------------------------------------------------------ obter chunks

    /** {@code FETCH} a uma réplica. Null se não houver resposta em {@code ACK_TIMEOUT_MS}. */
    Wire.Data fetch(String chunkId, String replica) throws InterruptedException {
        String pedido = pedidos.novoId();
        CompletableFuture<Wire.Data> futuro = pedidos.esperar(pedido, replica);
        long t0 = System.nanoTime();
        try {
            if (rede.publish(Wire.topicoReplica(replica), new Wire.Fetch(pedido, chunkId).encode()) == 0) {
                return null; // não está ligada
            }
            Wire.Data data = futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            registo.registarLatencia(replica, (System.nanoTime() - t0) / 1_000_000);
            return data;
        } catch (TimeoutException | java.util.concurrent.ExecutionException erro) {
            return null;
        } finally {
            pedidos.fechar(pedido);
        }
    }

    /** As réplicas com cópia do chunk que não estão MORTA, da mais rápida para a mais lenta. */
    List<String> candidatas(String chunkId) {
        List<String> ids = new ArrayList<>(catalogo.copiasNaoMortas(chunkId, registo));
        ids.sort(Comparator.comparingDouble(registo::tempoRespostaMs).thenComparing(String::valueOf));
        return ids;
    }

    /**
     * Obtém o chunk de uma das {@code candidatas}, por ordem. Verifica o hash antes de qualquer outra
     * coisa e, se {@code decifrar}, a etiqueta GCM e o intervalo de LSN esperado. Cada falha de
     * integridade é registada em {@code integridade} e a cópia retirada do catálogo.
     */
    Obtido obter(String chunkId, List<String> candidatas, boolean decifrar, EntradaCatalogo esperada,
                 List<String> integridade) throws InterruptedException {
        for (String replica : candidatas) {
            Wire.Data d = fetch(chunkId, replica);
            if (d == null) {
                continue; // sem resposta: não é corrupção, passa-se à seguinte
            }
            Sealed selado = new Sealed(chunkId, d.versaoChave(), d.salt(), d.nonce(), d.dados());
            if (!d.chunkId().equals(chunkId) || !Placement.hex(d.dados()).equals(chunkId)) {
                falhaIntegridade(chunkId, replica, integridade);
                continue;
            }
            if (!decifrar) {
                return new Obtido(selado, null, replica);
            }
            try {
                List<Registo> registos = Chunk.ler(crypto.open(selado));
                verificarIntervalo(registos, esperada);
                return new Obtido(selado, registos, replica);
            } catch (GeneralSecurityException | IOException | RuntimeException erro) {
                falhaIntegridade(chunkId, replica, integridade);
            }
        }
        return null;
    }

    private void falhaIntegridade(String chunkId, String replica, List<String> integridade) {
        eventos.tentar("INTEGRIDADE", chunkId + ";" + replica);
        integridade.add(chunkId + ";" + replica);
        replicacao.descartarCopia(chunkId, replica, true);
    }

    private static void verificarIntervalo(List<Registo> registos, EntradaCatalogo esperada) throws IOException {
        long lsn = registos.get(0).lsn();
        for (Registo r : registos) {
            if (r.lsn() != lsn++) {
                throw new IOException("LSN fora de sequência no chunk");
            }
        }
        if (esperada != null && (registos.get(0).lsn() != esperada.lsnDe()
                || registos.get(registos.size() - 1).lsn() != esperada.lsnAte())) {
            throw new IOException("o chunk não tem o intervalo de LSN do catálogo");
        }
    }

    // ------------------------------------------------------------------ /recuperar

    List<Registo> recuperar(long lsnDe, long lsnAte) throws InterruptedException {
        return recuperarComRelatorio(lsnDe, lsnAte).registos();
    }

    /**
     * Os registos de {@code [lsnDe, lsnAte]}, lidos só das réplicas. Os chunks sem nenhuma cópia válida
     * ficam em {@code emFalta} (e como ERRO nos eventos); os LSN que nenhum chunk do catálogo cobre
     * (registos ainda no chunk aberto) ficam em {@code semChunk}.
     */
    Relatorio recuperarComRelatorio(long lsnDe, long lsnAte) throws InterruptedException {
        List<Registo> registos = new ArrayList<>();
        Set<String> usadas = new LinkedHashSet<>();
        List<String> integridade = new ArrayList<>();
        List<long[]> emFalta = new ArrayList<>();
        List<long[]> cobertos = new ArrayList<>();
        for (EntradaCatalogo e : catalogo.chunksEntre(lsnDe, lsnAte)) {
            cobertos.add(new long[]{e.lsnDe(), e.lsnAte()});
            Obtido o = obter(e.chunkId(), candidatas(e.chunkId()), true, e, integridade);
            if (o == null) {
                eventos.tentar("ERRO", "recuperar: chunk " + e.chunkId() + " sem cópia válida, LSN "
                        + e.lsnDe() + "-" + e.lsnAte() + " em falta");
                emFalta.add(new long[]{Math.max(e.lsnDe(), lsnDe), Math.min(e.lsnAte(), lsnAte)});
                continue;
            }
            usadas.add(o.replica());
            for (Registo r : o.registos()) {
                if (r.lsn() >= lsnDe && r.lsn() <= lsnAte) {
                    registos.add(r);
                }
            }
        }
        registos.sort(Comparator.comparingLong(Registo::lsn));
        List<long[]> semChunk = subtrair(lsnDe, lsnAte, cobertos);
        return new Relatorio(lsnDe, lsnAte, registos, new ArrayList<>(usadas), integridade, emFalta, semChunk);
    }

    /** {@code [de, ate]} menos a união dos intervalos {@code cobertos}. */
    static List<long[]> subtrair(long de, long ate, List<long[]> cobertos) {
        List<long[]> ordenados = new ArrayList<>(cobertos);
        ordenados.sort(Comparator.comparingLong(i -> i[0]));
        List<long[]> livres = new ArrayList<>();
        long proximo = de;
        for (long[] c : ordenados) {
            if (c[0] > proximo) {
                livres.add(new long[]{proximo, Math.min(c[0] - 1, ate)});
            }
            proximo = Math.max(proximo, c[1] + 1);
            if (proximo > ate) {
                break;
            }
        }
        if (proximo <= ate) {
            livres.add(new long[]{proximo, ate});
        }
        return livres;
    }

    // ------------------------------------------------------------------ recuperação total

    /** O disco do líder desapareceu? Há chave mestra, não há catálogo (ou uma recuperação ficou a meio). */
    static boolean precisaRecuperacaoTotal(Path pasta) {
        return Files.exists(pasta.resolve("master.key"))
                && (Files.notExists(pasta.resolve("catalogo.txt")) || Files.exists(pasta.resolve(MARCA)));
    }

    /**
     * Reconstrói {@code catalogo.txt}, {@code selados/} e {@code registos.log} só com a {@code master.key}
     * e as réplicas: pede o manifesto a todas, aceita a versão mais alta que autentica, completa-o com os
     * inventários e vai buscar cada chunk. Devolve null se não havia nada para recuperar.
     *
     * @throws IOException se houver dados nas réplicas que não se conseguem recuperar por inteiro. Nesse
     *                     caso o líder não arranca, para nunca apagar (via inventário) o que não percebeu.
     */
    Resumo recuperarTudo(Path pasta, Manifestos manifestos, Desafios desafios, Reconciler reconciler)
            throws IOException, InterruptedException {
        Set<String> registadas = rede.registadas();
        if (registadas.isEmpty()) {
            return null;
        }
        Path marca = pasta.resolve(MARCA);
        Path registosLog = pasta.resolve("registos.log");
        Path selados = pasta.resolve("selados");
        if (Files.exists(marca)) {
            // Uma recuperação anterior ficou a meio: recomeça-se do zero.
            Files.deleteIfExists(registosLog);
            apagarConteudo(selados);
        } else if ((Files.exists(registosLog) && Files.size(registosLog) > 0) || !vazia(selados)) {
            throw new IOException("recuperação total: registos.log ou selados/ já têm dados locais; "
                    + "mova-os ou apague-os para forçar a recuperação");
        }
        Files.createDirectories(selados);
        Files.writeString(marca, "recuperação total em curso\n", StandardCharsets.UTF_8);
        eventos.tentar("RECUPERACAO", "início, " + registadas.size() + " réplicas registadas");

        // 1. manifestos
        Map<String, Wire.Manifesto> recebidos = Collections.synchronizedMap(new LinkedHashMap<>());
        manifestosRecebidos = recebidos;
        try {
            esperarManifestos(registadas, recebidos);
        } finally {
            manifestosRecebidos = null;
        }
        long versaoMaxima = 0;
        Manifestos.Aberto escolhido = null;
        String origem = null;
        List<Map.Entry<String, Wire.Manifesto>> ordem;
        synchronized (recebidos) {
            ordem = new ArrayList<>(recebidos.entrySet());
        }
        for (Map.Entry<String, Wire.Manifesto> e : ordem) {
            Wire.Manifesto m = e.getValue();
            Manifestos.Aberto aberto;
            try {
                aberto = Manifestos.abrir(crypto, m);
            } catch (GeneralSecurityException | RuntimeException erro) {
                eventos.tentar("INTEGRIDADE", m.chunkId() + ";" + e.getKey());
                continue;
            }
            versaoMaxima = Math.max(versaoMaxima, aberto.versao());
            // Falha 5 (experiência 8): aceitar o primeiro manifesto que chega, mesmo sendo antigo.
            boolean melhor = escolhido == null
                    || (!Wire.falha("manifesto-primeiro") && aberto.versao() > escolhido.versao());
            if (melhor) {
                if (escolhido != null) {
                    eventos.tentar("MANIFESTO-IGNORADO", escolhido.versao() + ";" + origem);
                }
                escolhido = aberto;
                origem = e.getKey();
            } else {
                eventos.tentar("MANIFESTO-IGNORADO", aberto.versao() + ";" + e.getKey());
            }
        }

        // 2. inventários
        Map<String, Wire.Inventario> inventarios = coletarInventarios();

        if (escolhido == null) {
            boolean haChunks = inventarios.values().stream().anyMatch(i -> !i.chunkIds().isEmpty());
            if (haChunks) {
                throw new IOException("recuperação total: nenhuma réplica devolveu um manifesto válido, mas há "
                        + "chunks nas réplicas. Não arranco, para não os apagar. Ligue as réplicas em falta e "
                        + "volte a tentar.");
            }
            Files.deleteIfExists(marca);
            eventos.tentar("RECUPERACAO", "nada a recuperar: sem manifesto e sem chunks nas réplicas");
            return null;
        }
        eventos.tentar("MANIFESTO-RECUPERADO", escolhido.versao() + ";" + origem);

        // 3. catálogo do manifesto, completado pelos inventários
        catalogo.substituir(escolhido.entradas());
        adotarDesconhecidos(inventarios);
        for (Wire.Inventario i : inventarios.values()) {
            reconciler.inventarioDeRecuperacao(i.replica(), i.chunkIds());
        }

        // 4. cada chunk, por ordem de LSN
        List<EntradaCatalogo> entradas = catalogo.entradas();
        entradas.sort(Comparator.comparingLong(EntradaCatalogo::lsnDe));
        List<Registo> todos = new ArrayList<>();
        Map<String, Obtido> obtidos = new LinkedHashMap<>();
        long esperado = 1;
        for (EntradaCatalogo e : entradas) {
            if (e.lsnDe() != esperado) {
                throw new IOException("recuperação total: LSN " + esperado + "-" + (e.lsnDe() - 1)
                        + " em falta (nenhum chunk os cobre)");
            }
            Obtido o = obter(e.chunkId(), candidatas(e.chunkId()), true, e, new ArrayList<>());
            if (o == null) {
                eventos.tentar("ERRO", "recuperarTudo: chunk " + e.chunkId() + " sem cópia válida, LSN "
                        + e.lsnDe() + "-" + e.lsnAte() + " em falta");
                throw new IOException("recuperação total: chunk " + e.chunkId() + " (LSN " + e.lsnDe() + "-"
                        + e.lsnAte() + ") sem nenhuma cópia válida");
            }
            obtidos.put(e.chunkId(), o);
            todos.addAll(o.registos());
            esperado = e.lsnAte() + 1;
        }

        // 5. escrever: selados/ e desafios primeiro, registos.log depois, a marca sai no fim
        for (Obtido o : obtidos.values()) {
            Sealed s = o.selado();
            Ficheiros.substituirAtomico(selados.resolve(s.chunkId() + ".hdr"),
                    (s.cabecalho() + "\n").getBytes(StandardCharsets.US_ASCII));
            Ficheiros.substituirAtomico(selados.resolve(s.chunkId() + ".bin"), s.cifrado());
            desafios.gerar(s.chunkId(), s.cifrado());
        }
        StringBuilder texto = new StringBuilder();
        for (Registo r : todos) {
            texto.append(r.linha()).append('\n');
        }
        Ficheiros.substituirAtomico(registosLog, texto.toString().getBytes(StandardCharsets.UTF_8));
        manifestos.garantirMinimo(versaoMaxima);
        Files.deleteIfExists(marca);

        long de = todos.isEmpty() ? 0 : todos.get(0).lsn();
        long ate = todos.isEmpty() ? 0 : todos.get(todos.size() - 1).lsn();
        eventos.tentar("RECUPERADO", de + ";" + ate + ";" + todos.size());
        return new Resumo(de, ate, todos.size(), versaoMaxima);
    }

    private void esperarManifestos(Set<String> registadas, Map<String, Wire.Manifesto> recebidos)
            throws InterruptedException {
        String pedido = pedidos.novoId();
        long inicio = System.currentTimeMillis();
        long fim = inicio + Wire.ESPERA_MANIFESTO_MS;
        // As réplicas que ainda estão em backoff só voltam a ligar-se ao fim de BACKOFF_MAX_MS.
        long fimMaximo = fim + Wire.BACKOFF_MAX_MS;
        while (true) {
            // Repete-se o pedido: uma réplica que se ligou depois do primeiro ainda o recebe.
            rede.publish(Wire.TOPICO_CTL, new Wire.ManifestoPedido(pedido).encode());
            Thread.sleep(Math.min(1000, Wire.ESPERA_MANIFESTO_MS));
            long agora = System.currentTimeMillis();
            boolean todasLigadas = rede.ligadas().containsAll(registadas);
            if (agora >= fim && (!recebidos.isEmpty() || todasLigadas || agora >= fimMaximo)) {
                return;
            }
        }
    }

    /** {@code INVENTARIO?} a todas as réplicas ligadas; espera por todas (ou por {@code ESPERA_MANIFESTO_MS}). */
    private Map<String, Wire.Inventario> coletarInventarios() throws InterruptedException {
        String pedido = pedidos.novoId();
        Pedidos.Coleta<Wire.Inventario> coleta = pedidos.coletar(pedido);
        try {
            long fim = System.currentTimeMillis() + Wire.ESPERA_MANIFESTO_MS;
            Map<String, Wire.Inventario> porReplica = new TreeMap<>();
            while (true) {
                rede.publish(Wire.TOPICO_CTL, new Wire.InventarioPedido(pedido).encode());
                Thread.sleep(500);
                for (Wire.Inventario i : coleta.respostas()) {
                    porReplica.put(i.replica(), i);
                }
                if (porReplica.keySet().containsAll(rede.ligadas()) && !porReplica.isEmpty()
                        || System.currentTimeMillis() >= fim) {
                    return porReplica;
                }
            }
        } finally {
            pedidos.fechar(pedido);
        }
    }

    /**
     * Chunks que as réplicas têm e o manifesto não conhece (selados depois da última versão do manifesto)
     * e que o líder consegue abrir com a sua chave: entram no catálogo em vez de serem apagados.
     */
    private void adotarDesconhecidos(Map<String, Wire.Inventario> inventarios) throws IOException,
            InterruptedException {
        Map<String, List<String>> desconhecidos = new LinkedHashMap<>();
        for (Wire.Inventario i : inventarios.values()) {
            for (String chunkId : i.chunkIds()) {
                if (catalogo.entrada(chunkId) == null) {
                    desconhecidos.computeIfAbsent(chunkId, k -> new ArrayList<>()).add(i.replica());
                }
            }
        }
        for (Map.Entry<String, List<String>> e : desconhecidos.entrySet()) {
            Obtido o = obter(e.getKey(), e.getValue(), true, null, new ArrayList<>());
            if (o == null) {
                continue; // não é nosso (ou está corrompido em todas): o inventário manda apagá-lo
            }
            long de = o.registos().get(0).lsn();
            long ate = o.registos().get(o.registos().size() - 1).lsn();
            boolean sobrepoe = !catalogo.chunksEntre(de, ate).isEmpty();
            if (sobrepoe) {
                continue;
            }
            catalogo.adicionar(new EntradaCatalogo(e.getKey(), de, ate, o.selado().cifrado().length, List.of(),
                    EntradaCatalogo.Estado.SELADO));
            eventos.tentar("ADOTADO", e.getKey() + ";" + de + ";" + ate);
        }
    }

    private static boolean vazia(Path pasta) throws IOException {
        if (!Files.isDirectory(pasta)) {
            return true;
        }
        try (var ficheiros = Files.list(pasta)) {
            return ficheiros.findAny().isEmpty();
        }
    }

    private static void apagarConteudo(Path pasta) throws IOException {
        if (!Files.isDirectory(pasta)) {
            return;
        }
        try (var ficheiros = Files.list(pasta)) {
            for (Path p : (Iterable<Path>) ficheiros::iterator) {
                Files.deleteIfExists(p);
            }
        }
    }
}
