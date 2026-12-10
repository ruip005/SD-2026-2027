package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Verificação do estado final do arquivo, só por leitura de ficheiros (não liga a nada):
 *
 * <pre>
 *   java -cp tpf-lider-0.1.0.jar tpf.ArquivoCheck &lt;pastaLider&gt; &lt;pastaReplica&gt;... [falhas.txt]
 * </pre>
 *
 * {@code pastaLider} tem {@code registos.log}, {@code catalogo.txt}, {@code master.key} e os
 * {@code eventos-lider*.txt}. Cada {@code pastaReplica} é uma pasta {@code dados-<id>}. {@code falhas.txt}
 * tem uma linha {@code <replica>;<instante>} por réplica falhada (instante ISO-8601 ou milissegundos).
 *
 * <p>A <em>referência</em> da secção 1 são os eventos {@code REGISTO} dos ficheiros
 * {@code eventos-lider*.txt}: se o disco do líder foi apagado, copie o {@code eventos-lider.txt} antigo
 * para a pasta final com outro nome (por exemplo {@code eventos-lider-antes.txt}).
 *
 * <p>Termina com código 1 se houver registos duráveis perdidos, texto em claro nas réplicas ou chunks
 * com o SHA-256 diferente do {@code chunkId}.
 */
public final class ArquivoCheck {

    private record Evento(Instant instante, String nome, String detalhe) {
        String[] campos() {
            return detalhe.split("[; ]+");
        }
    }

    private static final int JANELA = 9;
    private static final long P = 1099511628211L;

    private final Path lider;
    private final List<Path> replicas = new ArrayList<>();
    private final Path falhas;
    private final List<Evento> eventos = new ArrayList<>();
    private int violacoes;

    private ArquivoCheck(Path lider, List<Path> replicas, Path falhas) {
        this.lider = lider;
        this.replicas.addAll(replicas);
        this.falhas = falhas;
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(2);
        }
        Path lider = Path.of(args[0]);
        List<Path> replicas = new ArrayList<>();
        Path falhas = null;
        for (int i = 1; i < args.length; i++) {
            Path p = Path.of(args[i]);
            if (i == args.length - 1 && Files.isRegularFile(p)) {
                falhas = p;
            } else {
                replicas.add(p);
            }
        }
        ArquivoCheck check = new ArquivoCheck(lider, replicas, falhas);
        check.correr();
        System.exit(check.violacoes > 0 ? 1 : 0);
    }

    void correr() throws IOException {
        lerEventos();
        durabilidade();
        replicacaoFinal();
        ocupacao();
        reparacoes();
        zeroKnowledge();
        integridade();
        System.out.println();
        System.out.println(violacoes == 0 ? "RESULTADO: OK" : "RESULTADO: " + violacoes + " violação(ões)");
    }

    // ------------------------------------------------------------------ 1. durabilidade

    private void durabilidade() throws IOException {
        titulo("1. Durabilidade");
        TreeSet<Long> referencia = new TreeSet<>();
        Map<Long, long[]> selados = new TreeMap<>(); // lsnDe -> {lsnDe, lsnAte}
        Map<String, long[]> intervaloDoChunk = new HashMap<>();
        Set<String> duraveis = new HashSet<>();
        for (Evento e : eventos) {
            switch (e.nome()) {
                case "REGISTO" -> referencia.add(Long.parseLong(e.detalhe().replace("lsn=", "").strip()));
                case "SELADO" -> {
                    String id = null;
                    long[] i = null;
                    for (String parte : e.detalhe().split(",")) {
                        if (parte.startsWith("chunkId=")) {
                            id = parte.substring(8);
                        } else if (parte.startsWith("lsn=")) {
                            String[] ab = parte.substring(4).split("-");
                            i = new long[]{Long.parseLong(ab[0]), Long.parseLong(ab[1])};
                        }
                    }
                    if (id != null && i != null) {
                        intervaloDoChunk.put(id, i);
                        selados.put(i[0], i);
                    }
                }
                case "DURAVEL" -> duraveis.add(e.detalhe().strip());
                default -> { }
            }
        }
        TreeSet<Long> finais = new TreeSet<>();
        Path registos = lider.resolve("registos.log");
        if (Files.exists(registos)) {
            for (String linha : Files.readAllLines(registos, StandardCharsets.UTF_8)) {
                if (!linha.isBlank()) {
                    finais.add(Registo.daLinha(linha).lsn());
                }
            }
        }
        System.out.println("registos.log final: " + resumoIntervalos(finais));
        if (referencia.isEmpty()) {
            System.out.println("sem eventos REGISTO de referência em eventos-lider*.txt: nada a comparar");
            return;
        }
        System.out.println("referência (eventos REGISTO): " + resumoIntervalos(referencia));
        TreeSet<Long> nuncaSelados = new TreeSet<>();
        TreeSet<Long> seladosSemDuravel = new TreeSet<>();
        TreeSet<Long> duraveisPerdidos = new TreeSet<>();
        for (long lsn : referencia) {
            if (finais.contains(lsn)) {
                continue;
            }
            String chunk = chunkQueCobre(intervaloDoChunk, lsn);
            if (chunk == null) {
                nuncaSelados.add(lsn);
            } else if (!duraveis.contains(chunk)) {
                seladosSemDuravel.add(lsn);
            } else {
                duraveisPerdidos.add(lsn);
            }
        }
        System.out.println("em falta, nunca selados:      " + nuncaSelados.size() + " " + resumoIntervalos(nuncaSelados));
        System.out.println("em falta, selados sem DURAVEL: " + seladosSemDuravel.size() + " "
                + resumoIntervalos(seladosSemDuravel));
        System.out.println("em falta, DURAVEIS (perda):    " + duraveisPerdidos.size() + " "
                + resumoIntervalos(duraveisPerdidos));
        if (!duraveisPerdidos.isEmpty()) {
            violacao("registos duráveis perdidos: " + duraveisPerdidos.size());
        } else {
            System.out.println("0 registos duráveis perdidos");
        }
    }

    private static String chunkQueCobre(Map<String, long[]> intervalos, long lsn) {
        for (Map.Entry<String, long[]> e : intervalos.entrySet()) {
            if (lsn >= e.getValue()[0] && lsn <= e.getValue()[1]) {
                return e.getKey();
            }
        }
        return null;
    }

    // ------------------------------------------------------------------ 2. replicação final

    private Map<String, Set<String>> copiasEmDisco() throws IOException {
        Map<String, Set<String>> porChunk = new TreeMap<>();
        for (Path pasta : replicas) {
            String id = idDe(pasta);
            for (Path bin : binarios(pasta)) {
                String nome = bin.getFileName().toString();
                porChunk.computeIfAbsent(nome.substring(0, nome.length() - 4), k -> new TreeSet<>()).add(id);
            }
        }
        return porChunk;
    }

    private void replicacaoFinal() throws IOException {
        titulo("2. Replicação final (R = " + Wire.R + ")");
        Path catalogo = lider.resolve("catalogo.txt");
        List<EntradaCatalogo> entradas = new ArrayList<>();
        if (Files.exists(catalogo)) {
            for (String linha : Files.readAllLines(catalogo, StandardCharsets.UTF_8)) {
                if (!linha.isBlank()) {
                    entradas.add(EntradaCatalogo.daLinha(linha));
                }
            }
        }
        Map<String, Set<String>> disco = copiasEmDisco();
        int menos = 0;
        int igual = 0;
        int mais = 0;
        int minimo = Integer.MAX_VALUE;
        List<String> discrepancias = new ArrayList<>();
        for (EntradaCatalogo e : entradas) {
            Set<String> reais = disco.getOrDefault(e.chunkId(), Set.of());
            minimo = Math.min(minimo, reais.size());
            if (reais.size() < Wire.R) {
                menos++;
            } else if (reais.size() == Wire.R) {
                igual++;
            } else {
                mais++;
            }
            Set<String> catalogadas = new TreeSet<>(e.replicas());
            if (!catalogadas.equals(reais)) {
                discrepancias.add(e.chunkId().substring(0, 12) + ": catálogo " + catalogadas + ", disco " + reais);
            }
        }
        Set<String> desconhecidos = new TreeSet<>(disco.keySet());
        entradas.forEach(e -> desconhecidos.remove(e.chunkId()));
        System.out.println("chunks no catálogo: " + entradas.size() + "; com menos de R cópias: " + menos
                + "; com R: " + igual + "; com mais de R: " + mais
                + (entradas.isEmpty() ? "" : "; menor número de cópias: " + minimo));
        System.out.println("discrepâncias catálogo/disco: " + discrepancias.size());
        discrepancias.stream().limit(10).forEach(d -> System.out.println("  " + d));
        System.out.println("chunks nas réplicas que o catálogo não conhece: " + desconhecidos.size());
    }

    // ------------------------------------------------------------------ 3. ocupação

    private void ocupacao() throws IOException {
        titulo("3. Ocupação");
        List<Double> percentagens = new ArrayList<>();
        for (Path pasta : replicas) {
            long usados = 0;
            int chunks = 0;
            for (Path bin : binarios(pasta)) {
                usados += Files.size(bin);
                chunks++;
            }
            Path ficheiroQuota = pasta.resolve("quota.txt");
            long quota = Files.exists(ficheiroQuota) ? Long.parseLong(Files.readString(ficheiroQuota).strip()) : 0;
            String pct = "-";
            if (quota > 0) {
                double p = 100.0 * usados / quota;
                percentagens.add(p);
                pct = String.format(Locale.ROOT, "%.2f%%", p);
                if (usados > quota) {
                    violacao(idDe(pasta) + " ultrapassa a quota");
                }
            }
            System.out.println(idDe(pasta) + ": " + chunks + " chunks, " + usados + " bytes de "
                    + (quota > 0 ? quota : "?") + " (" + pct + ")");
        }
        if (!percentagens.isEmpty()) {
            double media = percentagens.stream().mapToDouble(Double::doubleValue).average().orElse(0);
            double variancia = percentagens.stream().mapToDouble(p -> (p - media) * (p - media)).average().orElse(0);
            System.out.println(String.format(Locale.ROOT, "desvio-padrão das percentagens: %.3f pontos",
                    Math.sqrt(variancia)));
        }
    }

    // ------------------------------------------------------------------ 4. reparações

    private void reparacoes() throws IOException {
        titulo("4. Reparações");
        if (falhas == null) {
            System.out.println("sem falhas.txt: secção ignorada");
            return;
        }
        for (String linha : Files.readAllLines(falhas, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) {
                continue;
            }
            String[] c = linha.strip().split(";", -1);
            String replica = c[0];
            Instant falha = instante(c[1]);
            Instant morta = null;
            for (Evento e : eventos) {
                if (e.nome().equals("ESTADO") && e.detalhe().startsWith(replica + " ")
                        && e.detalhe().endsWith("-> MORTA") && !e.instante().isBefore(falha)) {
                    morta = e.instante();
                    break;
                }
            }
            if (morta == null) {
                System.out.println(replica + ": falha em " + falha + ", mas o líder não a deu como MORTA");
                continue;
            }
            Instant primeira = null;
            Set<String> reparados = new LinkedHashSet<>();
            for (Evento e : eventos) {
                if (e.nome().equals("REPARACAO") && !e.instante().isBefore(morta)) {
                    if (primeira == null) {
                        primeira = e.instante();
                    }
                    reparados.add(e.campos()[0]);
                }
            }
            Instant ultimoAck = null;
            for (Evento e : eventos) {
                if (e.nome().equals("ACK") && primeira != null && !e.instante().isBefore(primeira)
                        && reparados.contains(e.campos()[0])) {
                    ultimoAck = e.instante();
                }
            }
            System.out.println(replica + ": falha " + falha + "; MORTA " + morta
                    + "; 1.ª reparação " + (primeira == null ? "nenhuma" : primeira + " (+"
                    + java.time.Duration.between(morta, primeira).toMillis() + " ms)")
                    + "; último ACK " + (ultimoAck == null ? "nenhum" : ultimoAck + " (+"
                    + java.time.Duration.between(morta, ultimoAck).toMillis() + " ms)")
                    + "; chunks reparados: " + reparados.size());
        }
    }

    // ------------------------------------------------------------------ 5. zero-knowledge

    private void zeroKnowledge() throws IOException {
        titulo("5. Zero-knowledge");
        Set<String> janelas = new HashSet<>();
        Set<Long> hashes = new HashSet<>();
        Path registos = lider.resolve("registos.log");
        if (Files.exists(registos)) {
            for (String linha : Files.readAllLines(registos, StandardCharsets.UTF_8)) {
                if (linha.isBlank()) {
                    continue;
                }
                byte[] texto = Registo.daLinha(linha).texto().getBytes(StandardCharsets.UTF_8);
                for (int i = 0; i + JANELA <= texto.length; i++) {
                    byte[] j = Arrays.copyOfRange(texto, i, i + JANELA);
                    janelas.add(new String(j, StandardCharsets.ISO_8859_1));
                    hashes.add(hash(j, 0));
                }
            }
        }
        byte[] chave = Files.exists(lider.resolve("master.key")) ? Files.readAllBytes(lider.resolve("master.key"))
                : null;
        int ficheiros = 0;
        int achados = 0;
        Map<String, List<String>> nonces = new HashMap<>();
        for (Path pasta : replicas) {
            for (Path f : todosOsFicheiros(pasta)) {
                ficheiros++;
                byte[] dados = Files.readAllBytes(f);
                if (procurar(dados, janelas, hashes) >= 0) {
                    achados++;
                    violacao("texto de registos.log em claro em " + f);
                }
                if (chave != null && chave.length > 0 && indice(dados, chave) >= 0) {
                    achados++;
                    violacao("a master.key aparece em " + f);
                }
                if (f.getFileName().toString().endsWith(".hdr")) {
                    String[] h = Files.readString(f).strip().split(";", -1);
                    if (h.length == 3) {
                        nonces.computeIfAbsent(h[2], k -> new ArrayList<>()).add(f.getFileName().toString());
                    }
                }
            }
        }
        System.out.println(ficheiros + " ficheiros das réplicas verificados (janelas de " + JANELA + " caracteres de "
                + janelas.size() + " distintas): " + (achados == 0 ? "nenhum texto em claro" : achados + " ocorrências"));
        long repetidos = nonces.values().stream().filter(l -> new HashSet<>(l).size() > 1).count();
        System.out.println("nonces repetidos entre chunks distintos: " + repetidos
                + (repetidos > 0 ? " (os nonces devem ser aleatórios)" : ""));
        if (repetidos > 0) {
            violacao("nonces repetidos entre chunks");
        }
    }

    private static long hash(byte[] b, int inicio) {
        long h = 0;
        for (int i = 0; i < JANELA; i++) {
            h = h * P + (b[inicio + i] & 0xff) + 1;
        }
        return h;
    }

    /** Posição da primeira janela de texto conhecida em {@code dados}, ou -1. */
    private static int procurar(byte[] dados, Set<String> janelas, Set<Long> hashes) {
        if (dados.length < JANELA || janelas.isEmpty()) {
            return -1;
        }
        long potencia = 1;
        for (int i = 0; i < JANELA - 1; i++) {
            potencia *= P;
        }
        long h = hash(dados, 0);
        for (int i = 0; ; i++) {
            if (hashes.contains(h) && janelas.contains(new String(dados, i, JANELA, StandardCharsets.ISO_8859_1))) {
                return i;
            }
            if (i + JANELA >= dados.length) {
                return -1;
            }
            h = (h - ((dados[i] & 0xff) + 1) * potencia) * P + (dados[i + JANELA] & 0xff) + 1;
        }
    }

    private static int indice(byte[] palheiro, byte[] agulha) {
        outer:
        for (int i = 0; i + agulha.length <= palheiro.length; i++) {
            for (int j = 0; j < agulha.length; j++) {
                if (palheiro[i + j] != agulha[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    // ------------------------------------------------------------------ 6. integridade

    private void integridade() throws IOException {
        titulo("6. Integridade");
        Map<String, Integer> contagem = new TreeMap<>();
        for (Evento e : eventos) {
            if (e.nome().equals("INTEGRIDADE") || e.nome().equals("POSSE_FALHOU")) {
                String[] c = e.campos();
                contagem.merge(e.nome() + " " + c[c.length - 1], 1, Integer::sum);
            }
        }
        System.out.println("INTEGRIDADE e POSSE_FALHOU por réplica: " + (contagem.isEmpty() ? "nenhum" : contagem));
        int ma = 0;
        int semHdr = 0;
        for (Path pasta : replicas) {
            for (Path bin : binarios(pasta)) {
                String nome = bin.getFileName().toString();
                String chunkId = nome.substring(0, nome.length() - 4);
                if (!Placement.hex(Files.readAllBytes(bin)).equals(chunkId)) {
                    ma++;
                    violacao("SHA-256 de " + idDe(pasta) + "/" + nome + " diferente do chunkId");
                }
                if (!Files.exists(pasta.resolve(chunkId + ".hdr"))) {
                    semHdr++;
                }
            }
        }
        System.out.println("ficheiros .bin com SHA-256 diferente do chunkId: " + ma + "; .bin sem .hdr: " + semHdr);
    }

    // ------------------------------------------------------------------ auxiliares

    private void lerEventos() throws IOException {
        try (Stream<Path> lista = Files.list(lider)) {
            List<Path> ficheiros = lista.filter(p -> p.getFileName().toString().startsWith("eventos-lider")
                    && p.getFileName().toString().endsWith(".txt")).sorted().toList();
            for (Path f : ficheiros) {
                for (String linha : Files.readAllLines(f, StandardCharsets.UTF_8)) {
                    String[] c = linha.split(";", 3);
                    if (c.length == 3) {
                        try {
                            eventos.add(new Evento(Instant.parse(c[0]), c[1], c[2]));
                        } catch (RuntimeException ignorada) {
                            // linha que não é um evento
                        }
                    }
                }
            }
        }
        eventos.sort(java.util.Comparator.comparing(Evento::instante));
    }

    private static List<Path> binarios(Path pasta) throws IOException {
        try (Stream<Path> l = Files.list(pasta)) {
            return l.filter(p -> p.getFileName().toString().matches("[0-9a-f]{64}\\.bin")).sorted().toList();
        }
    }

    private static List<Path> todosOsFicheiros(Path pasta) throws IOException {
        try (Stream<Path> l = Files.walk(pasta)) {
            return l.filter(Files::isRegularFile).sorted().toList();
        }
    }

    private static String idDe(Path pasta) {
        String nome = pasta.toAbsolutePath().normalize().getFileName().toString();
        return nome.startsWith("dados-") ? nome.substring(6) : nome;
    }

    private static Instant instante(String texto) {
        return texto.matches("[0-9]+") ? Instant.ofEpochMilli(Long.parseLong(texto)) : Instant.parse(texto);
    }

    private static String resumoIntervalos(TreeSet<Long> lsns) {
        if (lsns.isEmpty()) {
            return "(vazio)";
        }
        StringBuilder t = new StringBuilder("[");
        long inicio = -1;
        long anterior = -1;
        for (long l : lsns) {
            if (inicio < 0) {
                inicio = l;
            } else if (l != anterior + 1) {
                t.append(inicio == anterior ? inicio + "" : inicio + "-" + anterior).append(", ");
                inicio = l;
            }
            anterior = l;
        }
        t.append(inicio == anterior ? inicio + "" : inicio + "-" + anterior).append("]");
        return t.toString();
    }

    private void titulo(String t) {
        System.out.println();
        System.out.println("== " + t);
    }

    private void violacao(String texto) {
        violacoes++;
        System.out.println("VIOLAÇÃO: " + texto);
    }
}
