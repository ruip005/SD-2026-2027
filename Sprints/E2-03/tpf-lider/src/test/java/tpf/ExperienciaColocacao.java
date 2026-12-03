package tpf;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Experiência 5: 4 réplicas com 8, 2, 4 e 6 MB livres; fração de chunks em que cada uma é a 1.ª
 * escolha, chamando {@link Placement#choose} sem reservas (o espaço livre não muda).
 * Uso: {@code java -cp ... tpf.ExperienciaColocacao [n]}.
 */
public class ExperienciaColocacao {
    public static void main(String[] args) {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 10_000;
        List<Placement.Candidato> replicas = List.of(new Placement.Candidato("r8MB", 8_000_000),
                new Placement.Candidato("r2MB", 2_000_000), new Placement.Candidato("r4MB", 4_000_000),
                new Placement.Candidato("r6MB", 6_000_000));
        System.out.println("n = " + n + " chunkIds sintéticos (SHA-256 de \"chunk-i\")");
        for (double alfa : new double[] {0, 1, 2}) {
            Map<String, Integer> primeiras = new LinkedHashMap<>();
            replicas.forEach(r -> primeiras.put(r.id(), 0));
            for (int i = 0; i < n; i++) {
                String chunkId = Placement.hex(("chunk-" + i).getBytes(java.nio.charset.StandardCharsets.UTF_8));
                primeiras.merge(Placement.choose(chunkId, 1, 1, replicas, Set.of(), alfa).get(0), 1, Integer::sum);
            }
            double soma = replicas.stream().mapToDouble(r -> Math.pow(r.livre(), alfa)).sum();
            StringBuilder linha = new StringBuilder(String.format(Locale.ROOT, "α = %.0f:", alfa));
            for (Placement.Candidato r : replicas) {
                linha.append(String.format(Locale.ROOT, "  %s %.1f%% (esperado %.1f%%)", r.id(),
                        100.0 * primeiras.get(r.id()) / n, 100.0 * Math.pow(r.livre(), alfa) / soma));
            }
            System.out.println(linha);
        }
    }
}
