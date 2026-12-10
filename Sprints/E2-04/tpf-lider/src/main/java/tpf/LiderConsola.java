package tpf;

import java.nio.file.Path;
import java.util.Scanner;

/**
 * O mesmo líder, sem Discord, comandado pela consola. Serve para as experiências e para testar o hub
 * sem bot. Os comandos imitam os do Discord.
 */
public final class LiderConsola {
    private LiderConsola() {
    }

    public static void main(String[] args) throws Exception {
        try (Lider lider = new Lider(Path.of("."), Wire.PORTO)) {
            System.out.println("Líder em modo consola no porto " + Wire.PORTO + ". Comandos: registar <texto> | "
                    + "rajada <n> <intervaloMs> | estado | token | remover <id> | recuperar <de> <ate> | config r <n> | sair");
            Scanner entrada = new Scanner(System.in);
            int pedidos = 0;
            while (entrada.hasNextLine()) {
                String[] t = entrada.nextLine().trim().split("\\s+", 2);
                try {
                    switch (t[0]) {
                        case "" -> { }
                        case "sair" -> {
                            return;
                        }
                        case "registar" -> System.out.println("LSN " + lider.arquivo().registar("consola",
                                CanalArquivo.NOME_CANAL, t.length > 1 ? t[1] : ""));
                        case "rajada" -> {
                            String[] p = t[1].split("\\s+");
                            int gravados = lider.rajada("consola", "consola-" + (++pedidos),
                                    Integer.parseInt(p[0]), Long.parseLong(p[1]));
                            System.out.println("Rajada concluída. Registos gravados: " + gravados);
                        }
                        case "estado" -> System.out.println(lider.estado());
                        case "token" -> System.out.println("Token (uso único, 10 min): " + lider.gerarToken());
                        case "recuperar" -> {
                            String[] p = t[1].split("\\s+");
                            Recovery.Relatorio r = lider.recuperar(Long.parseLong(p[0]), Long.parseLong(p[1]));
                            System.out.println(Lider.resumoRecuperacao(r));
                            System.out.print(Lider.linhasRegistos(r));
                        }
                        case "config" -> {
                            String[] p = t[1].split("\\s+");
                            if (!p[0].equals("r")) {
                                throw new IllegalArgumentException("só existe `config r <n>`");
                            }
                            int n = Integer.parseInt(p[1]);
                            if (n < Comandos.R_MIN || n > Comandos.R_MAX) {
                                throw new IllegalArgumentException("n tem de estar entre " + Comandos.R_MIN
                                        + " e " + Comandos.R_MAX);
                            }
                            System.out.println("R passou de " + lider.definirR(n) + " para " + n);
                        }
                        case "remover" -> System.out.println(lider.removerReplica(t[1].trim())
                                ? "Réplica removida." : "Réplica desconhecida.");
                        default -> System.out.println("Comando desconhecido");
                    }
                } catch (RuntimeException erro) {
                    System.out.println("Erro: " + erro.getMessage());
                } catch (InterruptedException erro) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }
}
