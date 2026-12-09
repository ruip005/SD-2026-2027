package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.Signature;
import java.util.Base64;
import java.util.List;

/** Testes da réplica sem rede. Termina com código 1 se algum falhar. */
public class TestesArmazem {
    private static int total;
    private static int falhas;

    public static void main(String[] args) throws Exception {
        Path pasta = Files.createTempDirectory("tpf-armazem");
        byte[] bin = "bytes cifrados".getBytes(StandardCharsets.UTF_8);
        byte[] hdr = "1;sal;nonce\n".getBytes(StandardCharsets.US_ASCII);
        String id = Armazem.sha256Hex(bin);

        Armazem a = new Armazem(pasta, 20);
        verificar("chunkId com ../ é recusado",
                a.store("../" + id.substring(3), hdr, bin).tipo() == Armazem.Tipo.INVALIDO);
        verificar("hash diferente é recusado", a.store("0".repeat(64), hdr, bin).tipo() == Armazem.Tipo.HASH);
        verificar("nada gravado após recusa", a.inventario().isEmpty() && a.usados() == 0);
        Armazem.Resposta r = a.store(id, hdr, bin);
        verificar("STORE válido dá ACK com o SHA-256", r.tipo() == Armazem.Tipo.ACK && r.sha256().equals(id));
        verificar("ficheiros no nome final", Files.exists(pasta.resolve(id + ".bin"))
                && Files.exists(pasta.resolve(id + ".hdr")));
        verificar("usados atualizado", a.usados() == bin.length);
        verificar("repetido responde sem reescrever", a.store(id, hdr, bin).tipo() == Armazem.Tipo.JA_EXISTIA);

        byte[] outro = "mais bytes".getBytes(StandardCharsets.UTF_8);
        verificar("acima da quota dá QUOTA",
                a.store(Armazem.sha256Hex(outro), hdr, outro).tipo() == Armazem.Tipo.QUOTA);
        verificar("inventário", a.inventario().equals(List.of(id)));
        verificar("usados recalculado no arranque", new Armazem(pasta, 20).usados() == bin.length);
        try (var nomes = Files.list(pasta)) {
            verificar("sem temporários", nomes.allMatch(p -> !p.getFileName().toString().endsWith(".tmp")));
        }

        KeyPair par = Chaves.carregarOuCriar(pasta);
        KeyPair lido = Chaves.carregarOuCriar(pasta);
        verificar("par Ed25519 persistente", Chaves.publicaB64(par).equals(Chaves.publicaB64(lido)));
        String assinatura = Chaves.assinar(lido.getPrivate(), "r1", "bm9uY2U=");
        Signature v = Signature.getInstance("Ed25519");
        v.initVerify(par.getPublic());
        v.update("tpf-registo|r1|bm9uY2U=".getBytes(StandardCharsets.UTF_8));
        verificar("assina prefixo|id|nonce", v.verify(Base64.getDecoder().decode(assinatura)));

        e204();

        System.out.println();
        System.out.println(total + " verificações, " + falhas + " falhas.");
        System.exit(falhas > 0 ? 1 : 0);
    }

    /** FETCH, DELETE, POSSE? e manifesto (E2-04). */
    static void e204() throws Exception {
        Path pasta = Files.createTempDirectory("tpf-armazem-e204");
        byte[] bin = new byte[3000];
        new java.util.Random(7).nextBytes(bin);
        byte[] hdr = "1;c2Fs;bm9uY2U=\n".getBytes(StandardCharsets.US_ASCII);
        String id = Armazem.sha256Hex(bin);
        Armazem a = new Armazem(pasta, 10_000);
        a.store(id, hdr, bin);
        verificar("quota.txt gravado", Files.readString(pasta.resolve("quota.txt")).strip().equals("10000"));

        Armazem.Lido lido = a.ler(id);
        verificar("ler devolve os ficheiros tal como estão", lido != null
                && java.util.Arrays.equals(lido.bin(), bin) && java.util.Arrays.equals(lido.hdr(), hdr));
        verificar("ler de chunk inexistente dá null", a.ler("0".repeat(64)) == null && a.ler("../x") == null);
        Files.write(pasta.resolve(id + ".bin"), new byte[3000]);
        verificar("ler não verifica nem corrige", a.ler(id).bin()[0] == 0 && a.ler(id).bin().length == 3000);
        Files.write(pasta.resolve(id + ".bin"), bin);

        byte[] parte = a.lerIntervalo(id, 100, 1024);
        verificar("lerIntervalo devolve o intervalo", parte != null
                && java.util.Arrays.equals(parte, java.util.Arrays.copyOfRange(bin, 100, 1124)));
        verificar("intervalo fora do ficheiro dá null", a.lerIntervalo(id, 2500, 1024) == null
                && a.lerIntervalo(id, -1, 10) == null && a.lerIntervalo("0".repeat(64), 0, 10) == null);

        long usados = a.usados();
        verificar("apagar remove .bin e .hdr", a.apagar(id) && !Files.exists(pasta.resolve(id + ".bin"))
                && !Files.exists(pasta.resolve(id + ".hdr")));
        verificar("apagar liberta o espaço", a.usados() == usados - 3000 && a.inventario().isEmpty());
        verificar("apagar o que não existe dá false", !a.apagar(id) && !a.apagar("../x"));

        byte[] dados = "manifesto cifrado".getBytes(StandardCharsets.UTF_8);
        byte[] b = new byte[]{1, 2};
        Wire.Manifesto m3 = new Wire.Manifesto(3, Armazem.sha256Hex(dados), 1, b, b, dados);
        verificar("sem manifesto no início", a.manifesto() == null && a.versaoManifesto() == 0);
        verificar("manifesto v3 guardado", a.guardarManifesto(m3) && a.versaoManifesto() == 3);
        verificar("v3 repetido é ignorado", !a.guardarManifesto(m3));
        verificar("v2 (inferior) é ignorado", !a.guardarManifesto(
                new Wire.Manifesto(2, Armazem.sha256Hex(dados), 1, b, b, dados)) && a.versaoManifesto() == 3);
        boolean recusou = false;
        try {
            a.guardarManifesto(new Wire.Manifesto(9, "0".repeat(64), 1, b, b, dados));
        } catch (IllegalArgumentException erro) {
            recusou = true;
        }
        verificar("manifesto com hash errado é recusado", recusou && a.versaoManifesto() == 3);
        verificar("MANIFESTO? devolve o guardado", a.manifesto().versao() == 3);
        verificar("a versão sobrevive ao reinício", new Armazem(pasta, 10_000).versaoManifesto() == 3);
        Files.writeString(pasta.resolve("manifesto.bin"), "lixo");
        verificar("manifesto.bin ilegível vale como ausente", new Armazem(pasta, 10_000).versaoManifesto() == 0);
    }

    static void verificar(String nome, boolean ok) {
        total++;
        if (!ok) {
            falhas++;
        }
        System.out.println((ok ? "  OK   " : "  FALHA ") + nome);
    }
}
