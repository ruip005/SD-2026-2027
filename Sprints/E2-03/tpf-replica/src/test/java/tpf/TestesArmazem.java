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

        System.out.println();
        System.out.println(total + " verificações, " + falhas + " falhas.");
        System.exit(falhas > 0 ? 1 : 0);
    }

    static void verificar(String nome, boolean ok) {
        total++;
        if (!ok) {
            falhas++;
        }
        System.out.println((ok ? "  OK   " : "  FALHA ") + nome);
    }
}
