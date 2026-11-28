package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;

/**
 * Par Ed25519 da réplica: privada em PKCS#8 ({@code chave.pk8}) e pública em X.509 ({@code chave.pub}),
 * só com acesso para o dono. Só classes do JDK.
 */
final class Chaves {
    private Chaves() {
    }

    static KeyPair carregarOuCriar(Path pasta) throws IOException, GeneralSecurityException {
        Path privada = pasta.resolve("chave.pk8");
        Path publica = pasta.resolve("chave.pub");
        if (Files.notExists(privada) || Files.notExists(publica)) {
            KeyPair par = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            gravarPrivado(publica, par.getPublic().getEncoded());
            gravarPrivado(privada, par.getPrivate().getEncoded());
            return par;
        }
        KeyFactory fabrica = KeyFactory.getInstance("Ed25519");
        PublicKey pub = fabrica.generatePublic(new java.security.spec.X509EncodedKeySpec(Files.readAllBytes(publica)));
        PrivateKey priv = fabrica.generatePrivate(
                new java.security.spec.PKCS8EncodedKeySpec(Files.readAllBytes(privada)));
        return new KeyPair(pub, priv);
    }

    static String publicaB64(KeyPair par) {
        return Base64.getEncoder().encodeToString(par.getPublic().getEncoded());
    }

    /** Assina {@code "tpf-registo|" + id + "|" + nonceB64} em UTF-8. */
    static String assinar(PrivateKey chave, String id, String nonceB64) throws GeneralSecurityException {
        Signature assinador = Signature.getInstance("Ed25519");
        assinador.initSign(chave);
        assinador.update((Wire.PREFIXO_PROVA + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(assinador.sign());
    }

    private static void gravarPrivado(Path destino, byte[] dados) throws IOException {
        Path pasta = destino.toAbsolutePath().getParent();
        boolean posix = Files.getFileAttributeView(pasta, PosixFileAttributeView.class) != null;
        Path temporario = posix
                ? Files.createTempFile(pasta, ".chave-", ".tmp",
                        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))
                : Files.createTempFile(pasta, ".chave-", ".tmp");
        try {
            if (!posix) {
                restringirAcl(temporario);
            }
            try (FileChannel canal = FileChannel.open(temporario, StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(dados);
                while (buffer.hasRemaining()) {
                    canal.write(buffer);
                }
                canal.force(true);
            }
            Files.move(temporario, destino, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(temporario);
        }
    }

    private static void restringirAcl(Path ficheiro) throws IOException {
        AclFileAttributeView acl = Files.getFileAttributeView(ficheiro, AclFileAttributeView.class);
        if (acl == null) {
            throw new IOException("O sistema de ficheiros não suporta permissões privadas para as chaves");
        }
        var dono = acl.getOwner();
        acl.setAcl(List.of(AclEntry.newBuilder().setType(AclEntryType.ALLOW).setPrincipal(dono)
                .setPermissions(EnumSet.allOf(AclEntryPermission.class)).build()));
    }
}
