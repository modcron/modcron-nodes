// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeError;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.SignatureException;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PSSParameterSpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Detached signatures: raw (Ed25519, or RSA-PSS with SHA-256, as base64) and SSH signatures
 * (OpenSSH's PROTOCOL.sshsig, armored, so {@code ssh-keygen -Y verify} checks them; with an RSA key
 * they use rsa-sha2-512, PKCS#1 v1.5, as ssh-keygen does). A signature that does not match is a
 * verdict, {@link Verdict}; one that cannot be read is a {@link NodeError} in words.
 */
final class Signatures {
  private Signatures() {}

  static final String SSH_BEGIN = "-----BEGIN SSH SIGNATURE-----";
  static final String SSH_END = "-----END SSH SIGNATURE-----";
  private static final byte[] MAGIC = "SSHSIG".getBytes(StandardCharsets.US_ASCII);

  /** What verify says: valid or not, and why, in words. */
  record Verdict(boolean valid, String reason) {}

  static final String MATCHES = "the signature matches the data and the key";
  static final String NO_MATCH = "the signature does not match the data, or was made with another key";

  /**
   * What is signed or checked, written a piece at a time (a large text is turned into UTF-8 as it
   * goes, with no copy of it): an array is written whole, in one piece.
   */
  interface Data {
    void writeTo(java.io.OutputStream out) throws IOException;

    static Data of(byte[] bytes) {
      return out -> out.write(bytes);
    }
  }

  /** Writes to a signature, as it signs or checks. */
  private static void update(Signature s, Data data) throws SignatureException {
    try {
      data.writeTo(
          new java.io.OutputStream() {
            @Override
            public void write(int b) throws IOException {
              write(new byte[] {(byte) b}, 0, 1);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
              try {
                s.update(b, off, len);
              } catch (SignatureException e) {
                throw new IOException(e);
              }
            }
          });
    } catch (IOException e) {
      if (e.getCause() instanceof SignatureException se) throw se;
      throw new java.io.UncheckedIOException(e);
    }
  }

  // ------------------------------------------------------------------ raw

  private static Signature raw(String algorithm) throws GeneralSecurityException {
    if (SigningKeys.RSA.equals(algorithm)) {
      Signature s = Signature.getInstance("RSASSA-PSS");
      s.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
      return s;
    }
    return Signature.getInstance("Ed25519");
  }

  static String signRaw(SigningKeys.Pair key, byte[] data) {
    return signRaw(key, Data.of(data));
  }

  static String signRaw(SigningKeys.Pair key, Data data) {
    try {
      Signature s = raw(key.algorithm());
      s.initSign(key.privateKey());
      update(s, data);
      return Base64.getEncoder().encodeToString(s.sign());
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("This Java cannot sign with " + key.algorithm(), e);
    }
  }

  static Verdict verifyRaw(PublicKey key, byte[] data, String signature) throws NodeError {
    return verifyRaw(key, Data.of(data), signature);
  }

  static Verdict verifyRaw(PublicKey key, Data data, String signature) throws NodeError {
    byte[] sig;
    try {
      sig = Base64.getMimeDecoder().decode(signature.strip());
      if (!Base64.getEncoder().encodeToString(sig).equals(signature.strip().replaceAll("\\s+", "")))
        throw new IllegalArgumentException("not canonical");
    } catch (IllegalArgumentException e) {
      throw new NodeError("The signature is not base64. A raw signature is the base64 of its bytes; an SSH signature starts with " + SSH_BEGIN + ".");
    }
    String algorithm = SigningKeys.algorithmOf(key);
    if (algorithm.equals(SigningKeys.ED25519) && sig.length != 64)
      throw new NodeError("The signature is " + sig.length + " bytes long; an Ed25519 signature is 64 bytes.");
    try {
      Signature s = raw(algorithm);
      s.initVerify(key);
      update(s, data);
      return s.verify(sig) ? new Verdict(true, MATCHES) : new Verdict(false, NO_MATCH);
    } catch (SignatureException e) {
      return new Verdict(false, NO_MATCH);
    } catch (GeneralSecurityException e) {
      throw new NodeError("The key cannot check this signature: " + Why.of(e) + ".");
    }
  }

  // ------------------------------------------------------------------ SSH (sshsig)

  /** What the key signs: the sshsig preamble, namespace, hash algorithm and the data's hash. */
  private static byte[] toSign(String namespace, String hash, byte[] digest) {
    return new SigningKeys.Ssh.Writer().raw(MAGIC).string(namespace).string("").string(hash).string(digest).bytes();
  }

  private static byte[] digest(String hash, Data data) {
    MessageDigest d;
    try {
      d = MessageDigest.getInstance(hash.equals("sha256") ? "SHA-256" : "SHA-512");
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
    try {
      data.writeTo(
          new java.io.OutputStream() {
            @Override
            public void write(int b) {
              d.update((byte) b);
            }

            @Override
            public void write(byte[] b, int off, int len) {
              d.update(b, off, len);
            }
          });
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    return d.digest();
  }

  static String signSsh(SigningKeys.Pair key, String namespace, byte[] data) {
    return signSsh(key, namespace, Data.of(data));
  }

  static String signSsh(SigningKeys.Pair key, String namespace, Data data) {
    String hash = "sha512";
    byte[] signed = toSign(namespace, hash, digest(hash, data));
    boolean rsa = SigningKeys.RSA.equals(key.algorithm());
    String sigAlg = rsa ? "rsa-sha2-512" : "ssh-ed25519";
    byte[] sig;
    try {
      Signature s = Signature.getInstance(rsa ? "SHA512withRSA" : "Ed25519");
      s.initSign(key.privateKey());
      s.update(signed);
      sig = s.sign();
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("This Java cannot sign with " + key.algorithm(), e);
    }
    byte[] blob =
        new SigningKeys.Ssh.Writer()
            .raw(MAGIC)
            .uint32(1)
            .string(SigningKeys.sshBlob(key.publicKey()))
            .string(namespace)
            .string("")
            .string(hash)
            .string(new SigningKeys.Ssh.Writer().string(sigAlg).string(sig).bytes())
            .bytes();
    return SSH_BEGIN + "\n" + Base64.getMimeEncoder(70, new byte[] {'\n'}).encodeToString(blob) + "\n" + SSH_END + "\n";
  }

  private static final Pattern SSH_ARMOR =
      Pattern.compile("^\\s*" + SSH_BEGIN + "\\s*([A-Za-z0-9+/=\\s]*?)\\s*" + SSH_END + "\\s*$");

  static boolean isSsh(String signature) {
    return signature.strip().startsWith(SSH_BEGIN);
  }

  static Verdict verifySsh(PublicKey key, byte[] data, String signature, String namespace) throws NodeError {
    return verifySsh(key, Data.of(data), signature, namespace);
  }

  static Verdict verifySsh(PublicKey key, Data data, String signature, String namespace) throws NodeError {
    Matcher m = SSH_ARMOR.matcher(signature);
    if (!m.matches()) throw new NodeError("The SSH signature is not valid: it is not one " + SSH_BEGIN + " block.");
    byte[] blob;
    try {
      blob = Base64.getMimeDecoder().decode(m.group(1));
    } catch (IllegalArgumentException e) {
      throw new NodeError("The SSH signature is not valid: its body is not base64.");
    }
    try {
      if (blob.length < MAGIC.length || !Arrays.equals(Arrays.copyOf(blob, MAGIC.length), MAGIC))
        throw new NodeError("The SSH signature is not valid: it does not start with SSHSIG.");
      SigningKeys.Ssh.Reader r = new SigningKeys.Ssh.Reader(Arrays.copyOfRange(blob, MAGIC.length, blob.length));
      long version = r.uint32();
      if (version != 1) throw new NodeError("The SSH signature is of version " + version + "; this node reads version 1.");
      PublicKey signer = SigningKeys.fromSshBlob(r.bytes(), "The key in the SSH signature");
      String ns = r.text();
      r.bytes(); // reserved
      String hash = r.text();
      SigningKeys.Ssh.Reader s = new SigningKeys.Ssh.Reader(r.bytes());
      String sigAlg = s.text();
      byte[] sig = s.bytes();
      if (!hash.equals("sha256") && !hash.equals("sha512"))
        throw new NodeError("The SSH signature uses the hash " + Unpacking.shown(hash) + "; sshsig allows sha256 and sha512.");
      if (!Arrays.equals(SigningKeys.sshBlob(signer), SigningKeys.sshBlob(key)))
        return new Verdict(false, "the signature was made with another key (" + SigningKeys.openSshPublic(signer, null) + ")");
      if (!ns.equals(namespace))
        return new Verdict(false, "the signature is for the namespace '" + Unpacking.shown(ns) + "', not '" + Unpacking.shown(namespace) + "'");
      String jdk =
          switch (sigAlg) {
            case "ssh-ed25519" -> "Ed25519";
            case "rsa-sha2-512" -> "SHA512withRSA";
            case "rsa-sha2-256" -> "SHA256withRSA";
            default -> null;
          };
      if (jdk == null || !SigningKeys.sshName(key).equals(sigAlg.startsWith("rsa-") ? "ssh-rsa" : sigAlg))
        return new Verdict(false, "the signature uses " + Unpacking.shown(sigAlg) + ", which is not accepted for this key");
      Signature v = Signature.getInstance(jdk);
      v.initVerify(key);
      v.update(toSign(ns, hash, digest(hash, data)));
      try {
        return v.verify(sig) ? new Verdict(true, MATCHES) : new Verdict(false, NO_MATCH);
      } catch (SignatureException e) {
        return new Verdict(false, NO_MATCH);
      }
    } catch (IOException e) {
      throw new NodeError("The SSH signature is not valid: it ends too soon.");
    } catch (GeneralSecurityException e) {
      throw new NodeError("The key cannot check this signature: " + Why.of(e) + ".");
    }
  }
}
