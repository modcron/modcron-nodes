// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeError;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.interfaces.EdECPrivateKey;
import java.security.interfaces.RSAPrivateCrtKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.EdECPrivateKeySpec;
import java.security.spec.NamedParameterSpec;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.RSAPrivateCrtKeySpec;
import java.security.spec.RSAPublicKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Signing keys from the JDK alone: Ed25519 and RSA, generated, read from PEM (PKCS#8, PKCS#1,
 * X.509) or OpenSSH (an unencrypted private key file, a public key line), and written as PEM and
 * as an OpenSSH public key line. Refusals are fixed sentences that never quote a private key.
 */
final class SigningKeys {
  private SigningKeys() {}

  static final String ED25519 = "ed25519";
  static final String RSA = "rsa";
  static final int RSA_BITS = 3072;

  /** A key pair and what it is. */
  record Pair(String algorithm, PrivateKey privateKey, PublicKey publicKey) {
    @Override
    public String toString() {
      return "Pair[" + algorithm + ", private key hidden]";
    }
  }

  /** The X.509 prefix of an Ed25519 public key: the 32 raw bytes follow it. */
  private static final byte[] ED25519_SPKI = HexBytes.of("302a300506032b6570032100");

  /** A new key pair: Ed25519, or RSA of 3072 bits. */
  static Pair generate(String algorithm) {
    try {
      if (RSA.equals(algorithm)) {
        KeyPairGenerator g = KeyPairGenerator.getInstance("RSA");
        g.initialize(RSA_BITS);
        KeyPair p = g.generateKeyPair();
        return new Pair(RSA, p.getPrivate(), p.getPublic());
      }
      KeyPair p = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
      return new Pair(ED25519, p.getPrivate(), p.getPublic());
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("This Java cannot make " + algorithm + " keys", e);
    }
  }

  /** The private key as PKCS#8 PEM, as it is kept. */
  static String privatePem(PrivateKey key) {
    return pem("PRIVATE KEY", key.getEncoded());
  }

  static String publicPem(PublicKey key) {
    return pem("PUBLIC KEY", key.getEncoded());
  }

  private static String pem(String label, byte[] der) {
    return "-----BEGIN "
        + label
        + "-----\n"
        + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der)
        + "\n-----END "
        + label
        + "-----\n";
  }

  /** The OpenSSH public key line: {@code ssh-ed25519 AAAA… comment}. */
  static String openSshPublic(PublicKey key, String comment) {
    byte[] blob = sshBlob(key);
    String line = sshName(key) + " " + Base64.getEncoder().encodeToString(blob);
    return comment == null || comment.isBlank() ? line : line + " " + comment.strip().replaceAll("\\s+", "-");
  }

  static String sshName(PublicKey key) {
    return key instanceof RSAPublicKey ? "ssh-rsa" : "ssh-ed25519";
  }

  /** The bits of an RSA key's modulus; 0 for any other key. */
  static int rsaBits(PublicKey key) {
    return key instanceof RSAPublicKey r ? r.getModulus().bitLength() : 0;
  }

  static String algorithmOf(PublicKey key) {
    return key instanceof RSAPublicKey ? RSA : ED25519;
  }

  /** The SSH wire form of a public key (RFC 4253 section 6.6, RFC 8709). */
  static byte[] sshBlob(PublicKey key) {
    Ssh.Writer w = new Ssh.Writer();
    if (key instanceof RSAPublicKey r) {
      w.string("ssh-rsa").mpint(r.getPublicExponent()).mpint(r.getModulus());
    } else {
      w.string("ssh-ed25519").string(rawEd25519(key));
    }
    return w.bytes();
  }

  /** The 32 bytes of an Ed25519 public key. */
  static byte[] rawEd25519(PublicKey key) {
    byte[] enc = key.getEncoded();
    return Arrays.copyOfRange(enc, enc.length - 32, enc.length);
  }

  static PublicKey ed25519Public(byte[] raw) throws GeneralSecurityException {
    byte[] spki = Arrays.copyOf(ED25519_SPKI, ED25519_SPKI.length + 32);
    System.arraycopy(raw, 0, spki, ED25519_SPKI.length, 32);
    return KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(spki));
  }

  /** The Ed25519 key pair of a 32-byte seed (the public key computed by the JDK from it). */
  static Pair ed25519FromSeed(byte[] seed) throws GeneralSecurityException {
    KeyPairGenerator g = KeyPairGenerator.getInstance("Ed25519");
    // the generator draws the seed from its random source: a source that gives exactly this seed
    // makes the pair whose private key is this one, and so its public key
    g.initialize(NamedParameterSpec.ED25519, new SeedRandom(seed));
    KeyPair p = g.generateKeyPair();
    PrivateKey priv = KeyFactory.getInstance("Ed25519").generatePrivate(new EdECPrivateKeySpec(NamedParameterSpec.ED25519, seed.clone()));
    return new Pair(ED25519, priv, p.getPublic());
  }

  /** A random source that gives one seed, once. */
  private static final class SeedRandom extends SecureRandom {
    private static final long serialVersionUID = 1L;
    private final byte[] seed;

    SeedRandom(byte[] seed) {
      this.seed = seed.clone();
    }

    @Override
    public void nextBytes(byte[] bytes) {
      if (bytes.length != seed.length) throw new IllegalStateException("unexpected draw");
      System.arraycopy(seed, 0, bytes, 0, bytes.length);
    }
  }

  // ------------------------------------------------------------------ reading

  private static final Pattern BLOCK =
      Pattern.compile("-----BEGIN ([A-Z0-9 ]+)-----\\s*([A-Za-z0-9+/=\\s]*?)\\s*-----END \\1-----", Pattern.DOTALL);

  /** A private key from PEM or an OpenSSH private key file, with its public key. */
  static Pair readPrivate(String text, String what) throws NodeError {
    Matcher m = BLOCK.matcher(text == null ? "" : text.strip());
    if (!m.find()) throw new NodeError(what + " is not a PEM or OpenSSH private key (no -----BEGIN … KEY----- block).");
    String label = m.group(1);
    byte[] der;
    try {
      der = Base64.getMimeDecoder().decode(m.group(2));
    } catch (IllegalArgumentException e) {
      throw new NodeError(what + " is not valid base64 inside its PEM block.");
    }
    try {
      switch (label) {
        case "OPENSSH PRIVATE KEY" -> {
          return openSshPrivate(der, what);
        }
        case "PRIVATE KEY" -> {
          try {
            PrivateKey k = KeyFactory.getInstance("Ed25519").generatePrivate(new PKCS8EncodedKeySpec(der));
            byte[] seed = ((EdECPrivateKey) k).getBytes().orElseThrow();
            return ed25519FromSeed(seed);
          } catch (GeneralSecurityException | ClassCastException e) {
            PrivateKey k = KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(der));
            return rsaPair(k);
          }
        }
        case "RSA PRIVATE KEY" -> {
          return rsaPair(Pem.privateKey(text));
        }
        case "ENCRYPTED PRIVATE KEY" ->
            throw new NodeError(what + " is encrypted with a passphrase: give it without one (openssl pkcs8 -nocrypt, or ssh-keygen -p -N '').");
        default -> throw new NodeError(what + " is a " + label + ", not an Ed25519 or RSA private key.");
      }
    } catch (GeneralSecurityException | IllegalArgumentException e) {
      throw new NodeError(what + " is not a valid Ed25519 or RSA private key.");
    }
  }

  private static Pair rsaPair(PrivateKey k) throws GeneralSecurityException, NodeError {
    if (!(k instanceof RSAPrivateCrtKey c)) throw new NodeError("The RSA private key has no public part.");
    PublicKey pub = KeyFactory.getInstance("RSA").generatePublic(new RSAPublicKeySpec(c.getModulus(), c.getPublicExponent()));
    return new Pair(RSA, k, pub);
  }

  /** An unencrypted openssh-key-v1 file (PROTOCOL.key in OpenSSH). */
  private static Pair openSshPrivate(byte[] file, String what) throws NodeError, GeneralSecurityException {
    byte[] magic = "openssh-key-v1\0".getBytes(StandardCharsets.US_ASCII);
    if (file.length < magic.length || !Arrays.equals(Arrays.copyOf(file, magic.length), magic))
      throw new NodeError(what + " is not an OpenSSH private key file.");
    try {
      Ssh.Reader r = new Ssh.Reader(Arrays.copyOfRange(file, magic.length, file.length));
      String cipher = r.text();
      String kdf = r.text();
      r.bytes(); // kdf options
      if (!cipher.equals("none") || !kdf.equals("none"))
        throw new NodeError(what + " is encrypted with a passphrase: give it without one (ssh-keygen -p -N '').");
      if (r.uint32() != 1) throw new NodeError(what + " holds more than one key: give one.");
      r.bytes(); // the public key, also in the private part
      Ssh.Reader p = new Ssh.Reader(r.bytes());
      if (p.uint32() != p.uint32()) throw new NodeError(what + " is not a valid OpenSSH private key (its check numbers differ).");
      String type = p.text();
      switch (type) {
        case "ssh-ed25519" -> {
          p.bytes(); // public
          byte[] both = p.bytes(); // seed, then public
          if (both.length != 64) throw new NodeError(what + " is not a valid Ed25519 key.");
          return ed25519FromSeed(Arrays.copyOf(both, 32));
        }
        case "ssh-rsa" -> {
          BigInteger n = p.mpint(), e = p.mpint(), d = p.mpint(), iqmp = p.mpint(), pp = p.mpint(), q = p.mpint();
          KeyFactory kf = KeyFactory.getInstance("RSA");
          PrivateKey k =
              kf.generatePrivate(
                  new RSAPrivateCrtKeySpec(
                      n, e, d, pp, q, d.mod(pp.subtract(BigInteger.ONE)), d.mod(q.subtract(BigInteger.ONE)), iqmp));
          return new Pair(RSA, k, kf.generatePublic(new RSAPublicKeySpec(n, e)));
        }
        default -> throw new NodeError(what + " is a " + Unpacking.shown(type) + " key, not Ed25519 or RSA.");
      }
    } catch (IOException e) {
      throw new NodeError(what + " is not a valid OpenSSH private key (it ends too soon).");
    }
  }

  /** A public key: an OpenSSH line ({@code ssh-ed25519 AAAA…}, {@code ssh-rsa AAAA…}) or PEM. */
  static PublicKey readPublic(String text, String what) throws NodeError {
    String t = text == null ? "" : text.strip();
    if (t.startsWith("ssh-ed25519 ") || t.startsWith("ssh-rsa ")) {
      String[] parts = t.split("\\s+");
      byte[] blob;
      try {
        blob = Base64.getDecoder().decode(parts[1]);
      } catch (IllegalArgumentException e) {
        throw new NodeError(what + " is not a valid OpenSSH public key: its key is not base64.");
      }
      PublicKey k = fromSshBlob(blob, what);
      if (!sshName(k).equals(parts[0])) throw new NodeError(what + " is not a valid OpenSSH public key: its type and its key differ.");
      return k;
    }
    Matcher m = BLOCK.matcher(t);
    if (!m.find())
      throw new NodeError(what + " is not a public key: give an OpenSSH line (ssh-ed25519 AAAA…, ssh-rsa AAAA…) or a PEM PUBLIC KEY.");
    if (m.group(1).contains("PRIVATE")) throw new NodeError(what + " is a private key: give the public key.");
    try {
      if (m.group(1).equals("RSA PUBLIC KEY")) return Pem.publicKey(t);
      byte[] der = Base64.getMimeDecoder().decode(m.group(2));
      for (String alg : new String[] {"Ed25519", "RSA"}) {
        try {
          return KeyFactory.getInstance(alg).generatePublic(new X509EncodedKeySpec(der));
        } catch (GeneralSecurityException e) {
          // the other
        }
      }
    } catch (IllegalArgumentException e) {
      // said below
    }
    throw new NodeError(what + " is not a valid Ed25519 or RSA public key.");
  }

  static PublicKey fromSshBlob(byte[] blob, String what) throws NodeError {
    try {
      Ssh.Reader r = new Ssh.Reader(blob);
      String type = r.text();
      PublicKey k;
      if (type.equals("ssh-ed25519")) {
        byte[] raw = r.bytes();
        if (raw.length != 32) throw new NodeError(what + " is not a valid Ed25519 key.");
        k = ed25519Public(raw);
      } else if (type.equals("ssh-rsa")) {
        BigInteger e = r.mpint(), n = r.mpint();
        k = KeyFactory.getInstance("RSA").generatePublic(new RSAPublicKeySpec(n, e));
      } else {
        throw new NodeError(what + " is a " + Unpacking.shown(type) + " key, not Ed25519 or RSA.");
      }
      if (r.remaining() != 0) throw new NodeError(what + " has bytes after its key.");
      return k;
    } catch (IOException e) {
      throw new NodeError(what + " is not a valid SSH public key (it ends too soon).");
    } catch (GeneralSecurityException e) {
      throw new NodeError(what + " is not a valid SSH public key.");
    }
  }

  /** Hex in source, for constants. */
  static final class HexBytes {
    private HexBytes() {}

    static byte[] of(String hex) {
      return java.util.HexFormat.of().parseHex(hex);
    }
  }

  /** The SSH wire encoding (RFC 4251 section 5): what sshsig and OpenSSH keys are made of. */
  static final class Ssh {
    private Ssh() {}

    static final class Writer {
      private final ByteArrayOutputStream out = new ByteArrayOutputStream();

      Writer raw(byte[] b) {
        out.writeBytes(b);
        return this;
      }

      Writer uint32(long v) {
        out.write((int) (v >>> 24));
        out.write((int) (v >>> 16));
        out.write((int) (v >>> 8));
        out.write((int) v);
        return this;
      }

      Writer string(byte[] b) {
        uint32(b.length);
        out.writeBytes(b);
        return this;
      }

      Writer string(String s) {
        return string(s.getBytes(StandardCharsets.UTF_8));
      }

      Writer mpint(BigInteger v) {
        return string(v.signum() == 0 ? new byte[0] : v.toByteArray());
      }

      byte[] bytes() {
        return out.toByteArray();
      }
    }

    static final class Reader {
      private final DataInputStream in;
      private final byte[] all;
      private int at;

      Reader(byte[] b) {
        this.all = b;
        this.in = new DataInputStream(new java.io.ByteArrayInputStream(b));
      }

      long uint32() throws IOException {
        at += 4;
        return in.readInt() & 0xffffffffL;
      }

      byte[] bytes() throws IOException {
        long n = uint32();
        if (n > all.length - at) throw new java.io.EOFException();
        byte[] b = new byte[(int) n];
        in.readFully(b);
        at += (int) n;
        return b;
      }

      String text() throws IOException {
        return new String(bytes(), StandardCharsets.UTF_8);
      }

      BigInteger mpint() throws IOException {
        byte[] b = bytes();
        return b.length == 0 ? BigInteger.ZERO : new BigInteger(b);
      }

      byte[] rawBytes(int n) throws IOException {
        byte[] b = new byte[n];
        in.readFully(b);
        at += n;
        return b;
      }

      int remaining() {
        return all.length - at;
      }
    }
  }
}
