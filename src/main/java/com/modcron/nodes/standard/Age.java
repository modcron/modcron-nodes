// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeError;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.interfaces.XECPrivateKey;
import java.security.interfaces.XECPublicKey;
import java.security.spec.NamedParameterSpec;
import java.security.spec.XECPrivateKeySpec;
import java.security.spec.XECPublicKeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.KeyAgreement;
import javax.crypto.Mac;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * The age file format, version 1 (age-encryption.org/v1), from JDK primitives only: X25519 and
 * scrypt recipients, the header and its HMAC, the STREAM payload of 64 KiB ChaCha20-Poly1305
 * chunks, and the ASCII armor. Encryption and decryption work as streams, holding one chunk.
 *
 * <p>Decryption releases a chunk only once its tag has checked, and fails with {@link Failed} (an
 * {@link IOException}, so it passes through stream copies) in words: a stream that ends before
 * its last chunk is never ended cleanly.
 */
final class Age {
  private Age() {}

  static final String INTRO = "age-encryption.org/v1";
  static final String ARMOR_BEGIN = "-----BEGIN AGE ENCRYPTED FILE-----";
  static final String ARMOR_END = "-----END AGE ENCRYPTED FILE-----";
  static final int CHUNK = 64 * 1024;
  static final int TAG = 16;
  static final int FILE_KEY = 16;
  /** The largest header read: thousands of recipients. */
  static final int MAX_HEADER = 256 * 1024;

  static final String PUBLIC_HRP = "age";
  static final String SECRET_HRP = "age-secret-key-";

  private static final SecureRandom RANDOM = new SecureRandom();
  private static final Base64.Encoder RAW = Base64.getEncoder().withoutPadding();

  // ------------------------------------------------------------------ failures

  /** Why decryption failed; each has its words. */
  enum Kind {
    /** Not age data at all. */
    NOT_AGE,
    /** A header that age does not accept, or a key or option that does not fit it. */
    HEADER,
    /** Wrong key or passphrase: no stanza opens with what was given. */
    NO_MATCH,
    /** Something was changed: a header, a chunk or the armor. */
    CHANGED,
    /** The data ends before its last chunk. */
    CUT_SHORT,
    /** The scrypt work factor is past the setting. */
    WORK_FACTOR
  }

  /** A decryption that failed, in words; an IOException, so stream copies pass it on. */
  static final class Failed extends IOException {
    private static final long serialVersionUID = 1L;
    final Kind kind;

    Failed(Kind kind, String words) {
      super(words);
      this.kind = kind;
    }
  }

  static final String WORDS_NO_MATCH =
      "This was encrypted for another key: none of the keys or passphrases given opens it.";
  static final String WORDS_CHANGED = "The data was changed or cut short: ";

  private static Failed changed(String what) {
    return new Failed(Kind.CHANGED, WORDS_CHANGED + what + ".");
  }

  private static Failed header(String what) {
    return new Failed(Kind.HEADER, "The age header is not valid: " + what + ".");
  }

  // ------------------------------------------------------------------ keys

  /** Working memory for scrypt, asked for before it runs and given back after. */
  interface Memory {
    AutoCloseable reserve(long bytes) throws NodeError;
  }

  /** Who a file is encrypted to. */
  sealed interface Recipient permits X25519Recipient, ScryptRecipient {}

  /** An X25519 public key (an {@code age1…} key), as its 32 bytes. */
  record X25519Recipient(byte[] publicKey) implements Recipient {}

  /** A passphrase, with the scrypt work factor as log2 of N. */
  record ScryptRecipient(byte[] passphrase, int logN, Memory memory) implements Recipient {
    @Override
    public String toString() {
      return "ScryptRecipient[logN=" + logN + "]";
    }
  }

  /** What opens a file. */
  sealed interface Identity permits X25519Identity, ScryptIdentity {}

  /** An X25519 secret key (an {@code AGE-SECRET-KEY-1…} key), as its 32 bytes. */
  record X25519Identity(byte[] secretKey) implements Identity {
    @Override
    public String toString() {
      return "X25519Identity[hidden]";
    }
  }

  /** A passphrase, and the highest work factor (log2 of N) accepted. */
  record ScryptIdentity(byte[] passphrase, int maxLogN, Memory memory) implements Identity {
    @Override
    public String toString() {
      return "ScryptIdentity[maxLogN=" + maxLogN + "]";
    }
  }

  /** A new X25519 secret key, as {@code AGE-SECRET-KEY-1…}. */
  static String newSecretKey() {
    byte[] k = new byte[32];
    RANDOM.nextBytes(k);
    return secretKeyText(k);
  }

  static String secretKeyText(byte[] secret) {
    return Bech32.encode(SECRET_HRP, secret).toUpperCase(java.util.Locale.ROOT);
  }

  static String publicKeyText(byte[] publicKey) {
    return Bech32.encode(PUBLIC_HRP, publicKey);
  }

  /** The 32 bytes of an {@code age1…} public key; words when it is not one. */
  static byte[] parsePublicKey(String text) throws NodeError {
    String t = text.strip();
    try {
      Bech32.Decoded d = Bech32.decode(t);
      if (!d.hrp().equals(PUBLIC_HRP) || !t.startsWith("age1"))
        throw new NodeError("'" + shown(t) + "' is not an age public key: it does not start with age1.");
      if (d.data().length != 32)
        throw new NodeError("'" + shown(t) + "' is not an age public key: it is not 32 bytes long.");
      return d.data();
    } catch (Bech32.Invalid e) {
      throw new NodeError("'" + shown(t) + "' is not an age public key: " + e.getMessage() + ".");
    }
  }

  /** The 32 bytes of an {@code AGE-SECRET-KEY-1…} key; words that never show the key. */
  static byte[] parseSecretKey(String text, String what) throws NodeError {
    String t = text.strip();
    try {
      Bech32.Decoded d = Bech32.decode(t);
      if (!d.hrp().equals(SECRET_HRP) || !t.startsWith("AGE-SECRET-KEY-1"))
        throw new NodeError(what + " is not an age secret key: it does not start with AGE-SECRET-KEY-1.");
      if (d.data().length != 32)
        throw new NodeError(what + " is not an age secret key: it is not 32 bytes long.");
      return d.data();
    } catch (Bech32.Invalid e) {
      throw new NodeError(what + " is not an age secret key: " + e.getMessage() + ".");
    }
  }

  /** A key for words: cut, and without control characters. */
  private static String shown(String key) {
    return Unpacking.shown(key.length() > 80 ? key.substring(0, 80) + "…" : key);
  }

  /** The public key of an X25519 secret key: X25519(secret, 9). */
  static byte[] publicKey(byte[] secret) {
    byte[] base = new byte[32];
    base[0] = 9;
    try {
      return x25519(secret, base);
    } catch (InvalidKeyException e) {
      throw new IllegalStateException("The base point gave no public key", e);
    }
  }

  /** X25519(scalar, u), both little-endian 32 bytes; refuses an all-zero result. */
  static byte[] x25519(byte[] scalar, byte[] u) throws InvalidKeyException {
    try {
      KeyFactory kf = KeyFactory.getInstance("X25519");
      var priv = kf.generatePrivate(new XECPrivateKeySpec(NamedParameterSpec.X25519, scalar.clone()));
      byte[] le = u.clone();
      le[31] &= 0x7f; // RFC 7748: the top bit of u is ignored
      byte[] be = reverse(le);
      var pub = kf.generatePublic(new XECPublicKeySpec(NamedParameterSpec.X25519, new BigInteger(1, be)));
      KeyAgreement ka = KeyAgreement.getInstance("X25519");
      ka.init(priv);
      ka.doPhase(pub, true);
      byte[] shared = ka.generateSecret();
      if (MessageDigest.isEqual(shared, new byte[32])) throw new InvalidKeyException("all-zero shared secret");
      return shared;
    } catch (InvalidKeyException e) {
      throw e;
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("X25519 is missing from this Java", e);
    }
  }

  private static byte[] reverse(byte[] b) {
    byte[] r = new byte[b.length];
    for (int i = 0; i < b.length; i++) r[i] = b[b.length - 1 - i];
    return r;
  }

  // ------------------------------------------------------------------ primitives

  /** HKDF-SHA256 (RFC 5869), up to 32 bytes. */
  static byte[] hkdf(byte[] ikm, byte[] salt, String info, int length) {
    Mac extract = Scrypt.hmac(salt == null || salt.length == 0 ? new byte[32] : salt);
    byte[] prk = extract.doFinal(ikm);
    Mac expand = Scrypt.hmac(prk);
    expand.update(info.getBytes(StandardCharsets.US_ASCII));
    expand.update((byte) 1);
    return Arrays.copyOf(expand.doFinal(), length);
  }

  private static Cipher chacha(int mode, byte[] key, byte[] nonce) {
    try {
      Cipher c = Cipher.getInstance("ChaCha20-Poly1305");
      c.init(mode, new SecretKeySpec(key, "ChaCha20"), new IvParameterSpec(nonce));
      return c;
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("ChaCha20-Poly1305 is missing from this Java", e);
    }
  }

  static byte[] seal(byte[] key, byte[] nonce, byte[] plain) {
    try {
      return chacha(Cipher.ENCRYPT_MODE, key, nonce).doFinal(plain);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The plaintext, or null when the tag does not check. */
  static byte[] open(byte[] key, byte[] nonce, byte[] sealed, int off, int len) {
    try {
      return chacha(Cipher.DECRYPT_MODE, key, nonce).doFinal(sealed, off, len);
    } catch (AEADBadTagException e) {
      return null;
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  // ------------------------------------------------------------------ header

  /** One recipient stanza: its type, arguments and body. */
  record Stanza(String type, List<String> args, byte[] body) {}

  private static byte[] scryptKey(byte[] passphrase, byte[] salt, int logN, Memory memory) throws NodeError {
    byte[] label = "age-encryption.org/v1/scrypt".getBytes(StandardCharsets.US_ASCII);
    byte[] s = new byte[label.length + salt.length];
    System.arraycopy(label, 0, s, 0, label.length);
    System.arraycopy(salt, 0, s, label.length, salt.length);
    // a refusal (the server's Overloaded, unchecked) passes on as it is: its words are the server's
    AutoCloseable held = memory.reserve(Scrypt.memory(1L << logN, 8));
    try {
      return Scrypt.derive(passphrase, s, 1 << logN, 8, 1, 32);
    } finally {
      try {
        held.close();
      } catch (Exception e) {
        // giving memory back does not fail; nothing to say if it did
      }
    }
  }

  private static List<Stanza> wrap(Recipient r, byte[] fileKey) throws NodeError {
    if (r instanceof X25519Recipient x) {
      byte[] eph = new byte[32];
      RANDOM.nextBytes(eph);
      byte[] share = publicKey(eph);
      byte[] shared;
      try {
        shared = x25519(eph, x.publicKey());
      } catch (InvalidKeyException e) {
        throw new NodeError(
            "The public key " + publicKeyText(x.publicKey()) + " cannot be encrypted to: it is not a usable X25519 key.");
      }
      byte[] salt = concat(share, x.publicKey());
      byte[] wrapKey = hkdf(shared, salt, "age-encryption.org/v1/X25519", 32);
      return List.of(new Stanza("X25519", List.of(RAW.encodeToString(share)), seal(wrapKey, new byte[12], fileKey)));
    }
    ScryptRecipient s = (ScryptRecipient) r;
    byte[] salt = new byte[16];
    RANDOM.nextBytes(salt);
    byte[] key = scryptKey(s.passphrase(), salt, s.logN(), s.memory());
    return List.of(
        new Stanza("scrypt", List.of(RAW.encodeToString(salt), Integer.toString(s.logN())), seal(key, new byte[12], fileKey)));
  }

  /** The header's text up to and including "---", for its MAC. */
  private static byte[] headerText(List<Stanza> stanzas) {
    StringBuilder b = new StringBuilder(INTRO).append('\n');
    for (Stanza s : stanzas) {
      b.append("-> ").append(s.type());
      for (String a : s.args()) b.append(' ').append(a);
      b.append('\n');
      String body = RAW.encodeToString(s.body());
      for (int i = 0; i <= body.length(); i += 64) {
        b.append(body, i, Math.min(body.length(), i + 64)).append('\n');
        if (i + 64 > body.length()) break;
      }
    }
    b.append("---");
    return b.toString().getBytes(StandardCharsets.US_ASCII);
  }

  private static byte[] headerMac(byte[] fileKey, byte[] text) {
    return Scrypt.hmac(hkdf(fileKey, null, "header", 32)).doFinal(text);
  }

  // ------------------------------------------------------------------ encrypt

  /**
   * Starts an encrypted stream on {@code out}: the header is written at once; what is written to
   * the result is sealed a chunk at a time; {@code close()} seals the last chunk (and ends the
   * armor) and leaves {@code out} open.
   */
  static OutputStream encrypt(OutputStream out, List<Recipient> recipients, boolean armor)
      throws IOException, NodeError {
    return encrypt(out, recipients, armor, -1);
  }

  /**
   * Where an encrypted result goes, told its exact size before the first byte when the plaintext's
   * length is known: an array of exactly that size needs no copy at the end.
   */
  interface Sized {
    void expect(long bytes);
  }

  /**
   * As {@link #encrypt(OutputStream, List, boolean)}, for {@code plain} bytes of plaintext (-1:
   * not known); an {@code out} that is {@link Sized} is told the result's exact size first.
   */
  static OutputStream encrypt(OutputStream out, List<Recipient> recipients, boolean armor, long plain)
      throws IOException, NodeError {
    if (recipients.isEmpty()) throw new NodeError("There is nobody to encrypt to: give a key, a passphrase or a public key.");
    boolean passphrase = recipients.stream().anyMatch(r -> r instanceof ScryptRecipient);
    if (passphrase && recipients.size() > 1)
      throw new NodeError(
          "A passphrase cannot be mixed with other recipients (as age does): encrypt either to a passphrase alone or to keys.");
    byte[] fileKey = new byte[FILE_KEY];
    RANDOM.nextBytes(fileKey);
    List<Stanza> stanzas = new ArrayList<>();
    for (Recipient r : recipients) stanzas.addAll(wrap(r, fileKey));
    byte[] text = headerText(stanzas);
    byte[] mac = headerMac(fileKey, text);
    byte[] macLine = (" " + RAW.encodeToString(mac) + "\n").getBytes(StandardCharsets.US_ASCII);
    if (plain >= 0 && out instanceof Sized s) s.expect(size(text.length + macLine.length + 16, plain, armor));
    OutputStream target = out;
    if (armor) {
      out.write((ARMOR_BEGIN + "\n").getBytes(StandardCharsets.US_ASCII));
      target = Base64.getMimeEncoder(64, new byte[] {'\n'}).wrap(new KeepOpen(out));
    }
    target.write(text);
    target.write(macLine);
    byte[] nonce = new byte[16];
    RANDOM.nextBytes(nonce);
    target.write(nonce);
    return new Sealer(target, hkdf(fileKey, nonce, "payload", 32), armor ? out : null);
  }

  /**
   * The exact size of an age file: a header (with its MAC line and the payload's nonce) of {@code
   * header} bytes, then {@code plain} bytes sealed in chunks of {@link #CHUNK} (one, if empty),
   * each with its {@link #TAG}; in ASCII armor, its first line, the base64 in lines of 64 joined by
   * line feeds, and a line feed and the end line.
   */
  static long size(long header, long plain, boolean armor) {
    long chunks = Math.max(1, (plain + CHUNK - 1) / CHUNK);
    long binary = header + plain + chunks * TAG;
    if (!armor) return binary;
    long chars = 4 * ((binary + 2) / 3);
    long lines = (chars + 63) / 64;
    return ARMOR_BEGIN.length() + 1 + chars + Math.max(0, lines - 1) + 1 + ARMOR_END.length() + 1;
  }

  /**
   * The plaintext of a binary age payload of {@code sealed} bytes (after the header and nonce),
   * or -1 if no payload is that long.
   */
  static long plainSize(long sealed) {
    long whole = CHUNK + TAG;
    long chunks = (sealed + whole - 1) / whole;
    long plain = sealed - chunks * TAG;
    return chunks == 0 || plain < 0 ? -1 : plain;
  }

  /**
   * The plaintext still to come from {@code opened} (from {@link #decrypt}) when its source is
   * binary and says how much it has left (an array does), or -1.
   */
  static long plainLeft(InputStream opened) throws IOException {
    if (!(opened instanceof Opener o) || o.in instanceof Armor.Reader || o.counter > 0) return -1;
    return plainSize(o.in.available());
  }

  /** Keeps the stream under the armor's encoder open when the encoder is closed. */
  private static final class KeepOpen extends FilterOutputStream {
    KeepOpen(OutputStream out) {
      super(out);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      out.write(b, off, len);
    }

    @Override
    public void close() throws IOException {
      out.flush();
    }
  }

  /** Seals the plaintext written to it, one 64 KiB chunk at a time. */
  private static final class Sealer extends OutputStream {
    private final OutputStream out;
    private final byte[] key;
    private final OutputStream armored;
    private final byte[] buf = new byte[CHUNK];
    private int n;
    private long counter;
    private boolean closed;

    Sealer(OutputStream out, byte[] key, OutputStream armored) {
      this.out = out;
      this.key = key;
      this.armored = armored;
    }

    @Override
    public void write(int b) throws IOException {
      write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      if (closed) throw new IOException("The encrypted stream was closed");
      while (len > 0) {
        // a full chunk is sealed only when more comes, so the last one is known as the last
        if (n == CHUNK) {
          seal(false);
        }
        int k = Math.min(len, CHUNK - n);
        System.arraycopy(b, off, buf, n, k);
        n += k;
        off += k;
        len -= k;
      }
    }

    private void seal(boolean last) throws IOException {
      byte[] nonce = new byte[12];
      long c = counter++;
      for (int i = 10; i >= 3; i--, c >>>= 8) nonce[i] = (byte) c;
      if (last) nonce[11] = 1;
      try {
        out.write(chacha(Cipher.ENCRYPT_MODE, key, nonce).doFinal(buf, 0, n));
      } catch (GeneralSecurityException e) {
        throw new IllegalStateException(e);
      }
      n = 0;
    }

    @Override
    public void close() throws IOException {
      if (closed) return;
      closed = true;
      seal(true);
      if (armored != null) {
        out.close(); // the encoder: its last characters and padding; the stream under it stays open
        armored.write(("\n" + ARMOR_END + "\n").getBytes(StandardCharsets.US_ASCII));
        armored.flush();
      } else out.flush();
    }
  }

  // ------------------------------------------------------------------ decrypt

  /**
   * Reads the header of an age file (binary or armored) from {@code in}, finds the file key with
   * one of the identities and checks the header's MAC: the result reads the plaintext, a chunk at
   * a time, each released only after its tag has checked.
   */
  static InputStream decrypt(InputStream in, List<Identity> identities) throws IOException, NodeError {
    java.io.PushbackInputStream p = new java.io.PushbackInputStream(in, 64);
    InputStream source = Armor.isArmored(p) ? new Armor.Reader(p) : p;
    Header h = Header.read(source);
    byte[] fileKey = unwrap(h.stanzas(), identities);
    if (!MessageDigest.isEqual(headerMac(fileKey, h.text()), h.mac())) throw changed("the header's MAC does not match");
    byte[] nonce = source.readNBytes(16);
    if (nonce.length < 16) throw new Failed(Kind.CUT_SHORT, WORDS_CHANGED + "it ends inside its header.");
    return new Opener(source, hkdf(fileKey, nonce, "payload", 32));
  }

  private static byte[] unwrap(List<Stanza> stanzas, List<Identity> identities) throws IOException, NodeError {
    boolean scrypt = stanzas.stream().anyMatch(s -> s.type().equals("scrypt"));
    if (scrypt && stanzas.size() > 1)
      throw header("a passphrase stanza is mixed with others, which age does not allow");
    // the stanzas age knows are checked first, whatever key is given, so a header is judged alike
    for (Stanza s : stanzas) {
      if (s.type().equals("X25519")) {
        if (s.args().size() != 1) throw header("an X25519 stanza does not have one argument");
        if (b64(s.args().getFirst(), 32) == null) throw header("an X25519 stanza's share is not 32 bytes of base64");
        if (s.body().length != 32) throw header("an X25519 stanza's body is not 32 bytes");
      } else if (s.type().equals("scrypt")) {
        if (s.args().size() != 2) throw header("the passphrase stanza does not have two arguments");
        if (b64(s.args().getFirst(), 16) == null) throw header("the passphrase stanza's salt is not 16 bytes of base64");
        if (!s.args().get(1).matches("[1-9][0-9]?")) throw header("the passphrase stanza's work factor is not a number from 1 to 99");
        if (s.body().length != 32) throw header("the passphrase stanza's body is not 32 bytes");
      }
    }
    for (Identity id : identities) {
      for (Stanza s : stanzas) {
        byte[] key = null;
        if (id instanceof X25519Identity x && s.type().equals("X25519")) key = unwrapX25519(x, s);
        else if (id instanceof ScryptIdentity sc && s.type().equals("scrypt")) key = unwrapScrypt(sc, s);
        if (key != null) return key;
      }
    }
    throw new Failed(Kind.NO_MATCH, WORDS_NO_MATCH);
  }

  private static byte[] unwrapX25519(X25519Identity id, Stanza s) throws Failed {
    byte[] share = b64(s.args().getFirst(), 32);
    byte[] shared;
    try {
      shared = x25519(id.secretKey(), share);
    } catch (InvalidKeyException e) {
      throw header("an X25519 stanza's share is a point that gives no shared secret");
    }
    byte[] salt = concat(share, publicKey(id.secretKey()));
    byte[] wrapKey = hkdf(shared, salt, "age-encryption.org/v1/X25519", 32);
    return open(wrapKey, new byte[12], s.body(), 0, s.body().length);
  }

  private static byte[] unwrapScrypt(ScryptIdentity id, Stanza s) throws IOException, NodeError {
    int logN = Integer.parseInt(s.args().get(1));
    if (logN > id.maxLogN())
      throw new Failed(
          Kind.WORK_FACTOR,
          "The passphrase's work factor is 2^"
              + logN
              + ", above the limit of 2^"
              + id.maxLogN()
              + " set by Largest work factor: it was refused, as age does (scrypt would need "
              + Sizes.bytes(Scrypt.arrayBytes(1L << logN, 8))
              + " of memory).");
    byte[] key = scryptKey(id.passphrase(), b64(s.args().getFirst(), 16), logN, id.memory());
    return open(key, new byte[12], s.body(), 0, s.body().length);
  }

  /** Canonical unpadded base64 of exactly {@code length} bytes, or null. */
  static byte[] b64(String s, int length) {
    byte[] b = b64(s);
    return b != null && b.length == length ? b : null;
  }

  /** Canonical unpadded base64, or null. */
  static byte[] b64(String s) {
    if (s.indexOf('=') >= 0) return null;
    try {
      byte[] b = Base64.getDecoder().decode(s);
      return RAW.encodeToString(b).equals(s) ? b : null;
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static byte[] concat(byte[] a, byte[] b) {
    byte[] r = Arrays.copyOf(a, a.length + b.length);
    System.arraycopy(b, 0, r, a.length, b.length);
    return r;
  }

  /** A parsed header: its stanzas, its text up to "---" and its MAC. */
  record Header(List<Stanza> stanzas, byte[] text, byte[] mac) {
    static Header read(InputStream in) throws IOException {
      ByteArrayOutputStream text = new ByteArrayOutputStream();
      String first = line(in, text, true);
      if (!first.equals(INTRO)) {
        if (first.startsWith("age-encryption.org/"))
          throw new Failed(Kind.HEADER, "This age file is of a version this node does not read (" + Unpacking.shown(first) + ").");
        throw new Failed(Kind.NOT_AGE, "This is not age-encrypted data: it does not start as age data does.");
      }
      List<Stanza> stanzas = new ArrayList<>();
      String l = line(in, text, false);
      while (true) {
        if (l.startsWith("---")) break;
        if (!l.startsWith("-> ")) throw header("a line is neither a stanza nor the end of the header");
        String[] parts = l.substring(3).split(" ", -1);
        for (String a : parts)
          if (a.isEmpty() || !a.chars().allMatch(c -> c >= 33 && c <= 126))
            throw header("a stanza has an empty argument or a character age does not allow");
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        while (true) {
          String b = line(in, text, false);
          if (b.length() > 64) throw header("a stanza's body has a line longer than 64 characters");
          byte[] bytes = b.isEmpty() ? new byte[0] : b64(b);
          if (bytes == null) throw header("a stanza's body is not canonical base64 without padding");
          body.writeBytes(bytes);
          if (b.length() < 64) break;
        }
        stanzas.add(new Stanza(parts[0], List.of(parts).subList(1, parts.length), body.toByteArray()));
        l = line(in, text, false);
      }
      if (!l.startsWith("--- ")) throw header("the MAC line does not start with '--- '");
      byte[] mac = b64(l.substring(4), 32);
      if (mac == null) throw header("the MAC is not 32 bytes of canonical base64");
      byte[] all = text.toByteArray();
      // the MAC covers the header up to and including "---", not the space and the MAC
      int end = all.length - (l.length() - 3) - 1;
      return new Header(stanzas, Arrays.copyOf(all, end), mac);
    }

    /** One header line, without its LF; the bytes, with it, are added to {@code text}. */
    private static String line(InputStream in, ByteArrayOutputStream text, boolean first) throws IOException {
      StringBuilder b = new StringBuilder();
      while (true) {
        int c = in.read();
        if (c < 0) {
          if (first && b.isEmpty() && text.size() == 0)
            throw new Failed(Kind.NOT_AGE, "There is nothing to decrypt: the data is empty.");
          if (first) throw new Failed(Kind.NOT_AGE, "This is not age-encrypted data: it does not start as age data does.");
          throw new Failed(Kind.CUT_SHORT, WORDS_CHANGED + "it ends inside its header.");
        }
        text.write(c);
        if (text.size() > MAX_HEADER)
          throw first
              ? new Failed(Kind.NOT_AGE, "This is not age-encrypted data: it does not start as age data does.")
              : header("it is longer than " + Sizes.bytes(MAX_HEADER));
        if (c == '\n') return b.toString();
        if (c < 32 || c > 126) {
          if (first) throw new Failed(Kind.NOT_AGE, "This is not age-encrypted data: it does not start as age data does.");
          throw header("a line has a character age does not allow");
        }
        b.append((char) c);
      }
    }
  }

  /** Opens the payload a chunk at a time; a chunk's bytes are released once its tag checked. */
  private static final class Opener extends InputStream {
    private final InputStream in;
    private final byte[] key;
    private final byte[] sealed = new byte[CHUNK + TAG];
    private byte[] plain = new byte[0];
    private int at;
    private long counter;
    private boolean last;
    private int peeked = -1;
    private Failed pending;

    Opener(InputStream in, byte[] key) {
      this.in = in;
      this.key = key;
    }

    @Override
    public int read() throws IOException {
      byte[] one = new byte[1];
      int n = read(one, 0, 1);
      return n < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      if (len == 0) return 0;
      while (at == plain.length) {
        if (last) return -1;
        next();
      }
      int k = Math.min(len, plain.length - at);
      System.arraycopy(plain, at, b, off, k);
      at += k;
      return k;
    }

    private byte[] nonce(boolean final_) {
      byte[] nonce = new byte[12];
      long c = counter;
      for (int i = 10; i >= 3; i--, c >>>= 8) nonce[i] = (byte) c;
      if (final_) nonce[11] = 1;
      return nonce;
    }

    private void next() throws IOException {
      if (pending != null) throw pending;
      int n = 0;
      if (peeked >= 0) {
        sealed[n++] = (byte) peeked;
        peeked = -1;
      }
      n += in.readNBytes(sealed, n, sealed.length - n);
      boolean first = counter == 0;
      if (n < TAG) {
        if (n == 0 && first) throw new Failed(Kind.CUT_SHORT, WORDS_CHANGED + "it has no data after its header.");
        throw new Failed(Kind.CUT_SHORT, WORDS_CHANGED + "it ends before its last chunk.");
      }
      boolean end = n < sealed.length || (peeked = in.read()) < 0;
      // a chunk that checks is released; what is wrong after it fails the next read
      byte[] p;
      if (!end) {
        p = open(key, nonce(false), sealed, 0, n);
        if (p == null) {
          p = open(key, nonce(true), sealed, 0, n);
          if (p == null) throw changed("chunk " + (counter + 1) + " fails its check");
          pending = changed("there is data after its last chunk");
        }
      } else {
        p = open(key, nonce(true), sealed, 0, n);
        if (p == null) {
          if (n < sealed.length || (p = open(key, nonce(false), sealed, 0, n)) == null)
            throw changed("chunk " + (counter + 1) + " fails its check");
          pending = new Failed(Kind.CUT_SHORT, WORDS_CHANGED + "it ends before its last chunk.");
        } else {
          if (p.length == 0 && !first) throw changed("its last chunk is empty, which age does not write");
          last = true;
        }
      }
      plain = p;
      at = 0;
      counter++;
    }
  }

  // ------------------------------------------------------------------ armor

  /** The ASCII armor: PEM-style, base64 lines of 64 characters, read strictly as age does. */
  static final class Armor {
    private Armor() {}

    /** Whether the data starts (after white space) with the armor's first line. */
    static boolean isArmored(java.io.PushbackInputStream in) throws IOException {
      byte[] head = new byte[ARMOR_BEGIN.length()];
      int n = 0;
      byte[] skipped = new byte[64];
      int s = 0;
      int c;
      while ((c = in.read()) >= 0 && isSpace(c) && s < skipped.length - head.length) skipped[s++] = (byte) c;
      if (c >= 0) head[n++] = (byte) c;
      while (n < head.length && (c = in.read()) >= 0) head[n++] = (byte) c;
      boolean armored = n == head.length && new String(head, StandardCharsets.US_ASCII).equals(ARMOR_BEGIN);
      if (armored) {
        in.unread(head, 0, n);
        return true;
      }
      in.unread(head, 0, n);
      in.unread(skipped, 0, s);
      return false;
    }

    static boolean isSpace(int c) {
      return c == ' ' || c == '\t' || c == '\r' || c == '\n';
    }

    /** Decodes the armor line by line, strictly. */
    static final class Reader extends InputStream {
      private final InputStream in;
      private byte[] data = new byte[0];
      private int at;
      private boolean ended;
      private boolean sawShort;

      Reader(InputStream in) throws IOException {
        this.in = in;
        String first = line();
        if (first == null || !first.equals(ARMOR_BEGIN)) throw armor("its first line is not " + ARMOR_BEGIN);
      }

      private static Failed armor(String what) {
        return new Failed(Kind.CHANGED, "The ASCII armor is not valid: " + what + ".");
      }

      /** A line without its LF or CRLF; null at the end of the data. */
      private String line() throws IOException {
        StringBuilder b = new StringBuilder();
        int c;
        while ((c = in.read()) >= 0) {
          if (c == '\n') {
            if (!b.isEmpty() && b.charAt(b.length() - 1) == '\r') b.setLength(b.length() - 1);
            return b.toString();
          }
          b.append((char) c);
          if (b.length() > 66) throw armor("a line is longer than 64 characters");
        }
        return b.isEmpty() ? null : b.toString();
      }

      @Override
      public int read() throws IOException {
        byte[] one = new byte[1];
        int n = read(one, 0, 1);
        return n < 0 ? -1 : one[0] & 0xff;
      }

      @Override
      public int read(byte[] b, int off, int len) throws IOException {
        if (len == 0) return 0;
        while (at == data.length) {
          if (ended) return -1;
          fill();
        }
        int k = Math.min(len, data.length - at);
        System.arraycopy(data, at, b, off, k);
        at += k;
        return k;
      }

      private void fill() throws IOException {
        String l = line();
        if (l == null) throw new Failed(Kind.CUT_SHORT, WORDS_CHANGED + "the armor has no end line.");
        if (l.equals(ARMOR_END)) {
          ended = true;
          data = new byte[0];
          at = 0;
          // only white space may follow the armor
          int c;
          while ((c = in.read()) >= 0) if (!isSpace(c)) throw armor("there is data after its end line");
          return;
        }
        if (sawShort) throw armor("a line shorter than 64 characters, or ending in padding, is not the last one");
        if (l.length() > 64) throw armor("a line is longer than 64 characters");
        if (l.isEmpty()) throw armor("it has an empty line");
        // the data ends at a line shorter than 64 characters, or at a full one ending in padding
        // (what the encoder writes when the binary length is 46 or 47 more than a multiple of
        // 48): the next line must be the end line
        if (l.length() < 64 || l.endsWith("=")) sawShort = true;
        if (l.length() % 4 != 0) throw armor("a line is not whole base64");
        byte[] d;
        try {
          d = Base64.getDecoder().decode(l);
        } catch (IllegalArgumentException e) {
          throw armor("a line is not base64");
        }
        if (!Base64.getEncoder().encodeToString(d).equals(l)) throw armor("a line is not canonical base64");
        data = d;
        at = 0;
      }
    }
  }

  /** Reads all of {@code in}; for tests and small inputs. */
  static byte[] readAll(InputStream in) throws IOException {
    return in.readAllBytes();
  }

  /** For words about an EOF while reading. */
  static boolean isEof(IOException e) {
    return e instanceof EOFException;
  }

  /** A new X25519 key pair from the JDK, for tests: the secret and public bytes. */
  static byte[][] jdkPair() throws GeneralSecurityException {
    KeyPair p = KeyPairGenerator.getInstance("X25519").generateKeyPair();
    byte[] secret = ((XECPrivateKey) p.getPrivate()).getScalar().orElseThrow();
    byte[] u = reverse(toFixed(((XECPublicKey) p.getPublic()).getU(), 32));
    return new byte[][] {secret, u};
  }

  private static byte[] toFixed(BigInteger v, int len) {
    byte[] b = v.toByteArray();
    byte[] out = new byte[len];
    int copy = Math.min(len, b.length);
    System.arraycopy(b, b.length - copy, out, len - copy, copy);
    return out;
  }
}
