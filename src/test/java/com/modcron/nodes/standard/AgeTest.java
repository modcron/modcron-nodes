// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** The age format: what it writes, what it reads back, and wrong content refused in words. */
class AgeTest {
  static final Age.Memory NO_COUNT = AgeTestkitTest.NO_COUNT;

  static byte[] random(int n, long seed) {
    byte[] b = new byte[n];
    new Random(seed).nextBytes(b);
    return b;
  }

  static byte[] encrypt(byte[] plain, List<Age.Recipient> to, boolean armor) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (OutputStream s = Age.encrypt(out, to, armor)) {
      // in uneven pieces, so chunk edges fall inside writes
      for (int at = 0; at < plain.length; ) {
        int k = Math.min(plain.length - at, 1 + (at * 7919) % 100_000);
        s.write(plain, at, k);
        at += k;
      }
    }
    return out.toByteArray();
  }

  static byte[] decrypt(byte[] file, List<Age.Identity> with) throws Exception {
    try (InputStream in = Age.decrypt(new ByteArrayInputStream(file), with)) {
      return in.readAllBytes();
    }
  }

  static byte[][] pair() {
    try {
      byte[] secret = Age.parseSecretKey(Age.newSecretKey(), "k");
      return new byte[][] {secret, Age.publicKey(secret)};
    } catch (NodeError e) {
      throw new AssertionError(e);
    }
  }

  /** Keeps what it is written, and the size it was told to expect. */
  static final class SizedOut extends ByteArrayOutputStream implements Age.Sized {
    long expected = -1;

    @Override
    public void expect(long bytes) {
      assertThat(size()).as("told before the first byte").isZero();
      expected = bytes;
    }
  }

  /**
   * Told the exact size before the first byte, for every size around the chunk edges, armored or
   * not, to keys or to a passphrase; and a binary file says exactly how much plaintext it holds once
   * its header is read.
   */
  @Test
  void theExactSizeIsKnownBeforeTheFirstByte() throws Exception {
    byte[][] k = pair();
    byte[][] k2 = pair();
    List<List<Age.Recipient>> tos =
        List.of(
            List.of(new Age.X25519Recipient(k[1])),
            List.of(new Age.X25519Recipient(k[1]), new Age.X25519Recipient(k2[1])),
            List.of(new Age.ScryptRecipient("pw".getBytes(StandardCharsets.UTF_8), 10, NO_COUNT)));
    for (List<Age.Recipient> to : tos)
      for (int size : new int[] {0, 1, 2, 3, 47, 48, 49, Age.CHUNK - 1, Age.CHUNK, Age.CHUNK + 1, 3 * Age.CHUNK, 3 * Age.CHUNK + 17}) {
        byte[] plain = random(size, size);
        for (boolean armor : new boolean[] {false, true}) {
          SizedOut out = new SizedOut();
          try (OutputStream s = Age.encrypt(out, to, armor, size)) {
            s.write(plain);
          }
          assertThat(out.expected).as(size + " armor " + armor).isEqualTo(out.size());
          if (!armor && to.size() == 1 && to.getFirst() instanceof Age.X25519Recipient)
            try (InputStream in = Age.decrypt(new ByteArrayInputStream(out.toByteArray()), List.of(new Age.X25519Identity(k[0])))) {
              assertThat(Age.plainLeft(in)).as("plaintext of " + size).isEqualTo(size);
            }
        }
      }
  }

  @Test
  void everySizeAroundTheChunkEdgesComesBackTheSame() throws Exception {
    byte[][] k = pair();
    for (int size : new int[] {0, 1, Age.CHUNK - 1, Age.CHUNK, Age.CHUNK + 1, 3 * Age.CHUNK, 3 * Age.CHUNK + 17}) {
      byte[] plain = random(size, size);
      for (boolean armor : new boolean[] {false, true}) {
        byte[] file = encrypt(plain, List.of(new Age.X25519Recipient(k[1])), armor);
        assertThat(decrypt(file, List.of(new Age.X25519Identity(k[0])))).as(size + " armor " + armor).isEqualTo(plain);
        long chunks = Math.max(1, (size + Age.CHUNK - 1) / Age.CHUNK);
        if (!armor) assertThat(file.length).isLessThanOrEqualTo((int) Encrypt.sealedSize(size, false)).isGreaterThan((int) (size + chunks * 16));
      }
    }
  }

  @Test
  void theArmorIsPemStyleWith64ColumnLines() throws Exception {
    byte[][] k = pair();
    String armored = new String(encrypt(random(1000, 1), List.of(new Age.X25519Recipient(k[1])), true), StandardCharsets.US_ASCII);
    List<String> lines = armored.lines().toList();
    assertThat(lines.getFirst()).isEqualTo("-----BEGIN AGE ENCRYPTED FILE-----");
    assertThat(lines.getLast()).isEqualTo("-----END AGE ENCRYPTED FILE-----");
    assertThat(armored).endsWith("-----\n");
    for (String l : lines.subList(1, lines.size() - 2)) assertThat(l).hasSize(64);
    assertThat(lines.get(lines.size() - 2).length()).isBetween(1, 64);
  }

  @Test
  void theHeaderIsAgesV1WithOneStanzaPerRecipient() throws Exception {
    byte[][] a = pair(), b = pair();
    byte[] file = encrypt(random(10, 2), List.of(new Age.X25519Recipient(a[1]), new Age.X25519Recipient(b[1])), false);
    String head = new String(file, 0, 200, StandardCharsets.ISO_8859_1);
    assertThat(head).startsWith("age-encryption.org/v1\n-> X25519 ");
    assertThat(head.split("-> X25519 ", -1)).hasSize(3);
    // either recipient decrypts it alone
    assertThat(decrypt(file, List.of(new Age.X25519Identity(b[0])))).isEqualTo(random(10, 2));
    assertThat(decrypt(file, List.of(new Age.X25519Identity(a[0])))).isEqualTo(random(10, 2));
  }

  @Test
  void aPassphraseRoundTripsAndItsWorkFactorIsInTheHeader() throws Exception {
    byte[] plain = random(70_000, 3);
    byte[] file = encrypt(plain, List.of(new Age.ScryptRecipient("correct horse".getBytes(), 12, NO_COUNT)), false);
    assertThat(new String(file, 0, 60, StandardCharsets.ISO_8859_1)).contains("-> scrypt ").contains(" 12\n");
    assertThat(decrypt(file, List.of(new Age.ScryptIdentity("correct horse".getBytes(), 20, NO_COUNT)))).isEqualTo(plain);
  }

  @Test
  void scryptAsksForItsMemoryFirstAndGivesItBack() throws Exception {
    long[] asked = {0};
    boolean[] closed = {false};
    Age.Memory counting =
        bytes -> {
          asked[0] = bytes;
          return () -> closed[0] = true;
        };
    encrypt(new byte[1], List.of(new Age.ScryptRecipient("p".getBytes(), 14, counting)), false);
    assertThat(asked[0]).isEqualTo(Scrypt.memory(1 << 14, 8));
    assertThat(closed[0]).isTrue();
  }

  @Test
  void memoryRefusedForScryptIsTheServersWords() {
    Age.Memory refusing =
        bytes -> {
          throw new NodeError("no room for " + bytes);
        };
    assertThatThrownBy(() -> encrypt(new byte[1], List.of(new Age.ScryptRecipient("p".getBytes(), 14, refusing)), false))
        .isInstanceOf(NodeError.class)
        .hasMessage("no room for " + Scrypt.memory(1 << 14, 8));
  }

  // ------------------------------------------------------------- wrong content, in words

  @Test
  void aWrongKeyIsEncryptedForAnotherKey() throws Exception {
    byte[][] a = pair(), b = pair();
    byte[] file = encrypt(random(10, 4), List.of(new Age.X25519Recipient(a[1])), false);
    assertThatThrownBy(() -> decrypt(file, List.of(new Age.X25519Identity(b[0]))))
        .isInstanceOfSatisfying(Age.Failed.class, f -> assertThat(f.kind).isEqualTo(Age.Kind.NO_MATCH))
        .hasMessage("This was encrypted for another key: none of the keys or passphrases given opens it.");
  }

  @Test
  void aWrongPassphraseIsEncryptedForAnotherKey() throws Exception {
    byte[] file = encrypt(random(10, 5), List.of(new Age.ScryptRecipient("right".getBytes(), 10, NO_COUNT)), false);
    assertThatThrownBy(() -> decrypt(file, List.of(new Age.ScryptIdentity("wrong".getBytes(), 20, NO_COUNT))))
        .isInstanceOfSatisfying(Age.Failed.class, f -> assertThat(f.kind).isEqualTo(Age.Kind.NO_MATCH));
  }

  @Test
  void aChangedChunkFailsAfterTheChunksBeforeItWereReleased() throws Exception {
    byte[][] k = pair();
    byte[] plain = random(3 * Age.CHUNK, 6);
    byte[] file = encrypt(plain, List.of(new Age.X25519Recipient(k[1])), false);
    file[file.length - 100] ^= 1; // inside the third chunk, the last
    ByteArrayOutputStream released = new ByteArrayOutputStream();
    assertThatThrownBy(
            () -> {
              try (InputStream in = Age.decrypt(new ByteArrayInputStream(file), List.of(new Age.X25519Identity(k[0])))) {
                in.transferTo(released);
              }
            })
        .isInstanceOfSatisfying(Age.Failed.class, f -> assertThat(f.kind).isEqualTo(Age.Kind.CHANGED))
        .hasMessage("The data was changed or cut short: chunk 3 fails its check.");
    assertThat(released.toByteArray()).isEqualTo(Arrays.copyOf(plain, 2 * Age.CHUNK));
  }

  @Test
  void aChangedHeaderFailsItsMac() throws Exception {
    byte[][] k = pair(), other = pair();
    byte[] file = encrypt(random(10, 7), List.of(new Age.X25519Recipient(k[1]), new Age.X25519Recipient(other[1])), false);
    // swap the two stanzas: each still opens, but the header is not the one the MAC covers
    String text = new String(file, StandardCharsets.ISO_8859_1);
    String[] lines = text.split("\n", -1);
    String swapped = String.join("\n", lines[0], lines[3], lines[4], lines[1], lines[2]) + text.substring(lines[0].length() + lines[1].length() + lines[2].length() + lines[3].length() + lines[4].length() + 4);
    byte[] changed = swapped.getBytes(StandardCharsets.ISO_8859_1);
    assertThatThrownBy(() -> decrypt(changed, List.of(new Age.X25519Identity(k[0]))))
        .isInstanceOfSatisfying(Age.Failed.class, f -> assertThat(f.kind).isEqualTo(Age.Kind.CHANGED))
        .hasMessage("The data was changed or cut short: the header's MAC does not match.");
  }

  @Test
  void aFileCutShortAtAChunkEdgeEndsBeforeItsLastChunk() throws Exception {
    byte[][] k = pair();
    byte[] plain = random(2 * Age.CHUNK + 10, 8);
    byte[] file = encrypt(plain, List.of(new Age.X25519Recipient(k[1])), false);
    byte[] cut = Arrays.copyOf(file, file.length - (10 + Age.TAG)); // the last chunk gone whole
    ByteArrayOutputStream released = new ByteArrayOutputStream();
    assertThatThrownBy(
            () -> {
              try (InputStream in = Age.decrypt(new ByteArrayInputStream(cut), List.of(new Age.X25519Identity(k[0])))) {
                in.transferTo(released);
              }
            })
        .isInstanceOfSatisfying(Age.Failed.class, f -> assertThat(f.kind).isEqualTo(Age.Kind.CUT_SHORT))
        .hasMessage("The data was changed or cut short: it ends before its last chunk.");
    assertThat(released.toByteArray()).isEqualTo(Arrays.copyOf(plain, 2 * Age.CHUNK));
  }

  @Test
  void aFileCutInsideAChunkFailsThatChunk() throws Exception {
    byte[][] k = pair();
    byte[] file = encrypt(random(Age.CHUNK + 500, 9), List.of(new Age.X25519Recipient(k[1])), false);
    byte[] cut = Arrays.copyOf(file, file.length - 200);
    assertThatThrownBy(() -> decrypt(cut, List.of(new Age.X25519Identity(k[0]))))
        .isInstanceOfSatisfying(Age.Failed.class, f -> assertThat(f.kind).isEqualTo(Age.Kind.CHANGED));
  }

  @Test
  void aWorkFactorAboveTheLimitIsRefusedBeforeAnyWork() throws Exception {
    byte[] file = encrypt(new byte[1], List.of(new Age.ScryptRecipient("p".getBytes(), 16, NO_COUNT)), false);
    boolean[] asked = {false};
    Age.Memory watching =
        bytes -> {
          asked[0] = true;
          return () -> {};
        };
    assertThatThrownBy(() -> decrypt(file, List.of(new Age.ScryptIdentity("p".getBytes(), 15, watching))))
        .isInstanceOfSatisfying(Age.Failed.class, f -> assertThat(f.kind).isEqualTo(Age.Kind.WORK_FACTOR))
        .hasMessage(
            "The passphrase's work factor is 2^16, above the limit of 2^15 set by Largest work factor:"
                + " it was refused, as age does (scrypt would need 64 MiB of memory).");
    assertThat(asked[0]).isFalse();
  }

  @Test
  void aPassphraseMixedWithAKeyIsRefused() {
    byte[][] k = pair();
    assertThatThrownBy(
            () ->
                encrypt(
                    new byte[1],
                    List.of(new Age.X25519Recipient(k[1]), new Age.ScryptRecipient("p".getBytes(), 10, NO_COUNT)),
                    false))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("A passphrase cannot be mixed with other recipients (as age does)");
  }

  @Test
  void dataThatIsNotAgeIsSaidSo() {
    assertThatThrownBy(() -> decrypt("hello, world\n".getBytes(), List.of(new Age.X25519Identity(pair()[0]))))
        .isInstanceOfSatisfying(Age.Failed.class, f -> assertThat(f.kind).isEqualTo(Age.Kind.NOT_AGE))
        .hasMessage("This is not age-encrypted data: it does not start as age data does.");
    assertThatThrownBy(() -> decrypt(new byte[0], List.of(new Age.X25519Identity(pair()[0]))))
        .hasMessage("There is nothing to decrypt: the data is empty.");
  }

  // ------------------------------------------------------------- keys

  @Test
  void keysAreBech32AsAgeWritesThem() throws Exception {
    String secret = Age.newSecretKey();
    assertThat(secret).startsWith("AGE-SECRET-KEY-1").hasSize(74).isUpperCase();
    String pub = Age.publicKeyText(Age.publicKey(Age.parseSecretKey(secret, "k")));
    assertThat(pub).startsWith("age1").hasSize(62);
    assertThat(Age.parsePublicKey(pub)).isEqualTo(Age.publicKey(Age.parseSecretKey(secret, "k")));
  }

  /** The identity of the testkit's x25519 vector and the public key age-keygen -y gives for it. */
  @Test
  void theTestkitIdentityHasItsKnownPublicKey() throws Exception {
    byte[] s = Age.parseSecretKey("AGE-SECRET-KEY-1EGTZVFFV20835NWYV6270LXYVK2VKNX2MMDKWYKLMGR48UAWX40Q2P2LM0", "k");
    assertThat(Age.publicKeyText(Age.publicKey(s)))
        .isEqualTo("age1xmwwc06ly3ee5rytxm9mflaz2u56jjj36s0mypdrwsvlul66mv4q47ryef");
  }

  @Test
  void aPublicKeyThatIsNotOneIsSaidSo() {
    assertThatThrownBy(() -> Age.parsePublicKey("age1notakey"))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("'age1notakey' is not an age public key: ");
    assertThatThrownBy(() -> Age.parsePublicKey("ssh-ed25519"))
        .hasMessageStartingWith("'ssh-ed25519' is not an age public key");
    String pub = Age.publicKeyText(pair()[1]);
    String wrongChar = pub.substring(0, 10) + (pub.charAt(10) == 'q' ? 'p' : 'q') + pub.substring(11);
    assertThatThrownBy(() -> Age.parsePublicKey(wrongChar))
        .hasMessageEndingWith("its checksum does not match: a character is wrong or missing.");
  }

  @Test
  void aSecretKeyThatIsNotOneIsSaidSoWithoutShowingIt() {
    String secret = Age.newSecretKey();
    String wrong = secret.substring(0, 30) + (secret.charAt(30) == 'Q' ? 'P' : 'Q') + secret.substring(31);
    assertThatThrownBy(() -> Age.parseSecretKey(wrong, "The imported key"))
        .hasMessage("The imported key is not an age secret key: its checksum does not match: a character is wrong or missing.")
        .message()
        .doesNotContain(wrong.substring(16));
  }
}
