// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The age format against the real age command-line tool, both ways, binary and armored. Skipped,
 * with the reason, where age is not on the PATH. (age reads a passphrase only from a terminal, so
 * passphrases are checked against the test vectors instead.)
 */
class AgeInteropTest {
  @TempDir Path dir;
  static String age;
  static String ageKeygen;

  @BeforeAll
  static void find() {
    age = onPath("age");
    ageKeygen = onPath("age-keygen");
  }

  static String onPath(String name) {
    String path = System.getenv("PATH");
    if (path == null) return null;
    for (String d : path.split(File.pathSeparator)) {
      Path p = Path.of(d, name);
      if (Files.isExecutable(p)) return p.toString();
    }
    return null;
  }

  static void needAge() {
    String gone = age == null && ageKeygen == null ? "age and age-keygen are" : age == null ? "age is" : "age-keygen is";
    RequiredTools.need(gone, age != null && ageKeygen != null, "the age and age-keygen tools are not on the PATH");
  }

  /** Runs a command; its standard output, or the test fails with what it said. */
  static byte[] run(List<String> cmd, Path stdin) throws Exception {
    ProcessBuilder pb = new ProcessBuilder(cmd);
    if (stdin != null) pb.redirectInput(stdin.toFile());
    Process p = pb.start();
    byte[] out = p.getInputStream().readAllBytes();
    String err = new String(p.getErrorStream().readAllBytes());
    assertThat(p.waitFor(60, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as(String.join(" ", cmd) + ": " + err).isZero();
    return out;
  }

  @Test
  void ageDecryptsWhatThisEncrypts() throws Exception {
    needAge();
    byte[] secret = Age.parseSecretKey(Age.newSecretKey(), "k");
    Path keyFile = dir.resolve("key.txt");
    Files.writeString(keyFile, Age.secretKeyText(secret) + "\n");
    for (int size : new int[] {0, 1, Age.CHUNK, 3 * Age.CHUNK + 5}) {
      for (boolean armor : new boolean[] {false, true}) {
        byte[] plain = AgeTest.random(size, size + 1);
        Path file = dir.resolve("f.age");
        Files.write(file, AgeTest.encrypt(plain, List.of(new Age.X25519Recipient(Age.publicKey(secret))), armor));
        assertThat(run(List.of(age, "-d", "-i", keyFile.toString(), file.toString()), null))
            .as(size + " armor " + armor)
            .isEqualTo(plain);
      }
    }
  }

  @Test
  void thisDecryptsWhatAgeEncrypts() throws Exception {
    needAge();
    Path keyFile = dir.resolve("key.txt");
    run(List.of(ageKeygen, "-o", keyFile.toString()), null);
    String secretLine =
        Files.readAllLines(keyFile).stream().filter(l -> l.startsWith("AGE-SECRET-KEY-1")).findFirst().orElseThrow();
    String pub = new String(run(List.of(ageKeygen, "-y", keyFile.toString()), null)).strip();
    byte[] secret = Age.parseSecretKey(secretLine, "k");
    assertThat(Age.publicKeyText(Age.publicKey(secret))).isEqualTo(pub);
    for (int size : new int[] {0, 1, Age.CHUNK, 3 * Age.CHUNK + 5}) {
      for (boolean armor : new boolean[] {false, true}) {
        Path plainFile = dir.resolve("p.bin");
        byte[] plain = AgeTest.random(size, size + 2);
        Files.write(plainFile, plain);
        List<String> cmd = new ArrayList<>(List.of(age, "-r", pub));
        if (armor) cmd.add("-a");
        cmd.add(plainFile.toString());
        byte[] file = run(cmd, null);
        assertThat(AgeTest.decrypt(file, List.of(new Age.X25519Identity(secret)))).as(size + " armor " + armor).isEqualTo(plain);
      }
    }
  }

  /**
   * The armor's hard lengths, both ways: a binary file 46 or 47 bytes more than a multiple of 48
   * is armored as base64 whose last data line is a full 64 characters ending in padding, which an
   * earlier reader refused. Each size is checked to be such a file before it is passed over, in the
   * first chunk and past it.
   */
  @Test
  void theArmorsFullPaddedLastLineGoesBothWays() throws Exception {
    needAge();
    Path keyFile = dir.resolve("key.txt");
    run(List.of(ageKeygen, "-o", keyFile.toString()), null);
    String secretLine =
        Files.readAllLines(keyFile).stream().filter(l -> l.startsWith("AGE-SECRET-KEY-1")).findFirst().orElseThrow();
    String pub = new String(run(List.of(ageKeygen, "-y", keyFile.toString()), null)).strip();
    byte[] secret = Age.parseSecretKey(secretLine, "k");
    List<Age.Recipient> to = List.of(new Age.X25519Recipient(Age.publicKey(secret)));
    for (int residue : new int[] {46, 47}) {
      // in the first chunk and in the second (each chunk adds its tag); the sizes stay in the chunk
      for (int from : new int[] {480, Age.CHUNK + 480}) {
        int ours = AgeTest.encrypt(new byte[from], to, false).length;
        int theirs = run(List.of(age, "-r", pub, zeros(from)), null).length;
        // this side encrypts, age decrypts
        int size = from + Math.floorMod(residue - ours, 48);
        byte[] plain = AgeTest.random(size, residue + from);
        byte[] armored = AgeTest.encrypt(plain, to, true);
        assertThat(AgeTest.encrypt(plain, to, false).length % 48).as("ours " + size).isEqualTo(residue);
        assertFullPaddedLastLine(armored, "ours " + size);
        Path file = dir.resolve("ours.age");
        Files.write(file, armored);
        assertThat(run(List.of(age, "-d", "-i", keyFile.toString(), file.toString()), null))
            .as("age reads ours, residue " + residue + ", " + size + " bytes")
            .isEqualTo(plain);

        // age encrypts, this side decrypts
        size = from + Math.floorMod(residue - theirs, 48);
        plain = AgeTest.random(size, residue + from + 1);
        Path plainFile = dir.resolve("p.bin");
        Files.write(plainFile, plain);
        assertThat(run(List.of(age, "-r", pub, plainFile.toString()), null).length % 48)
            .as("age's " + size)
            .isEqualTo(residue);
        byte[] theirsArmored = run(List.of(age, "-r", pub, "-a", plainFile.toString()), null);
        assertFullPaddedLastLine(theirsArmored, "age's " + size);
        assertThat(AgeTest.decrypt(theirsArmored, List.of(new Age.X25519Identity(secret))))
            .as("we read age's, residue " + residue + ", " + size + " bytes")
            .isEqualTo(plain);
      }
    }
  }

  private String zeros(int size) throws Exception {
    Path p = dir.resolve("zeros.bin");
    Files.write(p, new byte[size]);
    return p.toString();
  }

  /** The last base64 line before the end line is 64 characters and ends in padding. */
  static void assertFullPaddedLastLine(byte[] armored, String what) {
    List<String> lines = new String(armored, java.nio.charset.StandardCharsets.US_ASCII).lines().toList();
    assertThat(lines.getLast()).as(what).isEqualTo("-----END AGE ENCRYPTED FILE-----");
    assertThat(lines.get(lines.size() - 2)).as(what).hasSize(64).endsWith("=");
  }

  @Test
  void ageDecryptsWithAnyOfSeveralRecipients() throws Exception {
    needAge();
    byte[] a = Age.parseSecretKey(Age.newSecretKey(), "k"), b = Age.parseSecretKey(Age.newSecretKey(), "k");
    Path keyFile = dir.resolve("b.txt");
    Files.writeString(keyFile, Age.secretKeyText(b) + "\n");
    Path file = dir.resolve("f.age");
    Files.write(
        file,
        AgeTest.encrypt(
            "for two".getBytes(),
            List.of(new Age.X25519Recipient(Age.publicKey(a)), new Age.X25519Recipient(Age.publicKey(b))),
            false));
    assertThat(new String(run(List.of(age, "-d", "-i", keyFile.toString(), file.toString()), null))).isEqualTo("for two");
  }
}
