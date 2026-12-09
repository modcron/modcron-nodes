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
