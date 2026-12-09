// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;

/**
 * SSH signatures and keys against the real ssh-keygen, both ways, with Ed25519 and RSA keys.
 * Skipped, with the reason, where ssh-keygen is not on the PATH.
 */
class SshSignatureInteropTest {
  @TempDir Path dir;
  static String sshKeygen;

  @BeforeAll
  static void find() {
    sshKeygen = onPath("ssh-keygen");
  }

  static String onPath(String name) {
    String path = System.getenv("PATH");
    if (path == null) return null;
    for (String d : path.split(java.io.File.pathSeparator)) {
      Path p = Path.of(d, name);
      if (Files.isExecutable(p)) return p.toString();
    }
    return null;
  }

  /** {@code n} other random bytes than {@link SignSmallHeapMain#random}'s. */
  static byte[] otherBytes(int n) {
    byte[] b = new byte[n];
    new java.util.Random(11).nextBytes(b);
    return b;
  }

  static void need() {
    assumeTrue(sshKeygen != null, "ssh-keygen is not on the PATH");
  }

  /** Runs ssh-keygen; its exit code and what it said. */
  static Object[] run(List<String> cmd, Path stdin) throws Exception {
    ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true);
    if (stdin != null) pb.redirectInput(stdin.toFile());
    Process p = pb.start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(60, TimeUnit.SECONDS)).isTrue();
    return new Object[] {p.exitValue(), out};
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"ed25519", "rsa"})
  void sshKeygenChecksWhatThisSigns(String algorithm) throws Exception {
    need();
    SigningKeys.Pair pair = SigningKeys.generate(algorithm);
    Path data = dir.resolve("data.txt");
    Files.writeString(data, "invoice 42: pay 100\n");
    Path sig = dir.resolve("data.txt.sig");
    Files.writeString(sig, Signatures.signSsh(pair, "invoices", Files.readAllBytes(data)));
    Path allowed = dir.resolve("allowed_signers");
    Files.writeString(allowed, "me@example.com " + SigningKeys.openSshPublic(pair.publicKey(), null) + "\n");
    Object[] ok = run(List.of(sshKeygen, "-Y", "verify", "-f", allowed.toString(), "-I", "me@example.com", "-n", "invoices", "-s", sig.toString()), data);
    assertThat((int) ok[0]).as((String) ok[1]).isZero();
    // ssh-keygen also refuses it for other data and for another namespace
    Path other = dir.resolve("other.txt");
    Files.writeString(other, "invoice 42: pay 900\n");
    assertThat((int) run(List.of(sshKeygen, "-Y", "verify", "-f", allowed.toString(), "-I", "me@example.com", "-n", "invoices", "-s", sig.toString()), other)[0]).isNotZero();
    assertThat((int) run(List.of(sshKeygen, "-Y", "verify", "-f", allowed.toString(), "-I", "me@example.com", "-n", "file", "-s", sig.toString()), data)[0]).isNotZero();
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"ed25519", "rsa"})
  void thisChecksWhatSshKeygenSignsWithAKeyItMade(String algorithm) throws Exception {
    need();
    Path key = dir.resolve("id");
    List<String> gen =
        algorithm.equals("rsa")
            ? List.of(sshKeygen, "-q", "-t", "rsa", "-b", "3072", "-N", "", "-C", "test", "-f", key.toString())
            : List.of(sshKeygen, "-q", "-t", "ed25519", "-N", "", "-C", "test", "-f", key.toString());
    Object[] made = run(gen, null);
    assertThat((int) made[0]).as((String) made[1]).isZero();
    Path data = dir.resolve("data.bin");
    Files.write(data, SignSmallHeapMain.random(5000));
    Object[] signed = run(List.of(sshKeygen, "-Y", "sign", "-f", key.toString(), "-n", "file", data.toString()), null);
    assertThat((int) signed[0]).as((String) signed[1]).isZero();
    String sig = Files.readString(dir.resolve("data.bin.sig"));
    // the OpenSSH private key file is read, and its public key is the .pub file's
    SigningKeys.Pair pair = SigningKeys.readPrivate(Files.readString(key), "The key");
    String pub = Files.readString(dir.resolve("id.pub")).strip();
    assertThat(SigningKeys.openSshPublic(pair.publicKey(), "test")).isEqualTo(pub);
    var verdict = Signatures.verifySsh(SigningKeys.readPublic(pub, "k"), Files.readAllBytes(data), sig, "file");
    assertThat(verdict.valid()).as(verdict.reason()).isTrue();
    assertThat(Signatures.verifySsh(pair.publicKey(), otherBytes(5000), sig, "file").valid()).isFalse();
  }
}
