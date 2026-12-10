// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Large text and attachments through the nodes that encode, decode, encrypt, sign, hash, compress,
 * read and write them, on the smallest server's heap and collector (-Xmx128m, Serial, the JVM
 * exiting on running out of memory), in a flow as a server runs it (File Read → the node): a
 * result, or a refusal in words about memory, never an exit. Text with a character beyond Latin-1
 * on every line is held at two bytes a character; the same lines in ASCII at one.
 */
class TextSmallHeapTest {
  /** The whole output of the last forked run, for the words of a failed assertion. */
  static final ThreadLocal<String> LAST_OUTPUT = new ThreadLocal<>();

  static String run(String kase, String content, String mib) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx128m"));
    cmd.addAll(ServerJvm.collectorFor(128L << 20));
    // the image's options at this heap (they exit on running out of memory); the forked JVM checks
    // them itself (ServerJvm.requireImageCollector)
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            TextSmallHeapMain.class.getName(),
            kase,
            content,
            mib));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(10, TimeUnit.MINUTES)).isTrue();
    String what = kase + " " + content + " " + mib + " MiB, exit " + p.exitValue() + ": " + out;
    LAST_OUTPUT.set(what);
    assertThat(p.exitValue()).as(what).isZero();
    List<String> lines = out.lines().filter(l -> l.startsWith("done") || l.startsWith("refused") || l.startsWith("out of memory")).toList();
    assertThat(lines).as(what).hasSize(1);
    return lines.getFirst();
  }

  /** The sizes at which these took the server down. */
  @ParameterizedTest(name = "{0} {1} {2} MiB")
  @CsvSource({
    "encrypt-text, wide, 15.9",
    "encrypt-text, ascii, 15.9",
    "encrypt-attachment, random, 32",
    "encrypt-decrypt-attachment, random, 32",
    "sign-text, wide, 15.9",
    "compress-text, wide, 15.9",
    "decompress-to-text, wide, 15.9",
    "decompress-to-text, wide, 20",
    "file-read-text, wide, 18",
    // Ed25519 holds the data twice besides the exact copy it signs (the JDK's own): refused in
    // words on the smallest server, as before
    "sign-text, ascii, 15.9",
  })
  void aResultOrWords(String kase, String content, String mib) throws Exception {
    String line = run(kase, content, mib);
    if (line.equals("done")) return;
    // words: about memory, or a limit of the node's own; never the node crashing
    assertThat(line).as(LAST_OUTPUT.get()).startsWith("refused: ").doesNotContain("OutOfMemoryError").doesNotContain("crashed");
  }

  /**
   * Sizes the smallest server holds, File Read's default limit among them: no needless refusal.
   * (An alone reservation is judged against the old generation, about 62 MiB at 128 MB: 16.5 MiB
   * of wide text, 4 bytes a character with the builder, is past it and refused in words.)
   */
  @ParameterizedTest(name = "{0} {1} {2} MiB")
  @CsvSource({
    "encrypt-text, wide, 8",
    "encrypt-attachment, random, 15.9",
    "encrypt-decrypt-attachment, random, 15.9",
    "sign-text, wide, 12",
    "hash-text, wide, 15.9",
    "compress-text, ascii, 15.9",
    "decompress-to-text, ascii, 15.9",
    "file-read-text, wide, 15.9",
    "file-read-text, ascii, 20",
    "file-write-text, wide, 15.9",
  })
  void aResult(String kase, String content, String mib) throws Exception {
    assertThat(run(kase, content, mib)).as(LAST_OUTPUT.get()).isEqualTo("done");
  }
}
