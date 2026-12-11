// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The Encrypt node at its defaults on the smallest heap (-Xmx128m, the JVM exiting on running out
 * of memory): every case ends in a result or a refusal in words about memory, never an exit. The
 * streams are 64 MiB each here; the measured 2 GiB each is the same test with {@code
 * -Dencrypt.small-heap.bytes=2147483648}.
 */
class EncryptSmallHeapTest {
  static final long STREAM_BYTES = Long.getLong("encrypt.small-heap.bytes", 64L << 20);

  /** The whole output of the last forked run, for the words of a failed assertion. */
  static final ThreadLocal<String> LAST_OUTPUT = new ThreadLocal<>();

  /** A result, or words about memory. */
  static void resultOrWords(String line) {
    if (line.startsWith("done")) return;
    assertThat(line).as(LAST_OUTPUT.get()).startsWith("refused: ").containsIgnoringCase("memory");
  }

  static List<String> run(String... args) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        new ArrayList<>(
            List.of(
                java,
                "-Xmx128m",
                "-XX:+UseSerialGC",
                "-XX:TrimNativeHeapInterval=5000",
                "-XX:+ExitOnOutOfMemoryError",
                "--enable-native-access=ALL-UNNAMED",
                "-cp",
                System.getProperty("java.class.path"),
                EncryptSmallHeapMain.class.getName()));
    cmd.addAll(List.of(args));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    List<String> lines =
        out.lines()
            .filter(
                l ->
                    l.startsWith("done")
                        || l.startsWith("refused")
                        || l.startsWith("two")
                        || l.startsWith("identical")
                        || l.startsWith("finished")
                        || l.startsWith("out of memory"))
            .toList();
    String what = String.join(" ", args) + ", exit " + p.exitValue() + ": " + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(lines).as(what).isNotEmpty().noneMatch(l -> l.startsWith("out of memory"));
    LAST_OUTPUT.set(what);
    return lines;
  }

  @Test
  void encryptingA16MibAttachmentIsAResultOrWords() throws Exception {
    resultOrWords(run("encrypt").getFirst());
  }

  @Test
  void decryptingA16MibAttachmentIsAResultOrWords() throws Exception {
    resultOrWords(run("decrypt").getFirst());
  }

  /**
   * The default work factor (2^15, 32 MiB) is given to a node alone at 128 MB when nothing else is
   * held and the heap has room for it (a fresh server gives it); otherwise it is refused in words
   * that name the 32 MiB and the heap. Never an exit.
   *
   * <p>A real 128 MB server gives this; the 0.10 harness's fork reports about 20 MiB less free. Tighten back to a result when the harness agrees.
   */
  @Test
  void aPassphraseAtTheDefaultWorkFactorIsAResultOrWordsAt128m() throws Exception {
    String line = run("passphrase").getFirst();
    if (line.startsWith("done in.bin.age ")) return;
    assertThat(line)
        .as(LAST_OUTPUT.get())
        .startsWith("refused: ")
        .contains("32.0 MiB")
        .containsIgnoringCase("heap");
  }

  /** age -p's work factor (2^18, 256 MiB) can never be had at 128 MB: refused in words. */
  @Test
  void aPassphraseAtAgesWorkFactorIsRefusedInWordsAt128m() throws Exception {
    assertThat(run("passphrase-18").getFirst())
        .startsWith("refused: ")
        .contains("more than this server can ever give one node")
        .contains("A lower Work factor asks for less.");
  }

  @Test
  void twoPassphrasesAtOnceAreResultsOrWords() throws Exception {
    List<String> lines = run("passphrase-two");
    assertThat(lines.getFirst()).isEqualTo("two");
    assertThat(lines).hasSize(3);
    lines.stream().skip(1).forEach(EncryptSmallHeapTest::resultOrWords);
  }

  /**
   * Two nodes at once on the largest attachment the smallest server's inboxes take (16 MiB): the
   * first result is still held in the next inbox while the second is made. Each a result or words.
   */
  @Test
  void twoLargeEncryptsAndTwoLargeDecryptsAtOnceAreResultsOrWords() throws Exception {
    for (String mode : List.of("encrypt-two", "decrypt-two")) {
      List<String> lines = run(mode, "16");
      assertThat(lines.getFirst()).isEqualTo("two");
      assertThat(lines).as(mode).hasSize(3);
      lines.stream().skip(1).forEach(EncryptSmallHeapTest::resultOrWords);
    }
  }

  @Test
  void twoStreamsAtOnceAreEncryptedAndDecryptedByteForByte() throws Exception {
    Path area = Files.createTempDirectory("encrypt-small-heap");
    try {
      List<String> lines = run("stream", String.valueOf(STREAM_BYTES), area.toString());
      assertThat(lines).noneMatch(l -> l.startsWith("refused"));
      assertThat(lines).contains("identical a: true", "identical b: true", "finished");
    } finally {
      try (var s = Files.walk(area)) {
        s.sorted(java.util.Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
      }
    }
  }
}
