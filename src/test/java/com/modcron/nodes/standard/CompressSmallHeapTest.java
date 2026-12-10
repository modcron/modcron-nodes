// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The Compress node at its defaults on the smallest heap (-Xmx128m, the JVM exiting on running out
 * of memory): every case ends in a result or a refusal in words about memory, never an exit. The
 * streams are 64 MiB each here; the measured 2 GiB each is the same test with {@code
 * -Dcompress.small-heap.bytes=2147483648}.
 */
class CompressSmallHeapTest {
  static final long STREAM_BYTES = Long.getLong("compress.small-heap.bytes", 64L << 20);

  /** The lines the forked JVM printed; fails when it did not end well. */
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
                CompressSmallHeapMain.class.getName()));
    cmd.addAll(List.of(args));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(4, TimeUnit.HOURS)).isTrue();
    List<String> lines =
        out.lines()
            .filter(
                l ->
                    l.startsWith("done")
                        || l.equals("held")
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

  /** The whole output of the last forked run, for the words of a failed assertion. */
  static final ThreadLocal<String> LAST_OUTPUT = new ThreadLocal<>();

  /** A result, or words about memory. */
  static void resultOrWords(String line) {
    if (line.startsWith("done")) return;
    // a timeout is no refusal, whatever words its node log holds
    assertThat(line).as(LAST_OUTPUT.get()).doesNotStartWith("refused: nothing came out");
    assertThat(line).as(LAST_OUTPUT.get()).startsWith("refused: ").containsIgnoringCase("memory");
  }

  @Test
  void decompressingJustUnderTheDefaultLargestResultIsAResultOrWords() throws Exception {
    String line = run("decompress").getFirst();
    resultOrWords(line);
    if (line.startsWith("done")) assertThat(line).isEqualTo("done in " + CompressSmallHeapMain.NEAR_LIMIT);
  }

  /** The node alone on the server is never refused for memory it holds itself (the alone rule). */
  @Test
  void a16MibResultIsDeliveredAt128m() throws Exception {
    assertThat(run("decompress-16").getFirst()).isEqualTo("done in " + (16 * Sizes.MIB));
  }

  @Test
  void twoDecompressesAtOnceAreResultsOrWords() throws Exception {
    List<String> lines = run("decompress-two");
    assertThat(lines.getFirst()).isEqualTo("two");
    assertThat(lines).hasSize(3);
    lines.stream().skip(1).forEach(CompressSmallHeapTest::resultOrWords);
  }

  /**
   * A result held downstream on purpose (in the next node's handler) while three more are made at
   * the default limit: the first of them waits in the next inbox, the rest are refused there in
   * words; the server never exits.
   */
  @Test
  void resultsMadeWhileAnEarlierOneIsHeldDownstreamAreResultsOrWords() throws Exception {
    List<String> lines = run("held", "3");
    assertThat(lines.getFirst()).isEqualTo("held");
    assertThat(lines.getLast()).isEqualTo("finished");
    assertThat(lines).hasSize(5);
    assertThat(lines.get(1)).isEqualTo("done (waiting in the holder's inbox)");
    lines.subList(1, 4).forEach(CompressSmallHeapTest::resultOrWords);
  }

  @Test
  void compressingAnAttachmentThatDoesNotCompressIsAResultOrWords() throws Exception {
    resultOrWords(run("compress").getFirst());
  }

  @Test
  void twoStreamsAtOnceAreCompressedAndDecompressedByteForByte() throws Exception {
    Path area = Files.createTempDirectory("compress-small-heap");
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
