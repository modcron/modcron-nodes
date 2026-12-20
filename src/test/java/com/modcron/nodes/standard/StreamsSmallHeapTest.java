// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The small-heap rule for streams, at 128 MB with {@code -XX:+ExitOnOutOfMemoryError}: two flows
 * at once, each File Read (stream) → Stream Buffer (split) → a slow node, the same through a
 * Delay, and each File Read (stream) → File Write (stream). Every line arrives, every byte is
 * written, the live heap stays flat, and the JVM does not exit. The files are 64 MiB each here; the rule's 2 GiB each is the
 * same test with {@code -Dstreams.small-heap.bytes=2147483648} (README: the measured run).
 */
class StreamsSmallHeapTest {
  static final long BYTES = Long.getLong("streams.small-heap.bytes", 64L << 20);

  static List<String> run(String kind) throws Exception {
    Path area = Files.createTempDirectory("streams-small-heap");
    try {
      String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
      Process p =
          new ProcessBuilder(
                  List.of(
                      java,
                      "-Xmx128m",
                      "-XX:+UseSerialGC",
                      "-XX:TrimNativeHeapInterval=5000",
                      "-XX:+ExitOnOutOfMemoryError",
                      "--enable-native-access=ALL-UNNAMED",
                      "-cp",
                      System.getProperty("java.class.path"),
                      StreamsSmallHeapMain.class.getName(),
                      kind,
                      String.valueOf(BYTES),
                      "128",
                      area.toString()))
              .redirectErrorStream(true)
              .start();
      String out = Fork.output(p);
      System.out.println("STREAMS SMALL HEAP " + kind + " " + BYTES + ":\n" + out);
      assertThat(p.exitValue()).as("exit code; output:\n" + out).isZero();
      assertThat(out).contains("finished");
      return out.lines().toList();
    } finally {
      try (var s = Files.walk(area)) {
        s.sorted(java.util.Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
      }
    }
  }

  /**
   * Two files of pieces of the largest size Stream Buffer allows (16 MB), each piece sent on as an
   * attachment, at once at 128 MB: every piece arrives or the stream ends in words, never an exit.
   */
  @Test
  void twoFilesOfTheLargestPiecesAsAttachmentsAt128MbArriveOrEndInWords() throws Exception {
    List<String> out = run("pieces");
    long lines = BYTES / (StreamBuffer.MAX_LARGEST_PIECE + 1);
    boolean words = out.stream().anyMatch(l -> l.startsWith("error: "));
    boolean all =
        out.contains("lines a: " + lines + " of " + lines)
            && out.contains("lines b: " + lines + " of " + lines);
    assertThat(words || all).as(String.join("\n", out)).isTrue();
  }

  static long liveMib(List<String> lines, String which) {
    String l = lines.stream().filter(x -> x.startsWith("live heap MB:")).findFirst().orElseThrow();
    var m = java.util.regex.Pattern.compile(which + " (\\d+)").matcher(l);
    assertThat(m.find()).isTrue();
    return Long.parseLong(m.group(1));
  }

  @Test
  void twoSplitFlowsWithASlowNodeAt128MbCountEveryLineAndStayFlat() throws Exception {
    List<String> out = run("split");
    long lines = BYTES / StreamsSmallHeapMain.LINE;
    assertThat(out).contains("lines a: " + lines + " of " + lines, "lines b: " + lines + " of " + lines);
    assertThat(out).noneMatch(l -> l.startsWith("error: "));
    assertThat(out.stream().filter(l -> l.equals("ended: ended"))).hasSize(4);
    // flat: the live heap's peak stays well inside the heap, whatever the files' size
    assertThat(liveMib(out, "peak")).isLessThan(100);
  }

  @Test
  void twoSplitFlowsThroughADelayAt128MbCountEveryLine() throws Exception {
    List<String> out = run("split-delay");
    long lines = BYTES / StreamsSmallHeapMain.LINE;
    assertThat(out).contains("lines a: " + lines + " of " + lines, "lines b: " + lines + " of " + lines);
    assertThat(out).noneMatch(l -> l.startsWith("error: "));
    assertThat(out.stream().filter(l -> l.equals("ended: ended"))).hasSize(4);
    assertThat(liveMib(out, "peak")).isLessThan(100);
  }

  @Test
  void twoCopiesFileReadToFileWriteAt128MbWriteEveryByte() throws Exception {
    List<String> out = run("copy");
    long bytes = BYTES / StreamsSmallHeapMain.LINE * StreamsSmallHeapMain.LINE;
    assertThat(out)
        .contains("written a-copy.txt: " + bytes + " of " + bytes, "written b-copy.txt: " + bytes + " of " + bytes);
    assertThat(out).noneMatch(l -> l.startsWith("error: "));
    assertThat(liveMib(out, "peak")).isLessThan(100);
  }

  @Test
  @org.junit.jupiter.api.Tag("slow") // a one-time proof, 64 MiB through JS: not in the quick run
  void twoFilesThroughStreamBufferAFunctionAndStreamCollectAt128MbComeOutByteForByte() throws Exception {
    List<String> out = run("collect");
    long bytes = BYTES / StreamsSmallHeapMain.LINE * StreamsSmallHeapMain.LINE;
    assertThat(out)
        .contains("written a-copy.txt: " + bytes + " of " + bytes, "written b-copy.txt: " + bytes + " of " + bytes);
    assertThat(out).contains("identical a: true", "identical b: true");
    assertThat(out).noneMatch(l -> l.startsWith("error: "));
    assertThat(out.stream().filter(l -> l.equals("ended: ended"))).hasSize(8);
    assertThat(liveMib(out, "peak")).isLessThan(100);
  }
}
