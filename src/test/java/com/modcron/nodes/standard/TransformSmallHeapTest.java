// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Transform (and HTTP Request's parsed answer) on the smallest server: a JVM of 128 MB with the
 * collector the server image gives that heap, exiting on running out of memory, on the smallest
 * server's shares. Each case is shaped as a file of that size read and handed on; each ends in a
 * result or a refusal in words about memory, never an exit. The forked JVM checks its own heap
 * and collector ({@code ServerJvm.requireImageCollector()}) before anything else. Modes and inputs:
 * {@link TransformSmallHeapMain}.
 */
class TransformSmallHeapTest {
  static final long HEAP = 128L << 20;

  /** The lines the forked JVM printed for each message; fails when it did not end well. */
  /** What the last {@link #run} printed, whole. */
  static String lastOut;

  static List<String> run(String... args) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + (HEAP >> 20) + "m"));
    cmd.addAll(ServerJvm.collectorFor(HEAP));
    String extra = System.getProperty("transform.small-heap.jvm", "");
    if (!extra.isBlank()) cmd.addAll(List.of(extra.strip().split("\\s+"))); // e.g. a GC log, by hand
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            TransformSmallHeapMain.class.getName()));
    cmd.addAll(List.of(args));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    lastOut = out;
    String what = String.join(" ", args) + ", exit " + p.exitValue() + ": " + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out).as(what).contains("collector: Copy, MarkSweepCompact");
    List<String> lines =
        out.lines()
            .filter(l -> l.startsWith("result") || l.startsWith("refused") || l.startsWith("out of memory"))
            .toList();
    int n = args.length > 2 ? Integer.parseInt(args[2]) : 1;
    assertThat(lines).as(what).hasSize(n).noneMatch(l -> l.startsWith("out of memory"));
    System.out.println("SMALLHEAP transform " + String.join(" ", args) + ": " + lines);
    for (String l : lines) {
      if (l.startsWith("result: ")) continue;
      assertThat(l).as(what).doesNotContain("nothing came out");
      assertThat(l).as(what).startsWith("refused");
      if (!l.contains("more than Largest JSON answer") && !l.contains("kept as text"))
        assertThat(l).as(what).containsIgnoringCase("memory");
    }
    return lines;
  }

  static void allResults(List<String> lines) {
    assertThat(lines).allSatisfy(l -> assertThat(l).startsWith("result: "));
  }

  // ---------------------------------------------------------------- JSON text to value and back

  @Test
  void markdownAtTheLimitTwoAtOnceIsAResultOrWords() throws Exception {
    allResults(run("markdown-marks", "0", "2"));
    allResults(run("markdown-mixed", "0", "2"));
  }

  @Test
  void jsonParseOfAListOfSmallRecordsIsAResultOrWords() throws Exception {
    // 1 MB (alone and two at once): results before the help followed a server that has run a
    // while; refused there
    run("json-parse", "1");
    run("json-parse", "1", "2");
    run("json-parse", "4");
    run("json-parse", "8");
    run("json-parse", "3", "2");
    run("json-parse", "2", "2");
  }

  /** The size the help states for the smallest server once it has run a while, two at once. */
  @Test
  void jsonParseOfThreeQuartersOfAMbStillGivesAResultTwiceAtOnce() throws Exception {
    allResults(run("json-parse", "0.75", "2"));
  }

  /** A list of short texts holds its texts once, not in every copy: 2 MiB is a value. */
  @Test
  void jsonParseOfAListOfTextsOfTwoMibIsAResult() throws Exception {
    allResults(run("json-parse-texts", "2"));
  }

  /** Lists of lists hold most in lists, copied with the message: counted so, never an exit. */
  @Test
  void jsonParseOfNestedListsIsAResultOrWords() throws Exception {
    run("json-parse-nested", "0.25");
    run("json-parse-nested", "0.5");
    run("json-parse-nested", "1");
    run("json-parse-nested", "0.5", "2");
  }

  @Test
  void jsonStringifyOfALargeValueIsAResultOrWords() throws Exception {
    run("json-stringify-text", "16");
    run("json-stringify-text", "12", "2");
  }

  // ---------------------------------------------------------------- base64 and attachments

  @Test
  void textOutsideLatin1ToBase64OrAnAttachmentIsAResultOrWords() throws Exception {
    run("base64-encode", "15.9", "2");
    run("base64-encode", "20");
    run("text-to-attachment", "15.9", "2");
    run("text-to-attachment", "20");
  }

  @Test
  void largeAttachmentsAndBase64ToTextAreAResultOrWords() throws Exception {
    // 8 MB twice at once: results before the tests followed a server that has run a while;
    // refused there
    run("attachment-to-base64", "8", "2");
    run("attachment-to-base64", "32");
    run("base64-decode", "20");
    run("attachment-to-text", "20");
    run("attachment-to-text", "32");
  }

  /**
   * Sizes with room to spare: what is given alone depends on the live heap at that moment, which
   * includes this JVM's own garbage from building the input, so a size at the edge is a result in
   * one run and words in another (both fine; neither is tested here).
   */
  @Test
  void theSizesThatFitStillGiveResults() throws Exception {
    allResults(run("text-to-attachment-ascii", "15.9"));
    allResults(run("text-to-attachment", "8", "2"));
    allResults(run("base64-encode", "4", "2"));
    allResults(run("attachment-to-base64", "6", "2"));
    allResults(run("attachment-to-text", "4", "2"));
    allResults(run("attachment-to-text-ascii", "8"));
  }

  @Test
  void jsonStringifyOfThreeMibStillGivesAResultTwiceAtOnce() throws Exception {
    allResults(run("json-stringify-text", "3", "2"));
    allResults(run("json-stringify", "1"));
  }
}
