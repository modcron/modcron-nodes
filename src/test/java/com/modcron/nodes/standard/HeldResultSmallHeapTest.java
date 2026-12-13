// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A result as large as a node's default limit allows waits in the next node's inbox (that node is
 * busy), and a second node then does the same work: on the smallest heap (-Xmx128m, the JVM exiting
 * on running out of memory) the JVM must not exit, and the second ends in a result or in words
 * about memory.
 */
class HeldResultSmallHeapTest {
  /** The JVM's whole output, once it has ended without exiting. */
  static String output(String mode) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        List.of(
            java,
            "-Xmx128m",
            "-XX:+UseSerialGC",
            "-XX:TrimNativeHeapInterval=5000",
            "-XX:+ExitOnOutOfMemoryError",
            "-cp",
            System.getProperty("java.class.path"),
            HeldResultSmallHeapMain.class.getName(),
            mode);
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    assertThat(p.exitValue()).as(mode + " ended without exiting; output: " + out).isZero();
    return out;
  }

  static List<String> run(String mode) throws Exception {
    String out = output(mode);
    List<String> lines = out.lines().filter(l -> l.startsWith("second") || l.startsWith("out of memory")).toList();
    assertThat(lines).as(mode + ": " + out).hasSize(1);
    assertThat(lines.getFirst()).as(mode).doesNotStartWith("out of memory");
    return lines;
  }

  static void resultOrWords(String line) {
    if (line.equals("second done")) return;
    assertThat(line).startsWith("second refused: ").containsIgnoringCase("memory");
  }

  @Test
  void zipHoldingAResultThatFitsThenAnotherUnzipAtOnceIsAResultOrWords() throws Exception {
    // three quarters of the default total: the most the smallest server gives one node alone
    resultOrWords(run("zip").getFirst());
  }

  /**
   * The whole default total is given to one node alone on the smallest server (after one asked
   * collection when the heap reads dirty), and waits in the next node's inbox; the second then does
   * the same work and ends in a result or words about memory, and the server stays up.
   */
  @Test
  void zipAskedForTheWholeDefaultTotalIsGivenAndTheServerStaysUp() throws Exception {
    String out = output("zip-default");
    assertThat(out).as(out).contains("first delivered; the inboxes hold ");
    List<String> second = out.lines().filter(l -> l.startsWith("second")).toList();
    assertThat(second).as(out).hasSize(1);
    resultOrWords(second.getFirst());
  }

  /**
   * Max unpacked size 100 MiB is more than this heap can ever give one node alone, so the unpack is
   * refused in words that name the memory, within 6 s (at most one collection gap of 5 s, never the
   * 30 s wait for room); the server stays up. The refusal comes from the later grow of the
   * reservation, whose words do not name Max unpacked size: they say what the server can give and
   * to lower the node's limit.
   */
  @Test
  void zipAskedForMoreThanTheHeapCanEverGiveIsRefusedInWordsAtOnce() throws Exception {
    String out = output("zip-over");
    List<String> lines = out.lines().filter(l -> l.startsWith("first")).toList();
    assertThat(lines).as(out).hasSize(1);
    assertThat(lines.getFirst())
        .startsWith("first refused: ")
        .containsIgnoringCase("memory")
        .contains("lower the node's limit");
  }

  @Test
  void fileReadHoldingItsLargestDefaultResultThenAnotherReadIsAResultOrWords() throws Exception {
    resultOrWords(run("file-read").getFirst());
  }
}
