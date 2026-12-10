// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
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
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).isTrue();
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
   * The default total is more than the smallest server can give one node alone, so a result of
   * that size is refused in words that name the memory and the setting; the server stays up.
   */
  @Test
  void zipAskedForTheWholeDefaultTotalIsRefusedInWordsAndTheServerStaysUp() throws Exception {
    String out = output("zip-default");
    List<String> lines = out.lines().filter(l -> l.startsWith("first")).toList();
    assertThat(lines).as(out).hasSize(1);
    assertThat(lines.getFirst())
        .startsWith("first refused: ")
        .containsIgnoringCase("memory")
        .contains("Max unpacked size");
  }

  @Test
  void fileReadHoldingItsLargestDefaultResultThenAnotherReadIsAResultOrWords() throws Exception {
    resultOrWords(run("file-read").getFirst());
  }
}
