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
  static List<String> run(String mode) throws Exception {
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
  void zipHoldingItsLargestDefaultResultThenAnotherUnzipAtOnceIsAResultOrWords() throws Exception {
    resultOrWords(run("zip").getFirst());
  }

  @Test
  void fileReadHoldingItsLargestDefaultResultThenAnotherReadIsAResultOrWords() throws Exception {
    resultOrWords(run("file-read").getFirst());
  }
}
