// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Two Execute Script nodes at once on the smallest heap (-Xmx128m, the JVM exiting on running out
 * of memory), each with a script printing far past the output limit: a result with truncated,
 * never an exit.
 */
class ExecuteScriptSmallHeapTest {
  static List<String> run(int heapMib, int nodes) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    Process p =
        new ProcessBuilder(
                java, "-Xmx" + heapMib + "m", "-XX:+UseSerialGC", "-XX:TrimNativeHeapInterval=5000", "-XX:+ExitOnOutOfMemoryError", "-cp",
                System.getProperty("java.class.path"), ExecuteScriptSmallHeapMain.class.getName(), String.valueOf(nodes))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as("exit, output: " + out).isZero();
    return out.lines().filter(l -> l.startsWith("result") || l.startsWith("refused") || l.startsWith("out of memory") || l.equals("done")).toList();
  }

  @Test
  void twoAtOnceAt128MibGiveTruncatedResultsNeverAnExit() throws Exception {
    List<String> lines = run(128, 2);
    assertThat(lines).containsExactly(
        "result truncated=true stdout=" + 1024 * 1024,
        "result truncated=true stdout=" + 1024 * 1024,
        "done");
  }

  @Test
  void oneAlone() throws Exception {
    assertThat(run(128, 1)).containsExactly("result truncated=true stdout=" + 1024 * 1024, "done");
  }
}
