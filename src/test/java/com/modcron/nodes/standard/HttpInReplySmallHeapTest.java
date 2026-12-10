// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * HTTP In's reply connector on the smallest heap (-Xmx128m, the JVM exiting on running out of
 * memory): answers of the largest body a listener for flows takes, two at once, each end in an
 * answer, never an exit.
 */
class HttpInReplySmallHeapTest {
  static List<String> run(int heapMib, String mode) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        List.of(
            java,
            "-Xmx" + heapMib + "m",
            "-XX:+UseSerialGC",
            "-XX:TrimNativeHeapInterval=5000",
            "-XX:+ExitOnOutOfMemoryError",
            "-cp",
            System.getProperty("java.class.path"),
            HttpInReplySmallHeapMain.class.getName(),
            mode);
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).isTrue();
    List<String> lines =
        out.lines()
            .filter(l ->
                l.startsWith("answered") || l.startsWith("out of memory") || l.startsWith("failed"))
            .toList();
    assertThat(lines)
        .as(mode + " at -Xmx" + heapMib + "m, exit " + p.exitValue() + ": " + out)
        .isNotEmpty();
    assertThat(lines).as(mode).allMatch(l -> l.startsWith("answered"));
    return lines;
  }

  static final String FULL =
      "answered 200 "
          + HttpInReplySmallHeapMain.BODY_LIMIT
          + " "
          + HttpInReplySmallHeapMain.BODY_LIMIT;

  @Test
  void oneAnswerAtTheBodyLimitAt128m() throws Exception {
    assertThat(run(128, "one-text")).containsExactly(FULL);
  }

  @Test
  void twoAnswersAtTheBodyLimitAtOnceAt128m() throws Exception {
    assertThat(run(128, "two-text")).containsExactly(FULL, FULL);
  }

  @Test
  void twoJsonAnswersAtTheBodyLimitAtOnceAt128m() throws Exception {
    // an object payload: the body is its JSON text, a little over the 8 MiB of the data in it
    assertThat(run(128, "two-json")).hasSize(2).allMatch(l -> l.startsWith("answered 200 "));
  }
}
