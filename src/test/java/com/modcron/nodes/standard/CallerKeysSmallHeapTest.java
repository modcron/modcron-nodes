// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Callers need a key on the smallest heap (-Xmx128m, the JVM exiting on running out of memory):
 * two bodies at HTTP In's size limit at once from callers it does not know get 401 and nothing
 * goes into the flow; a known caller's body after them is let in; never an exit.
 */
class CallerKeysSmallHeapTest {
  @Test
  void bodiesAtTheLimitFromUnknownCallersGet401AndTheServerStaysUp() throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    Process p =
        new ProcessBuilder(
                java,
                "-Xmx128m",
                "-XX:+UseSerialGC",
                "-XX:TrimNativeHeapInterval=5000",
                "-XX:+ExitOnOutOfMemoryError",
                "-cp",
                System.getProperty("java.class.path"),
                CallerKeysSmallHeapMain.class.getName())
            .redirectErrorStream(true)
            .start();
    String out = Fork.output(p);
    List<String> lines =
        out.lines()
            .filter(
                l ->
                    l.startsWith("answered")
                        || l.startsWith("out ")
                        || l.startsWith("out of memory")
                        || l.startsWith("failed"))
            .toList();
    System.out.println("caller keys at -Xmx128m, exit " + p.exitValue() + ": " + lines);
    assertThat(p.exitValue()).as(out).isZero();
    assertThat(lines)
        .containsExactly("answered 401", "answered 401", "out 0", "answered 202", "out 1");
  }
}
