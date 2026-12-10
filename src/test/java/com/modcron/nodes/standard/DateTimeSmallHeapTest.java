// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** The node at its defaults on the smallest heap: a result, and the JVM does not exit. */
class DateTimeSmallHeapTest {
  @Test
  void theNodeAtItsDefaultsGivesItsResultAtTheSmallestHeap() throws Exception {
    assertThat(firstLine("-Xmx128m")).matches("result 2026-06-15T14:30:00(Z|[+-]\\d\\d:\\d\\d)");
  }

  /** The JVM's own zone is far from the server's: the node reads the server's, never the JVM's. */
  @Test
  void theJvmsOwnTimeZoneIsNeverRead() throws Exception {
    assertThat(firstLine("-Duser.timezone=Pacific/Kiritimati", "Europe/London"))
        .isEqualTo("result 2026-06-15T14:30:00+01:00");
  }

  static String firstLine(String jvmOption, String... args) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> command =
        new java.util.ArrayList<>(
            List.of(
                java,
                jvmOption,
                "-XX:+UseSerialGC",
                "-XX:TrimNativeHeapInterval=5000",
                "-XX:+ExitOnOutOfMemoryError",
                "-cp",
                System.getProperty("java.class.path"),
                DateTimeSmallHeapMain.class.getName()));
    command.addAll(List.of(args));
    Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(120, TimeUnit.SECONDS)).isTrue();
    return out.lines().findFirst().orElse("(no output; exit " + p.exitValue() + ")");
  }
}
