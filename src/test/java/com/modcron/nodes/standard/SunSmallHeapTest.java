// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Schedule in mode sun at its default settings, in a JVM with 128 MB (the smallest heap a server is
 * supported with). It is trivially small, but it is run.
 */
class SunSmallHeapTest {
  @Test
  void sunAtTheDefaultsRunsAt128Mb() throws Exception {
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
                    SunSmallHeapMain.class.getName()))
            .redirectErrorStream(true)
            .start();
    String out = Fork.output(p);
    assertThat(p.exitValue()).as("exit code; output:\n" + out).isZero();
    assertThat(out).contains("answers: ");
  }
}
