// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The File node at the smallest heap a server is supported with (128 MB, the JVM exiting on running
 * out of memory): two copies at once of a file of 256 MiB, twice the heap, and a move that
 * onto a taken name; every byte arrives and the JVM does not exit.
 */
class FileOpsSmallHeapTest {
  @Test
  void aLargeFileIsCopiedTwiceAtOnceAt128Mb() throws Exception {
    Path area = Files.createTempDirectory("file-ops-small-heap");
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
                      FileOpsSmallHeapMain.class.getName(),
                      area.toString(),
                      String.valueOf(256L << 20)))
              .redirectErrorStream(true)
              .start();
      String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      assertThat(p.waitFor(10, TimeUnit.MINUTES)).as("finished").isTrue();
      assertThat(p.exitValue()).as("exit code; output:\n" + out).isZero();
      assertThat(out).contains("copied 2", "numbered 1", "sizes ok");
    } finally {
      try (var s = Files.walk(area)) {
        s.sorted(java.util.Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
      }
    }
  }
}
