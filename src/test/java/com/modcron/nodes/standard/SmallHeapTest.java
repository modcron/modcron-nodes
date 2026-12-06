// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The CSV node at the smallest heap a server is supported with (128 MB): two nodes of
 * the type at once, with their default settings, each given a valid document at (and below) the
 * size limit of 16 MiB. Each is read or refused in words; the JVM never runs out of memory.
 */
class SmallHeapTest {
  /** Runs two parses at once in a JVM with 128 MB; returns what each printed. */
  static List<String> run(String kind, long bytes) throws Exception {
    return run(kind, bytes, 128);
  }

  static List<String> run(String kind, long bytes, int heapMib) throws Exception {
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    Process p =
        new ProcessBuilder(
                List.of(
                    java,
                    "-Xmx" + heapMib + "m",
                    "-XX:+ExitOnOutOfMemoryError",
                    "--enable-native-access=ALL-UNNAMED",
                    "-cp",
                    System.getProperty("java.class.path"),
                    SmallHeapMain.class.getName(),
                    kind,
                    String.valueOf(bytes),
                    String.valueOf(heapMib)))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).as("finished").isTrue();
    assertThat(p.exitValue())
        .as(kind + " " + bytes + " bytes, two at once, at " + heapMib + " MB: exit code; output:\n" + out)
        .isZero();
    assertThat(out).contains("answers: 2");
    List<String> lines =
        out.lines().filter(l -> l.equals("read") || l.startsWith("refused: ")).toList();
    assertThat(lines).as(out).hasSize(2);
    System.out.println("SMALLHEAP " + kind + " " + bytes + ": " + lines);
    return lines;
  }

  static void check(String kind) throws Exception {
    long limit = (16L << 20);
    for (long bytes : new long[] {1 << 20, 4 << 20, limit}) {
      for (String line : run(kind, bytes)) {
        assertThat(line)
            .as(kind + " " + bytes)
            .satisfiesAnyOf(
                l -> assertThat(l).isEqualTo("read"),
                l -> assertThat(l).startsWith("refused: ").containsAnyOf("memory", "bytes"));
      }
    }
  }

  @Test
  void csvTwoAtOnceAtTheSizeLimitAt128MbReadsOrRefusesInWords() throws Exception {
    check("csv");
  }
}
