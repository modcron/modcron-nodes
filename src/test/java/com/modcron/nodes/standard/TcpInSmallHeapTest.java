// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Limit test, in a JVM of its own with a heap of 128 MiB that ends on the first out-of-memory
 * error: 120 connections, each sending a frame of the largest size (64 KiB, the default), while the
 * flow behind TCP In cannot take any, with every setting at its default. It measures one thing:
 * whether the JVM is still running at the end, and that the connections turned away are counted.
 */
class TcpInSmallHeapTest {
  static String run(int connections, boolean relieve, String extra, Path log) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        new java.util.ArrayList<>(
            List.of(
                java,
                "-Xmx128m",
                "-XX:+UseSerialGC",
                "-XX:TrimNativeHeapInterval=5000",
                "-XX:+ExitOnOutOfMemoryError",
                "--enable-native-access=ALL-UNNAMED",
                "--add-opens",
                "java.base/java.lang=ALL-UNNAMED",
                "-cp",
                System.getProperty("java.class.path"),
                TcpInSmallHeapMain.class.getName(),
                Integer.toString(connections)));
    if (relieve) cmd.add("relieve");
    if (extra != null) cmd.add(extra);
    Process p =
        new ProcessBuilder(cmd)
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .directory(new File("."))
            .start();
    if (!p.waitFor(180, TimeUnit.SECONDS)) {
      p.destroyForcibly();
      throw new AssertionError("the JVM did not end within 180 s:\n" + Files.readString(log));
    }
    return p.exitValue() + "\n" + Files.readString(log);
  }

  static long figure(String output, String name) {
    Matcher m = Pattern.compile(name + "=(\\d+)").matcher(output);
    assertThat(m.find()).as(name + " in:\n" + output).isTrue();
    return Long.parseLong(m.group(1));
  }

  /**
   * Limit test at the defaults: 120 connections each sending a frame at the cap, the flow behind.
   * The node takes 16; the other 104 are turned away at once and counted.
   */
  @Test
  void limitTestAHundredAndTwentyConnectionsEachSendingAFrameAtTheCapWhileTheFlowIsBehind()
      throws Exception {
    Path log = Files.createTempFile("tcp-in-small-heap", ".log");
    try {
      String out = run(120, false, null, log);
      assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
      assertThat(figure(out, "open")).isLessThanOrEqualTo(16);
      assertThat(figure(out, "refusedConnections")).isGreaterThanOrEqualTo(104);
    } finally {
      Files.deleteIfExists(log);
    }
  }

  /**
   * Limit test: the same, then the flow catches up and every frame of an open connection arrives.
   */
  @Test
  void limitTestTheSameAndThenTheFlowCatchesUpAndNothingOfWhatWasTakenIsLost() throws Exception {
    Path log = Files.createTempFile("tcp-in-small-heap", ".log");
    try {
      String out = run(120, true, null, log);
      assertThat(out).startsWith("0\n").contains("SURVIVED");
      Matcher m = Pattern.compile("RELIEVED taken=(\\d+) of (\\d+)").matcher(out);
      assertThat(m.find()).as(out).isTrue();
      assertThat(m.group(1)).isEqualTo(m.group(2));
    } finally {
      Files.deleteIfExists(log);
    }
  }

  /**
   * Limit test: the node's Max connections raised to the socket's 100 (the most it may ask for):
   * the server's memory for connections turns the rest away before the heap is at risk.
   */
  @Test
  void limitTestMaxConnectionsAtTheSocketsHundredStillLeavesTheHeapAlone() throws Exception {
    Path log = Files.createTempFile("tcp-in-small-heap", ".log");
    try {
      String out = run(120, false, "max=100", log);
      assertThat(out).startsWith("0\n").contains("SURVIVED");
      assertThat(figure(out, "refusedConnections")).isGreaterThanOrEqualTo(20);
    } finally {
      Files.deleteIfExists(log);
    }
  }
}
