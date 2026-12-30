// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * File Watch's default bound of waiting changes on the smallest heap (-Xmx128m, the JVM exiting on
 * running out of memory): more changes than may wait are refused by a flow with no room; the JVM does
 * not exit, the alarm says how many were dropped, and once there is room exactly the bound's worth
 * is taken.
 */
class FileWatchSmallHeapTest {
  @Test
  void theDefaultBoundOfWaitingChangesHoldsOnTheSmallestHeap() throws Exception {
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
            FileWatchSmallHeapMain.class.getName());
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    assertThat(p.exitValue()).as("ended without exiting; output: " + out).isZero();
    assertThat(out).as(out).contains("taken " + FileWatch.MOST_WAITING + "\n");
    assertThat(out).as(out).contains("said dropped: true");
  }
}
