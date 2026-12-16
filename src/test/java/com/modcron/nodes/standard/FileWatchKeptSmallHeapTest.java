// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * What File Watch keeps at a stop takes a small part of the server's one context share, on the
 * smallest heap (-Xmx128m, the JVM exiting on running out of memory): with 10,050 changes refused
 * and waiting, the kept value is counted at no more than 256 KB (under a tenth of the share),
 * another node may still write half the share, and the next start offers what was kept.
 */
class FileWatchKeptSmallHeapTest {
  @Test
  void whatAStopKeepsLeavesTheContextShareToTheRest() throws Exception {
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
            FileWatchKeptSmallHeapMain.class.getName());
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    assertThat(p.exitValue()).as("ended without exiting; output: " + out).isZero();
    Matcher m = Pattern.compile("kept bytes (\\d+) of share (\\d+)").matcher(out);
    assertThat(m.find()).as(out).isTrue();
    long kept = Long.parseLong(m.group(1));
    long share = Long.parseLong(m.group(2));
    assertThat(kept).as(out).isPositive().isLessThanOrEqualTo(256 * 1024).isLessThan(share / 10);
    assertThat(out).as(out).contains("other set: ok");
    assertThat(out).as(out).containsPattern("log: [0-9,]+ changes wait for the flow: they are kept");
    assertThat(out).as(out).contains("more than this node keeps over a stop (at most 1,000 changes or 256 KB).");
    assertThat(out).as(out).containsPattern("log: [0-9,]+ changes kept from before the node stopped");
  }
}
