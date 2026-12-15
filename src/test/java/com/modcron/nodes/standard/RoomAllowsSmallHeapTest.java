// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Split and HTML Extract ("Split on") on the smallest server: a JVM of 128 MB with the collector
 * the server image gives that heap, exiting on running out of memory. 10,000 parts behind a slow
 * node arrive once each and in order, and the server does not exit. Run: {@link RoomAllowsRun}.
 */
class RoomAllowsSmallHeapTest {
  static final long HEAP = 128L << 20;

  @ParameterizedTest
  @ValueSource(strings = {"split", "html", "js", "delay"})
  void tenThousandPartsArriveOnceAndInOrderAtTheSmallestServer(String kind) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + (HEAP >> 20) + "m"));
    cmd.addAll(ServerJvm.collectorFor(HEAP));
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            RoomAllowsRun.class.getName(),
            kind,
            "10000",
            kind.equals("html") ? "30" : "100"));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = kind + ", exit " + p.exitValue() + ": " + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out).as(what).contains((kind.equals("delay") ? "arrived 1500" : "arrived 10000") + " in-order true errors 0");
    System.out.println("SMALLHEAP room-allows " + kind + ": " + out.lines().filter(l -> l.startsWith("arrived")).toList());
  }
}
