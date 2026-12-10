// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Watchdogs on the smallest server: a JVM of its own with a heap of 128 MB and the options the
 * image runs at that heap (its collector, exiting if it runs out of memory), each main checking
 * them with {@link ServerJvm#requireImageCollector()}.
 */
class WatchdogSmallHeapTest {
  static final long HEAP = 128L << 20;

  /** Runs {@code main} with these arguments in a JVM of the smallest server; returns what it printed. */
  static String run(Class<?> main, String... args) throws Exception {
    List<String> cmd = new ArrayList<>();
    cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    cmd.add("-Xmx" + (HEAP >> 20) + "m");
    cmd.addAll(ServerJvm.collectorFor(HEAP));
    cmd.add("--enable-native-access=ALL-UNNAMED");
    cmd.addAll(List.of("-cp", System.getProperty("java.class.path"), main.getName()));
    cmd.addAll(List.of(args));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).as("finished").isTrue();
    assertThat(p.exitValue()).as("exit code; output:\n" + out).isZero();
    return out;
  }

  static final int SILENCES = 50;

  /**
   * Two at once with Repeat on, one holding the largest last message it keeps (a payload text and
   * an attachment, at the most a Watchdog keeps): every silence carries that message without
   * copying it, so the live heap does not grow with the silences.
   */
  @Test
  void twoAtOnceOneHoldingTheLargestMessageItKeepsRunAt128Mb() throws Exception {
    String out = run(WatchdogSmallHeapMain.class, String.valueOf(SILENCES));
    int text = WatchdogSmallHeapMain.textChars();
    int attachment = WatchdogSmallHeapMain.attachmentBytes();
    assertThat(out).as(out).contains("large: " + SILENCES + " " + text + " " + attachment + " true");
    // the largest message it keeps, by its own estimate: within the most it may keep
    long keep = (long) (Watchdog.MAX_KEEP_KIB * 1024);
    long held = Long.parseLong(out.lines().filter(l -> l.startsWith("held: ")).findFirst().orElseThrow().split(" ")[1]);
    assertThat(held).as(out).isLessThanOrEqualTo(keep).isGreaterThan(keep - attachment);
    assertThat(out).as(out).contains("small: " + SILENCES).contains("errors: 0");
    long grew =
        Long.parseLong(out.lines().filter(l -> l.startsWith("grew: ")).findFirst().orElseThrow().substring(6));
    // silences carry the held message, never a copy: what fifty of them add is below one copy of it
    assertThat(grew).as(out).isLessThan(held);
    System.out.println("SMALLHEAP watchdog: " + out.lines().filter(l -> l.matches("(large|small|grew): .*")).toList());
  }

  /** Ten flows at once, each Watchdog fed a large message. */
  static final int MANY = 10;

  /**
   * Ten Watchdogs on one small server, keeping the most they may (1 MiB), each fed a text of a
   * tenth of the heap (one after another, so that only what they keep stays): all of them held at
   * once would fill the heap and end the server. Each passes
   * its message on and says it is silent, with lastKept false and no last; an eleventh, fed a
   * small text, keeps it and carries it. The JVM never exits.
   */
  @Test
  void tenAtOnceEachFedALargeMessageNeverEndTheServer() throws Exception {
    String out = run(WatchdogManyMain.class, String.valueOf(MANY), "heap", String.valueOf(Watchdog.MAX_KEEP_KIB));
    assertThat(out).as(out).contains("done").contains("errors: []");
    List<String> silent = out.lines().filter(l -> l.startsWith("silent ")).toList();
    // none of the large ones is kept, at the most a Watchdog keeps; the small one is
    assertThat(silent.stream().filter(l -> l.matches("silent \\d+: .*")).toList())
        .as(out)
        .hasSize(MANY)
        .allSatisfy(l -> assertThat(l).endsWith(": not kept"));
    assertThat(silent).as(out).contains("silent small: kept").hasSize(MANY + 1);
    System.out.println("SMALLHEAP watchdog many: " + silent);
  }
}
