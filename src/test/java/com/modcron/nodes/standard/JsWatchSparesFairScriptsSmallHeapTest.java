// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The script memory watch spares fair scripts on a heap that is high but fits: ordinary scripts on a
 * heap grown to most of its largest size for a big message that has passed, and beside a script
 * holding half of it under its lease, are not ended (the watch ends only scripts that grew the heap
 * past its bound). A fair script may be refused at its own ask when the server has no room for it,
 * in the server's words, before the watch: allowed and counted. 512 MB, G1, two cores. Inputs:
 * {@link JsGrowingSmallHeapMain}.
 */
class JsWatchSparesFairScriptsSmallHeapTest {
  static final int ROUNDS = 5;

  static String fork(boolean defaultLimit, List<String> args) throws Exception {
    return fork(defaultLimit, List.of(), args);
  }

  static String fork(boolean defaultLimit, List<String> jvm, List<String> args) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx512m"));
    cmd.addAll(ServerJvm.collectorFor(512L << 20, "g1"));
    cmd.add("-Djs.small-heap.gc=g1");
    if (defaultLimit) cmd.add("-Djs.small-heap.big-arrays=default");
    cmd.addAll(jvm);
    cmd.addAll(
        List.of(
            "-XX:ActiveProcessorCount=2",
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            JsGrowingSmallHeapMain.class.getName()));
    cmd.addAll(args);
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    assertThat(p.exitValue()).as(args + ", exit " + p.exitValue() + ":\n" + out).isZero();
    assertThat(out).as(out).doesNotContain("out of memory").doesNotContain("nothing came out");
    return out;
  }

  static void fairOnly(List<String> jvm, List<String> args) throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      String out = fork(false, jvm, args);
      // what this guards: no script ended by the memory watch. fair-buffer's 40 blocks of 8 MB stay
      // leased until it returns, so two of them at once may ask more than the server gives (refused
      // at their ask, before the watch): counted
      List<String> fair = out.lines().filter(l -> l.startsWith("fair: ")).toList();
      assertThat(fair)
          .as(out)
          .hasSize(16)
          .allSatisfy(
              l ->
                  assertThat(l)
                      .satisfiesAnyOf(
                          w -> assertThat(w).isEqualTo("fair: result"),
                          w ->
                              assertThat(w)
                                  .startsWith("fair: words The script failed: RangeError: ")
                                  .containsAnyOf(
                                      "more than the server can give this script now.",
                                      "more than the server can ever give this script.")))
          .noneSatisfy(l -> assertThat(l).contains("short of memory"));
      assertThat(out).as(out).contains("ended by the memory watch: 0");
      long refused = fair.stream().filter(l -> !l.equals("fair: result")).count();
      System.out.println("SMALLHEAP js watch spares fair " + args + ": refused at the ask " + refused + " of 16; " + out.lines().filter(l -> l.startsWith("big: ") || l.startsWith("held: ") || l.startsWith("figures: ")).toList());
    }
  }

  /** A big message has passed: the heap has grown to most of its largest size and is free again. */
  @Test
  void ordinaryScriptsAfterABigMessageAreNotEnded() throws Exception {
    fairOnly(List.of(), List.of("after-big", "2", "8"));
  }

  /**
   * Beside half the heap held under a lease: one more worker of the node keeps 250 MB in blocks of
   * 1000 KB (asked for, so counted under its lease) for 30 seconds while the fair scripts are sent.
   * The holder is not ended (it did not grow while they ran), nor is any fair script; what the fair
   * ones are refused is the holder's lease counted as another's, in the not-alone words ("250 MB is
   * held by ... Try again when they finish"), never the floor's "ever". (One engine, one work share:
   * the harness holds one node, so the holder is a worker of it.)
   */
  @Test
  void ordinaryScriptsBesideHalfTheHeapHeldUnderALeaseAreNotEnded() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      String out = fork(false, List.of("-Djs.small-heap.hold-mb=250"), List.of("after-big", "2", "8"));
      List<String> fair = out.lines().filter(l -> l.startsWith("fair: ")).toList();
      assertThat(fair)
          .as(out)
          .hasSize(16)
          .allSatisfy(
              l ->
                  assertThat(l)
                      .satisfiesAnyOf(
                          w -> assertThat(w).isEqualTo("fair: result"),
                          w -> assertThat(w).contains("250 MB is held by 'JS Function' in flow 'harness'").contains("Try again when they finish")))
          .noneSatisfy(l -> assertThat(l).contains("ever give"))
          .noneSatisfy(l -> assertThat(l).contains("short of memory"));
      assertThat(out).as(out).contains("holder: result 250").contains("ended by the memory watch: 0");
      System.out.println(
          "SMALLHEAP js watch beside a held lease: refused as not alone "
              + fair.stream().filter(l -> !l.equals("fair: result")).count() + " of 16");
    }
  }
}
