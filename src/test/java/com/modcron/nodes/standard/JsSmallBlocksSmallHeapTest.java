// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * At the proven floor, 512 MB on G1 with the image's flags, a node at its default settings: a script
 * that keeps seven blocks just over 1 MB and then 240 typed arrays of 0.9 MB, six messages on one node
 * with two workers (and with one). Under G1 at this heap a region is 1 MB, so each 0.9 MB array is
 * humongous: it takes a region of its own outside the young generation, no young collection comes, and
 * the memory watch does not see the heap fill. Two such scripts at once take more than the heap. Each
 * of them is asked for, as every block of half a region or more is ({@link LargeBlocks#ASKED_FROM}), so
 * the node's limit for big arrays and buffers (8 MB unless set) refuses the ninth block in words, never
 * an exit, and the node takes the next messages. Inputs: {@link JsGrowingSmallHeapMain} {@code
 * small-blocks}.
 */
class JsSmallBlocksSmallHeapTest {
  static final int ROUNDS = 5;

  /** The words of the refusal at the ninth block: the 0.9 MB one past 8 MB (7.9 MB in use). */
  static final String REFUSED =
      "words: The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 0.9 MB"
          + " at once. This node's limit for big arrays and buffers is 8.0 MB, and 7.9 MB of it is in use"
          + " now: raise '"
          + JsFunction.BIG_ARRAYS_LABEL
          + "' in the node if the script needs more.";

  /** The image's flags at 512 MB (the analyst's server row): G1, two processors, exit on running out. */
  static final List<String> IMAGE_FLAGS =
      List.of(
          "-Xmx512m",
          "-XX:+UseG1GC",
          "-XX:ActiveProcessorCount=2",
          "-XX:+ExitOnOutOfMemoryError",
          "-XX:TrimNativeHeapInterval=5000",
          "-XX:G1PeriodicGCInterval=300000");

  /**
   * What the forked JVM printed for {@code messages} messages of {@code script} on one node with
   * {@code workers}, at the node's default limit; fails if the JVM did not end well.
   */
  static List<String> run(String script, int workers, int messages) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java));
    cmd.addAll(IMAGE_FLAGS);
    cmd.addAll(
        List.of(
            "-Djs.small-heap.gc=g1",
            "-Djs.small-heap.big-arrays=default",
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            JsGrowingSmallHeapMain.class.getName(),
            script,
            "1",
            String.valueOf(workers),
            String.valueOf(messages)));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = "512 MB g1, " + script + " × " + workers + " workers, " + messages + " messages, exit " + p.exitValue() + ":\n" + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out).as(what).doesNotContain("out of memory").doesNotContain("nothing came out");
    assertThat(out.lines().filter(l -> l.startsWith("next: ")).toList())
        .as(what)
        .singleElement()
        .isEqualTo("next: 5 of 5 results");
    List<String> said = out.lines().filter(l -> l.startsWith("words: ") || l.startsWith("result: ")).toList();
    assertThat(said).as(what).hasSize(messages);
    System.out.println("SMALLHEAP js small blocks 512 " + script + " × " + workers + ": " + said);
    return said;
  }

  @Test
  void manyHumongousTypedArraysAtTheDefaultLimitEndInWordsAt512MbOnG1TwoWorkers() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run("small-blocks", 2, 6)).allSatisfy(l -> assertThat(l).startsWith(REFUSED));
    }
  }

  /** The same script returning its message instead of throwing: refused at the same block. */
  @Test
  void manyHumongousTypedArraysAtTheDefaultLimitEndInWordsAt512MbOnG1TwoWorkersReturning() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run("small-blocks-return", 2, 6)).allSatisfy(l -> assertThat(l).startsWith(REFUSED));
    }
  }

  /**
   * Buffers made larger by {@code transfer}, twenty of 30 MB kept, two workers: asked as a new
   * buffer is, so the first one is refused at the node's default limit, in words that name it.
   */
  @Test
  void buffersMadeLargerByTransferEndInWordsAt512MbOnG1TwoWorkers() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run("transfer-kept", 2, 6))
          .allSatisfy(
              l ->
                  assertThat(l)
                      .startsWith(
                          "words: The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 30 MB at once. This node's limit for big arrays and buffers is 8.0 MB:"));
    }
  }

  @Test
  void manyHumongousTypedArraysAtTheDefaultLimitEndInWordsAt512MbOnG1OneWorker() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run("small-blocks", 1, 6)).allSatisfy(l -> assertThat(l).startsWith(REFUSED));
    }
  }
}
