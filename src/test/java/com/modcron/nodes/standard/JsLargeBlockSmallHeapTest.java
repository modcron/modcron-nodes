// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * One allocation larger than the server has free, on a server of 128 MB (the image's collector),
 * exiting on running out of memory: a script that keeps pushing numbers onto one array (one step
 * of its growth), one Float64Array of 120 MB and one ArrayBuffer of 100 MB each end in words, never
 * an exit, and the node then handles the next messages, one node and two at once; so does a
 * Float64Array doubled in a loop. Fair scripts (2 million numbers, a Float64Array of 20 MB, 40
 * ArrayBuffers of 8 MB each dropped) give their results, one node and two at once. Without the two GraalJS classes carried
 * modified (third-party/graaljs-patched) the server exits at each of the first three. Inputs:
 * {@link JsGrowingSmallHeapMain}.
 */
class JsLargeBlockSmallHeapTest {
  static final int ROUNDS = 5;

  /** What the forked JVM printed for one message of {@code script}; fails if it did not end well. */
  static List<String> run(long heapMb, String gc, String script, int nodes) throws Exception {
    return run(heapMb, gc, script, nodes, false);
  }

  /**
   * As above; {@code noWatch}: the script's memory watch is kept out of it (its bound past the whole
   * heap), so what stops a script that keeps too much is its ask alone, and an ask given without room
   * shows as the exit it is rather than as the watch's words.
   */
  static List<String> run(long heapMb, String gc, String script, int nodes, boolean noWatch)
      throws Exception {
    return run(heapMb, gc, script, nodes, 1, noWatch);
  }

  /**
   * As above, with {@code workers} on each node: one node's workers share one server's working
   * memory, where each node of {@code nodes} is a server of its own (its own working memory) in this
   * one heap.
   */
  static List<String> run(long heapMb, String gc, String script, int nodes, int workers, boolean noWatch)
      throws Exception {
    long heap = heapMb << 20;
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + heapMb + "m"));
    if (noWatch) cmd.add("-Djs.small-heap.no-watch=true");
    if (gc == null) {
      cmd.addAll(ServerJvm.collectorFor(heap));
    } else {
      cmd.addAll(ServerJvm.collectorFor(heap, gc));
      cmd.add("-Djs.small-heap.gc=" + gc);
    }
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            JsGrowingSmallHeapMain.class.getName(),
            script,
            String.valueOf(nodes),
            String.valueOf(workers)));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = heapMb + " MB " + (gc == null ? "image collector" : gc) + ", " + script + " × " + nodes + (workers > 1 ? " × " + workers + " workers" : "") + ", exit " + p.exitValue() + ":\n" + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out).as(what).doesNotContain("out of memory").doesNotContain("nothing came out");
    assertThat(out.lines().filter(l -> l.startsWith("next: ")).toList())
        .as(what)
        .hasSize(nodes)
        .allSatisfy(l -> assertThat(l).isEqualTo("next: 5 of 5 results"));
    List<String> said = out.lines().filter(l -> l.startsWith("words: ") || l.startsWith("result: ")).toList();
    assertThat(said).as(what).hasSize(nodes * workers);
    System.out.println("SMALLHEAP js large block " + heapMb + " " + script + " × " + nodes + ": " + said);
    return said;
  }

  /**
   * One script and two at once, on one server (one node with one and with two workers share one
   * working memory). Two nodes would be two servers in one JVM, each blind to the other's lease: a
   * setup no server has.
   */
  static void inWords(String script, String words) throws Exception {
    for (int workers : new int[] {1, 2}) {
      for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
        assertThat(run(128, null, script, 1, workers, false)).allSatisfy(l -> assertThat(l).startsWith("words: " + words));
      }
    }
  }

  /**
   * One script gives its result. Two at once are not asked for one: they share one working memory
   * (16 MB at 128 MB), and a second large block may be refused while the first is held (the two
   * engines of two nodes hid that, each with a working memory of its own).
   */
  static void result(String script) throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run(128, null, script, 1, 1, false)).allSatisfy(l -> assertThat(l).startsWith("result: "));
    }
  }

  @Test
  @Tag("below-floor")
  void numbersPushedOntoOneArrayEndInWordsAt128Mb() throws Exception {
    inWords("numbers", "The script failed: RangeError: The array cannot grow to ");
  }

  @Test
  @Tag("below-floor")
  void oneFloat64ArrayOf120MbEndsInWordsAt128Mb() throws Exception {
    inWords("typed", "The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 114 MB at once,");
  }

  @Test
  @Tag("below-floor")
  void oneArrayBufferOf100MbEndsInWordsAt128Mb() throws Exception {
    inWords("buffer", "The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 95 MB at once,");
  }

  @Test
  @Tag("below-floor")
  void aFloat64ArrayDoubledInALoopEndsInWordsAt128Mb() throws Exception {
    inWords("typed-doubling", "The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of ");
  }

  /**
   * Four Uint8Arrays of 30 MB, each kept: each one alone fits the node's working memory, all four do
   * not fit the heap. Each block stays counted while the script holds it, so a later one is refused
   * in words, never an exit.
   */
  @Test
  @Tag("below-floor")
  void fourKeptBuffersOf30MbEndInWordsAt128Mb() throws Exception {
    inWords("kept-buffers", "The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 30 MB at once,");
  }

  /**
   * Two scripts at once on one server (one node with two workers), each keeping two Uint8Arrays of 30
   * MB: each script ends in its result or in words, never an exit, and at least one is refused. At
   * 128 MB the node's working memory is 16 MB, so a block of 30 MB is refused for one script alone
   * as well: this row does not tell one script from two. Two at once are asked at 512 MB, in the row
   * for two Float64Arrays of 20 MB.
   */
  @Test
  @Tag("below-floor")
  void twoScriptsEachKeepingTwoBuffersOf30MbEndInWordsOrResultNeverAnExitAt128Mb() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      List<String> said = run(128, null, "two-kept-buffers", 1, 2, false);
      assertThat(said)
          .allSatisfy(
              l ->
                  assertThat(l)
                      .satisfiesAnyOf(
                          w -> assertThat(w).startsWith("result: "),
                          w ->
                              assertThat(w)
                                  .startsWith(
                                      "words: The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 30 MB at once,")));
      assertThat(said).anySatisfy(l -> assertThat(l).startsWith("words: "));
    }
  }

  /**
   * The same at the proven floor, 512 MB on G1: six Uint8Arrays of 100 MB, each kept, one script and
   * two at once on one server (one node with two workers: one working memory). Each one alone fits the
   * heap, all of them do not: a later one is refused in words, never an exit. (Two nodes here would be
   * two servers in one heap, each with its own working memory, each script alone in its own: a setup
   * no server has.)
   */
  @Test
  void sixKeptBuffersOf100MbEndInWordsAt512MbOnG1() throws Exception {
    for (int workers : new int[] {1, 2}) {
      for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
        assertThat(run(512, "g1", "kept-100", 1, workers, false))
            .allSatisfy(
                l ->
                    assertThat(l)
                        .startsWith(
                            "words: The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 100 MB at once,"));
      }
    }
  }

  /**
   * Twenty Uint8Arrays of 30 MB, each kept, at 512 MB on G1, one script and two at once on one server
   * (one node with two workers). Each one fits
   * the node's working memory (64 MB at this heap), so it is given without a look at the heap unless
   * the blocks kept before it are counted there too: a later one is refused at its ask, in words, never
   * an exit. The memory watch is kept out of this script, so that the ask alone decides (with the watch,
   * it may end the script first on a slow server, and would hide a block given without room).
   */
  @Test
  void twentyKeptBuffersOf30MbEndInWordsAt512MbOnG1() throws Exception {
    for (int workers : new int[] {1, 2}) {
      for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
        assertThat(run(512, "g1", "kept-30", 1, workers, true))
            .allSatisfy(
                l ->
                    assertThat(l)
                        .startsWith(
                            "words: The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 30 MB at once,"));
      }
    }
  }

  /**
   * Two million numbers pushed onto one array: every growth step's block stays held until the script
   * returns (about 31 MB in all), past what a node holding blocks is given at 128 MB, so it ends in
   * words there; at 512 MB it gives its result.
   */
  @Test
  @Tag("below-floor")
  void twoMillionNumbersEndInWordsAt128MbAsTheirBlocksAreHeld() throws Exception {
    inWords("fair-numbers", "The script failed: RangeError: The array cannot grow to ");
  }

  @Test
  void twoMillionNumbersGiveTheirResultAt512MbOnG1() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run(512, "g1", "fair-numbers", 1, 1, false)).allSatisfy(l -> assertThat(l).startsWith("result: "));
    }
  }

  @Test
  void aFloat64ArrayOf20MbGivesItsResultAt512MbOnG1() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run(512, "g1", "fair-typed", 1, 1, false)).allSatisfy(l -> assertThat(l).startsWith("result: "));
    }
  }

  /**
   * Two scripts at once on one server (one node with two workers), each making a Float64Array of
   * 20 MB: at the proven floor the node's working memory (64 MB) holds both, so both give their
   * result, none is refused.
   */
  @Test
  void twoScriptsEachMakingAFloat64ArrayOf20MbBothGiveTheirResultAt512MbOnG1() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run(512, "g1", "fair-typed", 1, 2, false)).hasSize(2).allSatisfy(l -> assertThat(l).startsWith("result: "));
    }
  }

  @Test
  @Tag("below-floor")
  void aFloat64ArrayOf20MbGivesItsResultAt128Mb() throws Exception {
    result("fair-typed");
  }

  /**
   * Forty ArrayBuffers of 8 MB, each dropped before the next: each stays held until the script
   * returns, so the script ends in words once they no longer fit together, never an exit.
   */
  @Test
  @Tag("below-floor")
  void fortyArrayBuffersOf8MbDroppedEndInWordsAt128MbAsTheyAreHeld() throws Exception {
    inWords("fair-buffer", "The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 8.0 MB at once,");
  }

  @Test
  void theLargeBlocksAreMadeWhereTheServerHasTheRoom() throws Exception {
    // at 256 MB (G1) one Float64Array of 120 MB fits the node's working memory: no refusal
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run(256, "g1", "typed", 1)).singleElement().asString().startsWith("result: ");
    }
  }
}
