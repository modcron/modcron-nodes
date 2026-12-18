// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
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
    long heap = heapMb << 20;
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + heapMb + "m"));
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
            String.valueOf(nodes)));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = heapMb + " MB " + (gc == null ? "image collector" : gc) + ", " + script + " × " + nodes + ", exit " + p.exitValue() + ":\n" + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out).as(what).doesNotContain("out of memory").doesNotContain("nothing came out");
    assertThat(out.lines().filter(l -> l.startsWith("next: ")).toList())
        .as(what)
        .hasSize(nodes)
        .allSatisfy(l -> assertThat(l).isEqualTo("next: 5 of 5 results"));
    List<String> said = out.lines().filter(l -> l.startsWith("words: ") || l.startsWith("result: ")).toList();
    assertThat(said).as(what).hasSize(nodes);
    System.out.println("SMALLHEAP js large block " + heapMb + " " + script + " × " + nodes + ": " + said);
    return said;
  }

  static void inWords(String script, String words) throws Exception {
    for (int nodes : new int[] {1, 2}) {
      for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
        assertThat(run(128, null, script, nodes)).allSatisfy(l -> assertThat(l).startsWith("words: " + words));
      }
    }
  }

  static void result(String script) throws Exception {
    for (int nodes : new int[] {1, 2}) {
      for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
        assertThat(run(128, null, script, nodes)).allSatisfy(l -> assertThat(l).startsWith("result: "));
      }
    }
  }

  @Test
  void numbersPushedOntoOneArrayEndInWordsAt128Mb() throws Exception {
    inWords("numbers", "The script failed: RangeError: The array cannot grow to ");
  }

  @Test
  void oneFloat64ArrayOf120MbEndsInWordsAt128Mb() throws Exception {
    inWords("typed", "The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 114 MB at once,");
  }

  @Test
  void oneArrayBufferOf100MbEndsInWordsAt128Mb() throws Exception {
    inWords("buffer", "The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 95 MB at once,");
  }

  @Test
  void aFloat64ArrayDoubledInALoopEndsInWordsAt128Mb() throws Exception {
    inWords("typed-doubling", "The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of ");
  }

  @Test
  void twoMillionNumbersGiveTheirResultAt128Mb() throws Exception {
    result("fair-numbers");
  }

  @Test
  void aFloat64ArrayOf20MbGivesItsResultAt128Mb() throws Exception {
    result("fair-typed");
  }

  @Test
  void fortyArrayBuffersOf8MbDroppedGiveTheirResultAt128Mb() throws Exception {
    result("fair-buffer");
  }

  @Test
  void theLargeBlocksAreMadeWhereTheServerHasTheRoom() throws Exception {
    // at 256 MB (G1) one Float64Array of 120 MB fits the node's working memory: no refusal
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      assertThat(run(256, "g1", "typed", 1)).singleElement().asString().startsWith("result: ");
    }
  }
}
