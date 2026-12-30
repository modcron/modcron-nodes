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
 * A script that grows without bound inside one message, with its time limit raised to 60 seconds,
 * on a server of 128 MB (the image's collector) and of 256 MB (G1), exiting on running out of
 * memory: it ends in words about memory, five times out of five (a full run; a quick run does a
 * quarter of the rounds), never an exit, and the node then
 * handles the next messages. One node, two at once, and one node with four workers. Inputs: {@link
 * JsGrowingSmallHeapMain}.
 */
class JsGrowingSmallHeapTest {
  static final int ROUNDS = 5;

  /** What the forked JVM printed; fails unless it ended well, in words, and took the next messages. */
  static String run(long heapMb, String gc, String script, int nodes, int workers) throws Exception {
    return run(heapMb, gc, script, nodes, workers, List.of());
  }

  /** As above, with more options for the forked JVM. */
  static String run(long heapMb, String gc, String script, int nodes, int workers, List<String> jvm)
      throws Exception {
    long heap = heapMb << 20;
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + heapMb + "m"));
    if (gc == null) {
      cmd.addAll(ServerJvm.collectorFor(heap));
    } else {
      cmd.addAll(ServerJvm.collectorFor(heap, gc));
      cmd.add("-Djs.small-heap.gc=" + gc);
    }
    cmd.addAll(jvm);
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
    String what = heapMb + " MB " + (gc == null ? "image collector" : gc) + ", " + script + " × " + nodes
        + " nodes × " + workers + " workers, exit " + p.exitValue() + ":\n" + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out).as(what).doesNotContain("out of memory").doesNotContain("nothing came out");
    List<String> said = out.lines().filter(l -> l.startsWith("words: ") || l.startsWith("result: ")).toList();
    assertThat(said).as(what).hasSize(nodes * workers).allSatisfy(l -> assertThat(l).startsWith("words: "));
    if (!script.equals("string")) {
      // a worker that only got going once others were stopped may find the memory short already
      assertThat(said)
          .as(what)
          .allSatisfy(
              l ->
                  assertThat(l)
                      .satisfiesAnyOf(
                          w ->
                              assertThat(w)
                                  .startsWith("words: The script was stopped because the server ran short of memory")
                                  .contains(" MB were free for it when it started). If the script builds a lot,"),
                          w ->
                              assertThat(w)
                                  .startsWith(
                                      "words: The script was stopped because the server was already short of memory"
                                          + " when it started. If the script builds a lot,"),
                          // an array's growth steps stay held until the script returns, so on a
                          // larger heap its next step can be refused at its ask, before the watch
                          w ->
                              assertThat(w)
                                  .startsWith("words: The script failed: RangeError: The array cannot grow to ")
                                  .contains("more than the server can give this script now.")));
    }
    assertThat(out.lines().filter(l -> l.startsWith("next: ")).toList())
        .as(what)
        .hasSize(nodes)
        .allSatisfy(l -> assertThat(l).isEqualTo("next: 5 of 5 results"));
    System.out.println("SMALLHEAP js growing " + heapMb + " " + script + " " + nodes + "x" + workers + ": " + said);
    return out;
  }

  static void rounds(long heapMb, String gc, String script, int nodes, int workers) throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) run(heapMb, gc, script, nodes, workers);
  }

  @Test
  @Tag("below-floor")
  void anArrayGrowingWithoutBoundEndsInWordsAt128Mb() throws Exception {
    rounds(128, null, "array", 1, 1);
  }

  @Test
  @Tag("below-floor")
  void anObjectGraphGrowingWithoutBoundEndsInWordsAt128Mb() throws Exception {
    rounds(128, null, "graph", 1, 1);
  }

  @Test
  @Tag("below-floor")
  void aStringDoubledWithoutBoundEndsInWordsAt128Mb() throws Exception {
    rounds(128, null, "string", 1, 1);
  }

  @Test
  @Tag("below-floor")
  void twoAtOnceEndInWordsAt128Mb() throws Exception {
    rounds(128, null, "array", 2, 1);
    rounds(128, null, "graph", 2, 1);
  }

  @Test
  @Tag("below-floor")
  void oneNodeWithFourWorkersEndsInWordsAt128Mb() throws Exception {
    rounds(128, null, "array", 1, 4);
    rounds(128, null, "graph", 1, 4);
  }

  @Test
  @Tag("below-floor")
  void oneNodeWithSixWorkersAndTwoWithFourEachEndInWordsAt128Mb() throws Exception {
    rounds(128, null, "graph", 1, 6);
    rounds(128, null, "array", 1, 6);
    rounds(128, null, "array", 2, 4);
    rounds(128, null, "graph", 2, 4);
  }

  /**
   * On a server with two cores, where scripts on virtual threads that never wait hold every carrier
   * thread: still words, never an exit, and the next messages. (A stop that waited for a carrier
   * thread never came, and the server ran out.)
   */
  @Test
  @Tag("below-floor")
  void onTwoCoresTheyStillEndInWords() throws Exception {
    List<String> two = List.of("-XX:ActiveProcessorCount=2");
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      run(128, null, "array", 2, 1, two);
      run(128, null, "array", 1, 4, two);
      run(128, null, "graph", 1, 6, two);
      run(256, "g1", "graph", 1, 4, two);
    }
  }

  /**
   * No script grows: a fair script of about a second beside a Split of 40,000 parts, which holds the
   * heap up to about 85% after full collections at 128 MB, is never stopped.
   */
  @Test
  @Tag("below-floor")
  void aFairScriptBesideALargeSplitIsNeverStoppedAt128Mb() throws Exception {
    beside(List.of());
  }

  /** The same on a server with two cores, where the Split and the script take turns. */
  @Test
  @Tag("below-floor")
  void aFairScriptBesideALargeSplitIsNeverStoppedOnTwoCores() throws Exception {
    beside(List.of("-XX:ActiveProcessorCount=2"));
  }

  static void beside(List<String> jvm) throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
      List<String> cmd = new ArrayList<>(List.of(java, "-Xmx128m"));
      cmd.addAll(ServerJvm.collectorFor(128L << 20));
      cmd.addAll(jvm);
      cmd.addAll(
          List.of(
              "--enable-native-access=ALL-UNNAMED",
              "-cp",
              System.getProperty("java.class.path"),
              JsGrowingSmallHeapMain.class.getName(),
              "beside",
              "5"));
      Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
      String out = Fork.output(p);
      assertThat(p.exitValue()).as(out).isZero();
      assertThat(out.lines().filter(l -> l.startsWith("fair: ")).toList())
          .as(out)
          .hasSize(5)
          .allSatisfy(l -> assertThat(l).startsWith("fair: result "));
      assertThat(out).as(out).contains("ended by the memory watch: 0");
      System.out.println(
          "SMALLHEAP js beside a Split: "
              + out.lines().filter(l -> l.startsWith("split") || l.startsWith("whole-heap")).toList());
    }
  }

  /**
   * On a server that ignores an ask for a collection (-XX:+DisableExplicitGC; the image does not set
   * it), the watch takes the collections the server makes: still words, and the next messages.
   */
  @Test
  @Tag("below-floor")
  void aServerThatIgnoresAnAskForACollectionStillEndsThemInWords() throws Exception {
    List<String> ignore = List.of("-XX:+DisableExplicitGC");
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      run(128, null, "array", 1, 1, ignore);
      run(128, null, "graph", 1, 6, ignore);
      run(128, null, "array", 2, 4, ignore);
      run(256, "g1", "array", 1, 1, ignore);
      run(256, "g1", "graph", 1, 4, ignore);
    }
  }

  /**
   * One server, one engine: a script growing without bound ends in words three times in a row, and
   * a fair script between them is never stopped. (A check that stopped one script and then never
   * looked again would end the server at the second.)
   */
  @Test
  @Tag("below-floor")
  void theCheckStopsTheSecondAndThirdToo() throws Exception {
    for (String[] on : new String[][] {{"128", null}, {"256", "g1"}}) {
      for (String script : List.of("array", "graph")) {
        long heapMb = Long.parseLong(on[0]);
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + heapMb + "m"));
        if (on[1] == null) {
          cmd.addAll(ServerJvm.collectorFor(heapMb << 20));
        } else {
          cmd.addAll(ServerJvm.collectorFor(heapMb << 20, on[1]));
          cmd.add("-Djs.small-heap.gc=" + on[1]);
        }
        cmd.addAll(
            List.of(
                "--enable-native-access=ALL-UNNAMED",
                "-cp",
                System.getProperty("java.class.path"),
                JsGrowingSmallHeapMain.class.getName(),
                "again",
                script,
                "3"));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String out = Fork.output(p);
        String what = heapMb + " MB " + script + ", exit " + p.exitValue() + ":\n" + out;
        assertThat(p.exitValue()).as(what).isZero();
        List<String> rounds = out.lines().filter(l -> l.startsWith("round ")).toList();
        assertThat(rounds)
            .as(what)
            .hasSize(3)
            .allSatisfy(
                l ->
                    assertThat(l)
                        .satisfiesAnyOf(
                            w -> assertThat(w).contains(": words The script was stopped because the server ran short of memory"),
                            // an array's growth steps stay held until the script returns: refused at its ask
                            w -> assertThat(w).contains(": words The script failed: RangeError: The array cannot grow to "))
                        .endsWith("; fair: result"));
        long byWatch = rounds.stream().filter(l -> l.contains("ran short of memory")).count();
        assertThat(out).as(what).contains("ended by the memory watch: " + byWatch);
        System.out.println("SMALLHEAP js again " + heapMb + " " + script + ": " + rounds.size() + " rounds in words");
      }
    }
  }

  @Test
  @Tag("below-floor")
  void eachEndsInWordsAt256MbOnG1() throws Exception {
    for (String script : List.of("array", "graph", "string")) rounds(256, "g1", script, 1, 1);
    rounds(256, "g1", "graph", 2, 1);
    rounds(256, "g1", "array", 1, 4);
  }
}
