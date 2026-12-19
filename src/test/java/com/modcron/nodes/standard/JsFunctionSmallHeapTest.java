// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * JS Function on the smallest server: a JVM of 128 MB with the collector the server image gives
 * that heap, exiting on running out of memory, on the smallest server's shares. A message carrying
 * a large text ends in a result or a refusal in words about memory, never an exit; a text that fits
 * still gives a result. Inputs: {@link JsFunctionSmallHeapMain}.
 */
class JsFunctionSmallHeapTest {
  static final long HEAP = 128L << 20;

  /** The lines the forked JVM printed for each message; fails when it did not end well. */
  static List<String> run(String... args) throws Exception {
    return runOn(null, args);
  }

  /** As {@link #run}, on the collector a server is given with {@code MODCRON_GC=gc} (null: the image's). */
  static List<String> runOn(String gc, String... args) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + (HEAP >> 20) + "m"));
    if (gc == null) {
      cmd.addAll(ServerJvm.collectorFor(HEAP));
    } else {
      cmd.addAll(ServerJvm.collectorFor(HEAP, gc));
      cmd.add("-Djs.small-heap.gc=" + gc);
    }
    String extra = System.getProperty("js.small-heap.jvm", "");
    if (!extra.isBlank()) cmd.addAll(List.of(extra.strip().split("\\s+"))); // e.g. a GC log, by hand
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            JsFunctionSmallHeapMain.class.getName()));
    cmd.addAll(List.of(args));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = String.join(" ", args) + ", exit " + p.exitValue() + ": " + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out)
        .as(what)
        .contains(gc == null ? "collector: Copy, MarkSweepCompact" : "collector: G1 ");
    List<String> lines =
        out.lines()
            .filter(l -> l.startsWith("result") || l.startsWith("refused") || l.startsWith("out of memory"))
            .toList();
    int n = args.length > 2 ? Integer.parseInt(args[2]) : 1;
    assertThat(lines).as(what).hasSize(n).noneMatch(l -> l.startsWith("out of memory"));
    System.out.println("SMALLHEAP js " + String.join(" ", args) + ": " + lines);
    for (String l : lines) {
      if (l.startsWith("result: ")) continue;
      assertThat(l).as(what).doesNotContain("nothing came out");
      assertThat(l).as(what).startsWith("refused");
      // the server's own refusal of a result no inbox could hold: told by its kind (the error
      // carries the note that its payload was not kept), whatever its words are
      if (l.startsWith("refused (the server's refusal of the result): ")) continue;
      // in words: no room in working memory, over the cap on what crosses to a script, the
      // server running short of memory while the script ran, or the time limit (a loaded host
      // may take longer than the limit; an exit or a hang still fails above)
      assertThat(
              l.contains("working memory")
                  || l.contains("million characters of JSON; a script takes at most")
                  || l.contains("the server ran short of memory")
                  || l.contains("ran longer than the time limit of"))
          .as(what)
          .isTrue();
    }
    return lines;
  }

  @Test
  void largeTextsOutsideLatin1AreAResultOrWords() throws Exception {
    // 4 MB: a result before the help followed a server that has run a while; refused there
    run("text", "4");
    run("text", "8");
    run("text", "12");
    run("text", "15.9");
  }

  @Test
  void aLargeAsciiTextIsAResultOrWords() throws Exception {
    // 8 MB: a result before the help followed a server that has run a while; refused there
    run("ascii", "8");
    run("ascii", "15.9");
  }

  @Test
  void twoAtOnceAreAResultOrWords() throws Exception {
    run("text", "8", "2");
    run("ascii", "8", "2");
  }

  /** The plain text the help states for the smallest server once it has run a while. */
  @Test
  void sixMbOfAsciiStillGivesAResult() throws Exception {
    assertThat(run("ascii", "6")).allSatisfy(l -> assertThat(l).startsWith("result: "));
  }

  @Test
  void fourWorkersGivenFourLargeMessagesAtOnceAreAResultOrWords() throws Exception {
    run("workers", "4", "4");
    run("workers", "6", "4");
  }

  /**
   * Four (and six) workers each building and returning a 4 MiB tree of about 50,000 small objects
   * at once, on the smallest server: each a result or words, never an exit.
   */
  @Test
  void workersEachReturningALargeTreeAtOnceAreAResultOrWords() throws Exception {
    // one alone: asked for as the records it is, not as tiny ones (twice what it holds)
    run("workers-json", "4", "1");
    run("workers-json", "4", "4");
    run("workers-json", "4", "6");
    run("workers-json", "2", "4");
  }

  /**
   * Four (and six) workers, every message reading all of {@code vars} in a namespace at its bound (1
   * MB of variables), on the smallest server: each a result or words, never an exit
   * (the variables are reserved with the message).
   */
  @Test
  void workersReadingVarsAtTheNamespaceBoundAreAResultOrWords() throws Exception {
    run("workers-vars", "1", "4");
    run("workers-vars", "1", "6");
  }

  @Test
  void aScriptBuildingALargeTextFromASmallMessageGivesAResult() throws Exception {
    // a result before the working memory was counted: it must stay one
    assertThat(run("built", "8")).allSatisfy(l -> assertThat(l).startsWith("result: "));
    run("built", "12");
    run("built", "15.9");
  }

  @Test
  void aScriptBuildingALargeListFromASmallMessageSaysTheScriptRanAndItsResultIsTooBig()
      throws Exception {
    for (String mib : List.of("4", "8")) {
      assertThat(run("built-json", mib))
          .allSatisfy(
              l ->
                  assertThat(l)
                      .startsWith("refused: The script ran (any context it changed stays changed)")
                      .contains("too big for the server's working memory"));
    }
  }

  @Test
  void aScriptReturningManyObjectsOverTheCapIsRefusedInWords() throws Exception {
    // 39 MiB of objects fit beside the script; their JSON must not be built past the cap
    for (String mib : List.of("20", "39")) {
      assertThat(run("objects", mib))
          .allSatisfy(l -> assertThat(l).contains("characters of JSON; a script takes at most"));
    }
  }

  @Test
  void onG1AScriptBuildingALargeListFromASmallMessageSaysTheScriptRanAndItsResultIsTooBig()
      throws Exception {
    // G1 gives a node more alone, so the read is granted: the engine's copies of the list must be
    // counted too, or carrying the result fills the heap
    for (String mib : List.of("3", "4")) {
      assertThat(runOn("g1", "built-json", mib))
          .allSatisfy(
              l ->
                  assertThat(l)
                      .startsWith("refused: The script ran (any context it changed stays changed)")
                      .contains("the engine's copies of it"));
    }
    assertThat(runOn("g1", "built-json", "1")).allSatisfy(l -> assertThat(l).startsWith("result: "));
  }

  /**
   * The text outside Latin-1 the help states for the smallest server once it has run a while: 3
   * MB alone, 2 MB to each of two at once.
   */
  @Test
  void threeMbOfTextOutsideLatin1StillGivesAResultAndTwoMbTwiceAtOnce() throws Exception {
    assertThat(run("text", "2", "2")).allSatisfy(l -> assertThat(l).startsWith("result: "));
    assertThat(run("text", "3")).allSatisfy(l -> assertThat(l).startsWith("result: "));
  }

  @Test
  void twoScriptsSplittingAMegabyteIntoItsCharactersAtOnceAreAResultOrWords() throws Exception {
    // each builds a list of a million small strings from a message of one megabyte: two scripts
    // building that much at once is the case that could run the smallest server out of memory
    List<String> lines = run("reverse", "1", "2");
    // each of the two answered with the reversed text, all of its 1 MiB characters, or said in
    // words (checked by run) that there was no room: an output that never came is no answer
    assertThat(lines)
        .hasSize(2)
        .allSatisfy(
            l ->
                assertThat(l.startsWith("result: text of " + (1 << 20)) || l.startsWith("refused: "))
                    .as(l)
                    .isTrue());
  }
}
