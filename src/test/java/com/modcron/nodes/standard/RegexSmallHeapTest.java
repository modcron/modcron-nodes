// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The node at its defaults on the smallest server (-Xmx128m, the JVM exiting on running out of
 * memory, the smallest server's memory shares): every case ends in a result or a refusal in words,
 * never an exit, and a pattern that backtracks without end is stopped at the time limit.
 */
class RegexSmallHeapTest {
  /** The lines the forked JVM printed; fails when it did not end well. */
  static List<String> run(String mode) throws Exception {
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
            RegexSmallHeapMain.class.getName(),
            mode);
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).isTrue();
    List<String> lines = new ArrayList<>();
    out.lines()
        .filter(l -> l.startsWith("result") || l.startsWith("refused") || l.startsWith("seconds") || l.startsWith("out of memory"))
        .forEach(lines::add);
    assertThat(lines).as(mode + ", exit " + p.exitValue() + ": " + out).isNotEmpty();
    assertThat(lines).as(mode).noneMatch(l -> l.startsWith("out of memory"));
    assertThat(p.exitValue()).as(mode + ": " + out).isZero();
    return lines;
  }

  @Test
  void aPatternThatBacktracksWithoutEndIsStoppedAtTheTimeLimitAndTheNextMessageRuns() throws Exception {
    List<String> lines = run("catastrophic");
    assertThat(lines.get(0)).startsWith("refused: The pattern ran longer than the time limit of 1,000 ms on this text of 41 characters");
    assertThat(Integer.parseInt(lines.get(1).substring("seconds ".length()))).isLessThanOrEqualTo(5);
    assertThat(lines.get(2)).isEqualTo("result: matched text of 3");
  }

  @Test
  void theSameOnTheLargestTextTheDefaultTakesIsStoppedInWordsAndTheNextMessageRuns() throws Exception {
    List<String> lines = run("catastrophic-largest");
    // at the time limit, or earlier where Java's own stack gives out: always in words
    assertThat(lines.get(0))
        .startsWith("refused: The pattern ")
        .satisfiesAnyOf(
            l -> assertThat(l).contains("ran longer than the time limit of 1,000 ms"),
            l -> assertThat(l).contains("needs more nesting than Java allows"));
    assertThat(Integer.parseInt(lines.get(1).substring("seconds ".length()))).isLessThanOrEqualTo(10);
    assertThat(lines.get(2)).isEqualTo("result: matched text of 3");
  }

  @Test
  void theLargestTextIsTestedAndReplacedAtTheDefaults() throws Exception {
    assertThat(run("test-largest").getFirst()).isEqualTo("result: matched text of 1048576");
    assertThat(run("replace-largest").getFirst()).isEqualTo("result: out text of 1048576");
    assertThat(run("replace-two-byte").getFirst()).isEqualTo("result: out text of 524288");
  }

  @Test
  void aReplacementThatGrowsPastTheSizeLimitIsRefusedInWords() throws Exception {
    assertThat(run("replace-grows").getFirst()).startsWith("refused: The replaced text would be longer than 1,048,576 characters");
  }

  @Test
  void manyMatchesAreAResultOrRefusedInWords() throws Exception {
    assertThat(run("extract-all").getFirst()).isEqualTo("result: out list of 9000");
    assertThat(run("split-all").getFirst()).isEqualTo("result: out list of 4901");
    assertThat(run("extract-too-many").getFirst())
        .startsWith("refused: The pattern matches more than 10,000 times in the text at payload (Most results)");
    assertThat(run("split-too-many").getFirst())
        .startsWith("refused: The text would be cut into more than 10,000 pieces (Most results)");
  }

  @Test
  void twoAtOnceAreResultsOrWordsAboutMemory() throws Exception {
    for (String mode : List.of("replace-two", "extract-two")) {
      List<String> lines = run(mode);
      assertThat(lines).as(mode).hasSize(2);
      for (String l : lines) {
        if (!l.startsWith("result: ")) assertThat(l).startsWith("refused: ").containsIgnoringCase("memory");
      }
    }
  }
}
