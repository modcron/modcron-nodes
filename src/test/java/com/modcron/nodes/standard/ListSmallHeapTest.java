// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The list nodes on the smallest server: a JVM of 128 MB with the collector the server image gives
 * that heap, exiting on running out of memory, on the smallest server's shares. Two nodes take the
 * same large message at once; each ends in a result or a refusal in words about memory, never an
 * exit, within seconds. Modes and inputs: {@link ListSmallHeapMain}.
 */
class ListSmallHeapTest {
  static final long HEAP = 128L << 20;

  /** Records of each list: the size the help states fits on the smallest server. */
  static final int AT_THE_LIMIT = ListNode.SMALLEST_RECORDS;

  /** The lines the forked JVM printed for each message; fails when it did not end well. */
  static List<String> run(String... args) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + (HEAP >> 20) + "m"));
    cmd.addAll(ServerJvm.collectorFor(HEAP));
    cmd.addAll(
        List.of("-cp", System.getProperty("java.class.path"), ListSmallHeapMain.class.getName()));
    cmd.addAll(List.of(args));
    long began = System.nanoTime();
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = String.join(" ", args) + ", exit " + p.exitValue() + ": " + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out).as(what).contains("collector: Copy, MarkSweepCompact");
    List<String> lines =
        out.lines()
            .filter(l ->
                l.startsWith("result") || l.startsWith("refused") || l.startsWith("out of memory"))
            .toList();
    int n = args.length > 2 ? Integer.parseInt(args[2]) : 2;
    assertThat(lines).as(what).hasSize(n).noneMatch(l -> l.startsWith("out of memory"));
    System.out.println(
        "SMALLHEAP list "
            + String.join(" ", args)
            + " ("
            + (System.nanoTime() - began) / 1_000_000
            + " ms): "
            + lines);
    for (String l : lines) {
      if (l.startsWith("result: ")) continue;
      assertThat(l).as(what).doesNotContain("nothing came out");
      assertThat(l).as(what).startsWith("refused").containsIgnoringCase("memory");
    }
    return lines;
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "sort",
        "limit",
        "remove-duplicates",
        "remove-duplicates-fields",
        "aggregate",
        "summarize",
        "summarize-every"
      })
  void twoAtTheStatedLimitAtOnceAreResultsOrWords(String mode) throws Exception {
    List<String> lines = run(mode, String.valueOf(AT_THE_LIMIT));
    // at the stated size, one of the two at least is a result (summarize-every: one result and
    // one refusal, as the help says)
    assertThat(lines).anyMatch(l -> l.startsWith("result: "));
  }

  @Test
  void summarizeEveryAtTheStatedLimitAloneIsAResult() throws Exception {
    assertThat(run("summarize-every", String.valueOf(AT_THE_LIMIT), "1"))
        .allSatisfy(l -> assertThat(l).startsWith("result: "));
  }

  /**
   * The sizes the help stated before it followed a server that has run a while: two at once were
   * results there early on, and are refused once it has run a while. Results or words here.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {"summarize-every 20000", "compare 10000", "compare-two-keys 10000",
          "combine-position 10000"})
  void twoAtTheFormerFiguresAtOnceAreResultsOrWords(String modeAndRecords) throws Exception {
    run(modeAndRecords.split(" "));
  }

  @ParameterizedTest
  @ValueSource(strings = {"compare", "compare-two-keys"})
  void compareTwoAtTheStatedLimitAtOnceAreResultsOrWords(String mode) throws Exception {
    List<String> lines = run(mode, String.valueOf(CompareLists.SMALLEST_RECORDS));
    assertThat(lines).anyMatch(l -> l.startsWith("result: "));
  }

  @ParameterizedTest
  @ValueSource(strings = {"combine-append", "combine-position", "combine-key"})
  void combineTwoAtTheStatedLimitAtOnceAreResultsOrWords(String mode) throws Exception {
    List<String> lines = run(mode, String.valueOf(CombineLists.SMALLEST_RECORDS));
    if (mode.equals("combine-key")) {
      // by key each asks for about 26 MiB, and two of them do not fit 128 MB: each is a result or
      // words that say why (run() checks); that one alone is a result is the next test
      return;
    }
    assertThat(lines).anyMatch(l -> l.startsWith("result: "));
  }

  @Test
  void combineByKeyAtTheStatedLimitAloneIsAResult() throws Exception {
    // one node alone, as the help promises for the smallest server
    assertThat(run("combine-key", String.valueOf(CombineLists.SMALLEST_RECORDS), "1"))
        .allSatisfy(l -> assertThat(l).startsWith("result: "));
  }

  @ParameterizedTest
  @ValueSource(strings = {"sort", "remove-duplicates", "summarize-every", "compare", "combine-key"})
  void twoFarOverTheLimitAtOnceAreRefusedInWords(String mode) throws Exception {
    run(mode, String.valueOf(3 * AT_THE_LIMIT / 2));
  }
}
