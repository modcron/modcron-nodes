// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Two Template nodes at once, at the size limit, on the smallest server (-Xmx128m with the
 * collector a server of that heap runs, the JVM exiting on running out of memory, the smallest
 * server's memory shares): each ends in a result or a refusal in words, never an exit.
 */
class TemplateSmallHeapTest {
  /** The heap and collector of the smallest server: Serial below 256 MB. */
  static final List<String> SERVER_JVM =
      List.of("-Xmx128m", "-XX:+UseSerialGC", "-XX:TrimNativeHeapInterval=5000", "-XX:+ExitOnOutOfMemoryError");

  /** The lines the forked JVM printed; fails when it did not end well. */
  static List<String> run(String mode) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>();
    cmd.add(java);
    cmd.addAll(SERVER_JVM);
    cmd.addAll(List.of("-cp", System.getProperty("java.class.path"), TemplateSmallHeapMain.class.getName(), mode));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as(mode + ": " + out).isZero();
    assertThat(out).as("the server's collector").contains("collector: Copy, MarkSweepCompact");
    List<String> lines =
        out.lines()
            .filter(l -> l.startsWith("result") || l.startsWith("refused") || l.startsWith("out of memory"))
            .toList();
    assertThat(lines).as(mode).noneMatch(l -> l.startsWith("out of memory"));
    assertThat(lines).as(mode + ": " + out).hasSize(2);
    System.out.println("SMALLHEAP template " + mode + ": " + lines);
    return lines;
  }

  /** Each is the result, or a refusal that speaks of memory. */
  static void resultsOrMemory(List<String> lines, String result) {
    for (String l : lines)
      if (!l.equals(result)) assertThat(l).startsWith("refused: ").containsIgnoringCase("memory");
  }

  @Test
  void twoTextsAtTheLimitAtOnce() throws Exception {
    resultsOrMemory(run("text-two"), "result: text of " + Template.MAX_BYTES);
    resultsOrMemory(run("text-two-byte-two"), "result: text of " + (Template.MAX_BYTES / 2 + 1));
  }

  @Test
  void twoJsonResultsAtTheLimitAtOnce() throws Exception {
    List<String> lines = run("json-two");
    for (String l : lines)
      if (!l.startsWith("result: list of ")) assertThat(l).startsWith("refused: ").containsIgnoringCase("memory");
    lines = run("json-numbers-two");
    for (String l : lines)
      if (!l.startsWith("result: list of ")) assertThat(l).startsWith("refused: ").containsIgnoringCase("memory");
  }

  @Test
  void twoOverTheLimitAtOnceAreRefusedInWords() throws Exception {
    assertThat(run("over-two"))
        .allSatisfy(l -> assertThat(l).startsWith("refused: The rendered text would be ").contains("over the size limit of 1 MiB"));
  }
}
