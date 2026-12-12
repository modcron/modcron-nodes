// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A JS Function's store reads on the smallest server: a JVM of 128 MB with the collector the server
 * image gives that heap, exiting on running out of memory, on the smallest server's shares, two
 * nodes at once, each reading a full store of the largest values over and over. Each ends in a
 * result or a refusal in words about working memory, never an exit. Inputs: {@link
 * JsStoresSmallHeapMain}.
 */
class JsStoresSmallHeapTest {
  static final long HEAP = 128L << 20;

  static List<String> run(String mode, int n) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + (HEAP >> 20) + "m"));
    cmd.addAll(ServerJvm.collectorFor(HEAP));
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            JsStoresSmallHeapMain.class.getName(),
            mode,
            String.valueOf(n)));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = mode + " " + n + ", exit " + p.exitValue() + ": " + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out).as(what).contains("collector: Copy, MarkSweepCompact");
    assertThat(out.lines().filter(l -> l.startsWith("filled: ")))
        .as(what)
        .hasSize(n)
        .allSatisfy(l -> assertThat(l).doesNotStartWith("filled: 0 "));
    List<String> lines =
        out.lines()
            .filter(l -> l.startsWith("result") || l.startsWith("refused") || l.startsWith("out of memory"))
            .toList();
    assertThat(lines).as(what).hasSize(n).noneMatch(l -> l.startsWith("out of memory"));
    System.out.println("SMALLHEAP js-stores " + mode + " " + n + ": " + lines);
    for (String l : lines) {
      if (l.startsWith("result: ")) continue;
      // a read's NotEnoughMemory, or the message itself refused before the script ran
      assertThat(l).as(what).doesNotContain("nothing came out").contains("working memory");
    }
    return lines;
  }

  /** The words a read with no room has. */
  static final String NO_ROOM = "of working memory in the script, and there is no room for it now";

  @Test
  void oneFindAtItsLimitOfTenThousandIsAResultOrWords() throws Exception {
    run("find", 1);
    run("find", 2);
  }

  @Test
  void oneFindOfTheLargestValuesIsAResultOrWords() throws Exception {
    run("find-large", 2);
  }

  @Test
  void twoNodesKeepingFindsOfAFullStoreAreRefusedInWords() throws Exception {
    assertThat(run("finds", 2))
        .allSatisfy(l -> assertThat(l).startsWith("refused: ").contains("NotEnoughMemory").contains(NO_ROOM));
  }

  @Test
  void aFindWithNoRoomIsNotEnoughMemoryWhichTheScriptCatches() throws Exception {
    assertThat(run("finds-catch", 2))
        .allSatisfy(
            l ->
                assertThat(l)
                    .startsWith("result: ")
                    .contains("\"name\":\"NotEnoughMemory\"")
                    .contains("\"isError\":true")
                    .contains("What find found in store 'big' needs")
                    .contains(NO_ROOM));
  }

  @Test
  void twoNodesKeepingReadsOfOneLargeValueAreRefusedInWords() throws Exception {
    assertThat(run("get", 2))
        .allSatisfy(l -> assertThat(l).startsWith("refused: ").contains("NotEnoughMemory").contains(NO_ROOM));
  }

  @Test
  void aGetWithNoRoomIsNotEnoughMemoryWhichTheScriptCatches() throws Exception {
    assertThat(run("get-catch", 2))
        .allSatisfy(
            l ->
                assertThat(l)
                    .startsWith("result: ")
                    .contains("\"name\":\"NotEnoughMemory\"")
                    .contains("The record of key 'r0' in store 'big' needs")
                    .contains(NO_ROOM));
  }

  @Test
  void twoNodesUpdatingOneLargeValueOverAndOverAreAResultOrWords() throws Exception {
    // every value handed to update's function is counted until the message is handled, so this
    // may be refused too: a result or words
    run("update", 2);
  }
}
