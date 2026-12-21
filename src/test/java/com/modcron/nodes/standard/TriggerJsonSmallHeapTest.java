// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A JSON text of the largest size a listener for flows takes at 512 MB (16 MB) made of small
 * records, sent to HTTP In, HTTP Stream In (a whole body) or WebSocket In, on a server of 512 MB
 * (G1, the JVM exiting on running out of memory, the engine on the server's own shares). Its value
 * with the server's copies is more than the heap, so it can never fit: it is refused in words (HTTP
 * 413, the close reason, in the unit test, says it: not "try again later", which a retry of the same body would meet for
 * ever), never an exit. Before the value was counted from the text, HTTP In asked for 12 times the
 * text (192 MB, given alone) and the server ended; WebSocket In and HTTP Stream In asked for
 * nothing. Texts the server could read before are still read: small records up to 4 MB and one
 * long text value of 16 MB. Inputs: {@link TriggerJsonSmallHeapMain}.
 */
class TriggerJsonSmallHeapTest {
  static final long HEAP_MB = 512;

  /** What the forked JVM printed (lines that say what happened); fails if it exited. */
  static List<String> run(String node, String shape, long kb, String... more) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + HEAP_MB + "m"));
    cmd.addAll(ServerJvm.collectorFor(HEAP_MB << 20, "g1"));
    if (!cmd.contains("-XX:+ExitOnOutOfMemoryError")) cmd.add("-XX:+ExitOnOutOfMemoryError");
    cmd.addAll(
        List.of(
            "-cp",
            System.getProperty("java.class.path"),
            TriggerJsonSmallHeapMain.class.getName(),
            node,
            shape,
            String.valueOf(kb)));
    cmd.addAll(List.of(more));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = node + " " + shape + " " + kb + " KB at " + HEAP_MB + " MB, exit " + p.exitValue() + ":\n" + out;
    List<String> said =
        out.lines()
            .filter(
                l ->
                    l.startsWith("answered ")
                        || l.startsWith("closed ")
                        || l.startsWith("replied ")
                        || l.startsWith("out ")
                        || l.startsWith("log never ")
                        || l.startsWith("failed")
                        || l.startsWith("out of memory"))
            .toList();
    System.out.println("SMALLHEAP trigger json " + node + " " + shape + " " + kb + " KB: exit " + p.exitValue() + " " + said);
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(said).as(what).noneMatch(l -> l.startsWith("failed") || l.startsWith("out of memory"));
    return said;
  }

  static final long SIXTEEN_MB = 16 << 10;

  @Test
  void httpInRefuses16MbOfSmallRecordsWith413InWordsAndTheServerStaysUp() throws Exception {
    List<String> said = run("http-in", "records", SIXTEEN_MB);
    assertThat(said).hasSize(2);
    assertThat(said.get(0)).startsWith("answered 413 ").contains("can never fit").doesNotContain("try again");
    assertThat(said.get(1)).isEqualTo("out 0");
  }

  @Test
  void httpStreamInRefuses16MbOfSmallRecordsWith413InWordsAndTheServerStaysUp() throws Exception {
    List<String> said = run("http-stream-in", "records", SIXTEEN_MB);
    assertThat(said).hasSize(2);
    assertThat(said.get(0)).startsWith("answered 413 ").contains("can never fit").doesNotContain("try again");
    assertThat(said.get(1)).isEqualTo("out 0");
  }

  @Test
  void webSocketInCloses16MbOfSmallRecordsWith1013AndTheServerStaysUp() throws Exception {
    assertThat(run("ws-in", "records", SIXTEEN_MB)).containsExactly("closed 1013", "out 0");
  }

  /**
   * The same records preceded by one character that {@link String#strip} takes and JSON does not
   * (U+000B): WebSocket In reads the stripped text as JSON, so its value is counted from that text
   * too. Counted from the text as it came, the scan stopped at the first character and asked for
   * 64 bytes, the parse built the whole value and the server ended.
   */
  @Test
  void webSocketInCloses16MbOfSmallRecordsAfterAStrippedCharacterAndTheServerStaysUp()
      throws Exception {
    assertThat(run("ws-in", "vt-records", SIXTEEN_MB)).containsExactly("closed 1013", "out 0");
  }

  /**
   * Preceded by a byte-order mark (U+FEFF), which the mapper does not read as JSON from a text, the
   * same records are not a value: passed on as text, as before, and not refused for a value never
   * built.
   */
  @Test
  void sixteenMbAfterAByteOrderMarkStaysTextAndIsNotRefused() throws Exception {
    check(run("http-in", "bom-records", SIXTEEN_MB - 1), "answered 202 ");
    check(run("ws-in", "bom-records", SIXTEEN_MB - 1), null);
  }

  /** What the server read before is still read: no new refusal for these sizes. */
  @Test
  void textsReadBeforeAreStillRead() throws Exception {
    for (String node : new String[] {"http-in", "ws-in"}) {
      String taken = node.equals("http-in") ? "answered 202 " : null;
      for (long kb : new long[] {1 << 10, 2 << 10, 4 << 10}) {
        check(run(node, "records", kb), taken);
      }
      for (long kb : new long[] {4 << 10, SIXTEEN_MB - 1}) {
        check(run(node, "text", kb), taken);
      }
    }
  }

  private static void check(List<String> said, String taken) {
    if (taken != null) {
      assertThat(said).hasSize(2);
      assertThat(said.get(0)).startsWith(taken);
    }
    assertThat(said).last().isEqualTo("out 1");
  }
}
