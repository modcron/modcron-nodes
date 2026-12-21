// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A JSON text whose value counts more than the whole heap (16 MB of small records at 512 MB) can
 * never fit, whatever words the refusal came in: the three nodes tell it by the size, not by the
 * server's words ({@link Refusal#never}). The memory here refuses in the words of "not now".
 */
class NeverFallbackSmallHeapTest {

  static String run(String node) throws Exception {
    return run(node, "records");
  }

  static String run(String node, String shape) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx512m"));
    cmd.addAll(ServerJvm.collectorFor(512L << 20, "g1"));
    cmd.addAll(
        List.of(
            "-cp",
            System.getProperty("java.class.path"),
            NeverFallbackMain.class.getName(),
            node,
            shape));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    assertThat(p.exitValue()).as(out).isZero();
    return out.lines().filter(l -> l.startsWith("answered ") || l.startsWith("closed ")).findFirst().orElse(out);
  }

  @Test
  void httpInAnswers413ForAValueLargerThanTheHeapWhateverTheWords() throws Exception {
    assertThat(run("http-in")).isEqualTo("answered 413 none");
  }

  @Test
  void httpStreamInAnswers413ForAValueLargerThanTheHeapWhateverTheWords() throws Exception {
    assertThat(run("http-stream-in")).isEqualTo("answered 413 none");
  }

  @Test
  void webSocketInSaysItCanNeverFitForAValueLargerThanTheHeapWhateverTheWords() throws Exception {
    assertThat(run("ws-in")).isEqualTo("closed 1013 " + Refusal.CLOSE_REASON);
  }

  /**
   * The same records preceded by a character that {@link String#strip} takes and JSON does not:
   * WebSocket In reads the stripped text, so it tells the sender by that text's count that the
   * message can never fit, not "try again later".
   */
  @Test
  void webSocketInSaysItCanNeverFitForAValueLargerThanTheHeapAfterAStrippedCharacter()
      throws Exception {
    assertThat(run("ws-in", "vt-records")).isEqualTo("closed 1013 " + Refusal.CLOSE_REASON);
  }
}
