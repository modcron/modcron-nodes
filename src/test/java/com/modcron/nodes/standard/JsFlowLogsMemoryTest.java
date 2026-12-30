// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A JS Function writing to a log at the memory floor: a JVM of 512 MB with the image's collector,
 * exiting on running out of memory, on the shares a server with that heap has, two nodes at once,
 * each writing the largest entries a log takes, or entries far over it, over and over. Each ends in
 * a result or a refusal in words, never an exit; every entry a script was not told was refused is
 * in the log. Inputs: {@link JsFlowLogsMemoryMain}.
 */
class JsFlowLogsMemoryTest {
  static final long HEAP = 512L << 20;

  static List<String> run(String mode, int n) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + (HEAP >> 20) + "m"));
    cmd.addAll(ServerJvm.collectorFor(HEAP));
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            JsFlowLogsMemoryMain.class.getName(),
            mode,
            String.valueOf(n)));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = mode + " " + n + ", exit " + p.exitValue() + ": " + out;
    assertThat(p.exitValue()).as(what).isZero();
    List<String> lines =
        out.lines()
            .filter(l -> l.startsWith("result") || l.startsWith("refused") || l.startsWith("out of memory"))
            .toList();
    assertThat(lines).as(what).hasSize(n).noneMatch(l -> l.startsWith("out of memory"));
    System.out.println("FLOOR js-flow-logs " + mode + " " + n + ": " + lines);
    return lines;
  }

  @Test
  void twoNodesWritingTheLargestEntriesEndInResultsOrWordsAndEveryEntryIsThere() throws Exception {
    for (String l : run("largest", 2)) {
      if (l.startsWith("refused: ")) {
        // the message itself refused for want of working memory, before the script ran
        assertThat(l).contains("working memory");
        continue;
      }
      assertThat(l)
          .contains("\"written\":" + JsFlowLogsMemoryMain.WRITES)
          .endsWith(" written " + JsFlowLogsMemoryMain.WRITES);
    }
  }

  @Test
  void twoNodesWritingEntriesFarOverTheLimitAreEachRefusedInWords() throws Exception {
    for (String l : run("over", 2)) {
      if (l.startsWith("refused: ")) {
        assertThat(l).contains("working memory");
        continue;
      }
      assertThat(l)
          .contains("\"refused\":" + JsFlowLogsMemoryMain.WRITES)
          .contains("\"name\":\"EntryRefused\"")
          .endsWith(" written 0");
    }
  }
}
