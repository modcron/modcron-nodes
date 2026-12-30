// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Big blocks at the proven floor, 512 MB on G1, with the shares a server of that heap has: one
 * Uint8Array of 216 MB in each of ten messages, each sent the moment the one before has come out,
 * is made every time (the ask waits for the server's own collection, which reads the one before as
 * let go of); six kept Uint8Arrays of 100 MB end in the server's refusal of a block it can never
 * give, in words that say "ever", at once, every time (never the memory watch's words). Inputs:
 * {@link JsGrowingSmallHeapMain}.
 */
class JsBlocksWaitSmallHeapTest {
  static final int ROUNDS = 4;

  /** What the forked JVM of 512 MB on G1 printed for {@code args}; fails if it did not end well. */
  static String fork(String... args) throws Exception {
    long heap = 512L << 20;
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx512m"));
    cmd.addAll(ServerJvm.collectorFor(heap, "g1"));
    cmd.add("-Djs.small-heap.gc=g1");
    String api = System.getProperty("modcron.node-api.version");
    if (api != null) cmd.add("-Dmodcron.node-api.version=" + api);
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            JsGrowingSmallHeapMain.class.getName()));
    cmd.addAll(List.of(args));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = "512 MB G1 " + String.join(" ", args) + ", exit " + p.exitValue() + ":\n" + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(out).as(what).doesNotContain("out of memory").doesNotContain("nothing came out");
    System.out.println("SMALLHEAP js blocks wait 512 " + String.join(" ", args) + ":\n" + out);
    return out;
  }

  @Test
  void aBlockOf216MbRightAfterAnotherIsLetGoOfIsMadeAt512MbOnG1() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      String out = fork("after", "block-216", "10");
      assertThat(out.lines().filter(l -> l.startsWith("after ")).toList())
          .as(out)
          .hasSize(10)
          .allSatisfy(l -> assertThat(l).endsWith(": result"));
    }
  }

  @Test
  void sixKeptBuffersOf100MbEndInTheServersNeverAtOnceAt512MbOnG1() throws Exception {
    for (int i = 0; i < FullRun.rounds(ROUNDS); i++) {
      List<String> said = JsLargeBlockSmallHeapTest.run(512, "g1", "kept-100", 1, 1, false);
      assertThat(said)
          .singleElement()
          .asString()
          .startsWith(
              "words: The script failed: RangeError: The script cannot make a typed array or ArrayBuffer"
                  + " of 100 MB at once, more than the server can ever give this script. ")
          .contains(Refusal.EVER);
      // a bound for a hang only: the words above say "ever", which is said without a wait for room
      double seconds = Double.parseDouble(said.getFirst().replaceAll(".* after ([0-9.]+) s$", "$1"));
      assertThat(seconds).as(said.getFirst()).isLessThan(30.0);
    }
  }
}
