// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * At the proven floor, 512 MB on G1, with the shares a server of that heap has: the most realms
 * one JS Function can have (one per worker, at the engine's largest number of workers) ended by
 * their time limit while each stands in a wait of the server that no interrupt ends. Each close
 * then waits on a platform thread of its own (there is no other bound on them than one per realm):
 * the run shows what those threads take, that every script still ends in words once its wait
 * returns, and that no close and no thread is left after. Inputs: {@link JsEndAsideSmallHeapMain}.
 */
class JsEndAsideSmallHeapTest {
  /** The engine's largest number of workers for a node: as many realms as one node can have. */
  static final int WORKERS = com.modcron.engine.configuration.EngineSettings.MAX_WORKERS;

  @Test
  void theClosesOfTheMostRealmsANodeHasWaitOnThreadsOfTheirOwnAndAreGoneAfterAt512MbOnG1()
      throws Exception {
    long heap = 512L << 20;
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx512m", "-XX:NativeMemoryTracking=summary"));
    cmd.addAll(ServerJvm.collectorFor(heap, "g1"));
    String api = System.getProperty("modcron.node-api.version");
    if (api != null) cmd.add("-Dmodcron.node-api.version=" + api);
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            JsEndAsideSmallHeapMain.class.getName(),
            Integer.toString(WORKERS)));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = "512 MB G1, " + WORKERS + " workers, exit " + p.exitValue() + ":\n" + out;
    assertThat(p.exitValue()).as(what).isZero();
    System.out.println("SMALLHEAP js end aside 512:\n" + out);

    assertThat(out)
        .as(what)
        .contains(
            "standing: " + WORKERS + ", closes aside: " + WORKERS + ", closer threads: " + WORKERS)
        .contains("ended in words: " + WORKERS + " of " + WORKERS)
        .contains(", closes aside 0, closer threads 0");
    // n: closes already begun when all stood (a host slow to start the scripts); the figures are
    // over the others, and some must be left to measure
    int begun = Integer.parseInt(out.replaceAll("(?s).*closes aside then: (\\d+).*", "$1"));
    assertThat(begun).as(what).isLessThan(WORKERS);
    int stood = count(out, "stood: ");
    int during = count(out, "during: ");
    int after = count(out, "after: ");
    // the closers are counted by name above; the JVM's own count of its threads also holds threads
    // of the JVM that come and go (one went between two looks), so a few either way
    assertThat(during - stood).as(what).isGreaterThanOrEqualTo(WORKERS - begun - 4);
    // the closers' threads are gone (others of the JVM may come and go: a few either way)
    assertThat(after).as(what).isLessThanOrEqualTo(stood + 4);
  }

  private static int count(String out, String line) {
    String l = out.lines().filter(x -> x.startsWith(line)).findFirst().orElseThrow();
    return Integer.parseInt(l.substring(line.length(), l.indexOf(' ', line.length())));
  }
}
