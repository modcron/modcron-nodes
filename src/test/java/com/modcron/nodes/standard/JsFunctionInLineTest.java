// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * On a server that makes scripts wait in line for their turn to compute: JS Function on the shared
 * threads of a JVM with two of them (one turn), real loops holding the turn ({@link JsInLineMain}).
 * Skipped on a server without the line and its call, unless {@link TimeHeldUpServer#REQUIRED} is
 * set.
 */
class JsFunctionInLineTest {

  @BeforeEach
  void server() {
    TimeHeldUpServer.required();
  }

  record Out(long millis, String words) {}

  static Map<String, Out> run(String row) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        new ArrayList<>(
            List.of(java, "-Xmx512m", "-Djdk.virtualThreadScheduler.parallelism=2", "--enable-native-access=ALL-UNNAMED"));
    String api = System.getProperty("modcron.node-api.version");
    if (api != null) cmd.add("-Dmodcron.node-api.version=" + api);
    cmd.addAll(List.of("-cp", System.getProperty("java.class.path"), JsInLineMain.class.getName(), row));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    assertThat(out).as(row + ", exit " + p.exitValue() + ":\n" + out).contains("DONE");
    Map<String, Out> got = new HashMap<>();
    out.lines()
        .filter(l -> l.startsWith("RESULT "))
        .forEach(
            l -> {
              String[] f = l.split(" ", 4);
              got.put(f[1], new Out(Long.parseLong(f[2]), f[3]));
            });
    System.out.println("IN LINE " + row + ": " + got);
    return got;
  }

  static String limitWords(int limit) {
    return "The script ran longer than the time limit of " + limit + " ms";
  }

  @Test
  void aScriptHeldUpInLineByALoopForLongerThanItsLimitEndsWell() throws Exception {
    Map<String, Out> got = run("held-up");
    assertThat(got.get("H").words()).isEqualTo(limitWords(1000));
    assertThat(got.get("X").words()).isEqualTo("no error");
  }

  @Test
  void aLimitAboveASecondOnTheSharedThreadsWhenTheOwnThreadsAreUsedUpLeavesOutItsTimeInLine()
      throws Exception {
    Map<String, Out> got = run("own-threads-used-up");
    assertThat(got.get("H").words()).isEqualTo(limitWords(3000));
    assertThat(got.get("X").words()).isEqualTo("no error");
  }

  @Test
  void aScriptThatUsedUpItsLimitAtTheStoreLeavesTheLineAtOnceWhileALoopIsEndedAtItsOwnLimit()
      throws Exception {
    Map<String, Out> got = run("used-up-at-the-store");
    assertThat(got.get("X").words()).startsWith(limitWords(300));
    assertThat(got.get("H").words()).isEqualTo(limitWords(1000));
    assertThat(got.get("X").millis()).as("X did not wait for the loop's end").isLessThan(got.get("H").millis());
  }

  @Test
  void anEndlessLoopThatWritesOnEveryRoundAmongLoopsIsEnded() throws Exception {
    Map<String, Out> got = run("writes-in-a-loop");
    assertThat(got.get("W").words()).startsWith(limitWords(300));
    assertThat(got.get("H").words()).isEqualTo(limitWords(2000));
  }
}
