// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * File Watch in front of a held node with an inbox limit of its own (see {@link FileWatchHeld}), on
 * the real engine in a JVM of its own:
 * while an emit waits for room the alarm counts the changes that wait, a stop ends at once, and after the
 * start nothing is lost beyond what the help says (the 100 in the held inbox, the one inside its
 * emit, then at most 1,000 kept, and the log says how many were not). How many were not kept is
 * told where it outlasts the stop: the server log at the stop, and the node's log and alarm at the
 * start (which writes an event); the alarm stays while what was kept is sent, and ends once a change
 * seen since the start is.
 */
class FileWatchHeldTest {
  @Test
  void behindAHeldInboxTheWaitIsToldAndAStopEndsAtOnce() throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    // a JVM of its own: a stop that hangs keeps the engine running, and must fail, not stick
    check(
        fork(
            List.of(
                java,
                "-cp",
                System.getProperty("java.class.path"),
                FileWatchHeldSmallHeapMain.class.getName())));
  }

  /** The scenario's lines from a JVM of its own, which must end by itself. */
  static List<String> fork(List<String> cmd) throws Exception {
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    assertThat(p.exitValue()).as("ended without exiting; output: " + out).isZero();
    return out.lines()
        .filter(l -> l.matches("^(clock|alarm|stop|log|arrived|close|server|event)\\b.*"))
        .toList();
  }

  static void check(List<String> out) {
    String all = String.join("\n", out);
    System.out.println(all);
    assertThat(out).as(all).doesNotContain("clock: hung", "stop: hung", "close: hung");
    // the alarm counts the node's own queue, whether the engine refuses or makes it wait
    assertThat(all)
        .containsPattern("alarm: the flow is backed up: 1,900 changes wait since \\d\\d:\\d\\d UTC");
    long stopMs = Long.parseLong(value(out, "stop ms: "));
    // the stop ends the waiting emit at once (the engine takes that change), well inside the
    // server's drain window (60 s), without waiting out its own bound for it
    assertThat(stopMs).as(all).isLessThan(FileWatch.STOP_WAIT.toMillis());
    assertThat(all).doesNotContain("when the node stopped: it is not kept");
    assertThat(all).contains("log: 1,000 changes wait for the flow: they are kept");
    assertThat(all)
        .contains(
            "log: 899 waiting changes were not kept over the stop, so they are not sent: more than"
                + " this node keeps over a stop (at most 1,000 changes or 256 KB).");
    assertThat(all).contains("log: 1,000 changes kept from before the node stopped");
    assertThat(all)
        .contains(
            "server: File Watch 'File Watch' (flow 'harness' in namespace 'default'): 899 waiting changes"
                + " were not kept over the stop, so they are not sent: more than the node keeps over"
                + " a stop (at most 1,000 changes or 256 KB). The node says so when it starts.");
    assertThat(all).contains("log: 899 changes from before the stop were not kept.");
    assertThat(out).contains("alarm after start: 899 changes from before the stop were not kept");
    assertThat(out).contains("alarm after kept: 899 changes from before the stop were not kept");
    assertThat(out).contains("alarm after new: none");
    // the alarm is written to the event log at the start, and its end once a new change is sent
    assertThat(out).contains("event: node-alarm 899 changes from before the stop were not kept");
    assertThat(out)
        .anyMatch(
            l ->
                l.startsWith("event: node-alarm-ended ")
                    && l.endsWith("(the node cleared it): 899 changes from before the stop were not kept"));
    // the 100 in the held inbox, the 101st handed over by the stop, the 1,000 kept: once each
    assertThat(all).contains("arrived: 1101 distinct, 0 twice");
    long closeMs = Long.parseLong(value(out, "close ms: "));
    assertThat(closeMs).as(all).isLessThan(30_000);
  }

  private static String value(List<String> out, String prefix) {
    return out.stream()
        .filter(l -> l.startsWith(prefix))
        .map(l -> l.substring(prefix.length()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no " + prefix + " in " + out));
  }
}
