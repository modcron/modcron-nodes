// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.modcron.engine.EngineLimits;
import com.modcron.node.NodeType;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What a deploy or a reset does to a ping that is running, through a real engine. */
class PingStopTest {
  /** Ping running the stand-in command of the current test. */
  @NodeType(id = "stop-test-ping", name = "Ping with a stand-in command", category = "network")
  public static class StandInPing extends Ping {
    static volatile String command;

    public StandInPing() {
      super(command);
    }
  }

  @TempDir Path dir;

  @BeforeEach
  void linux() {
    assumeTrue(System.getProperty("os.name").toLowerCase().contains("linux"));
  }

  /** A stand-in ping that notes the process of each run in 'runs', then does the rest. */
  private void command(String rest) throws IOException {
    Path script = dir.resolve("ping");
    Files.writeString(script, "#!/bin/sh\necho $$ >> \"" + dir + "/runs\"\n" + rest);
    script.toFile().setExecutable(true);
    StandInPing.command = script.toString();
  }

  private List<Long> runs() throws IOException {
    Path runs = dir.resolve("runs");
    return Files.exists(runs)
        ? Files.readAllLines(runs).stream().filter(l -> !l.isBlank()).map(Long::parseLong).toList()
        : List.of();
  }

  private StreamFlows running(Duration stopWait) throws Exception {
    return running(stopWait, config(2));
  }

  private StreamFlows running(Duration stopWait, Ping.Config config) throws Exception {
    StreamFlows f =
        new StreamFlows(
            Files.createDirectories(dir.resolve("area")),
            b ->
                b.nodeTypes(StandInPing.class)
                    .limits(EngineLimits.DEFAULTS.withBusyNodeAtDeploy(stopWait)));
    f.node("ping", "stop-test-ping", config)
        .sink("out")
        .sink("err")
        .wire("start", "out", "ping")
        .wire("ping", "out", "out")
        .wire("ping", "error", "err")
        .deploy();
    f.fire(Map.of());
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (runs().isEmpty() && System.nanoTime() < end) Thread.sleep(10);
    assertThat(runs()).as("the command runs").hasSize(1);
    return f;
  }

  private static Ping.Config config(int timeoutSeconds) {
    return new Ping.Config("127.0.0.1", 4, timeoutSeconds, 1.0, null, null);
  }

  /** Deploys a changed setting, so the running node is replaced. */
  private static void redeploy(StreamFlows f) throws Exception {
    f.nodes.removeIf(n -> n.id().equals("ping"));
    f.node("ping", "stop-test-ping", config(3)).deploy();
  }

  private static void assertEnded(long pid) throws InterruptedException {
    long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (alive(pid) && System.nanoTime() < end) Thread.sleep(20);
    assertThat(alive(pid)).as("the ping command still runs").isFalse();
  }

  private static boolean alive(long pid) {
    return ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false);
  }

  @Test
  void aDeployDuringAShortPingKeepsItsResultInsteadOfPingingAgain() throws Exception {
    command("sleep 2\ncat <<'EOF'\n" + PingTest.LINUX_OUTPUT + "EOF\n");
    try (StreamFlows f = running(Duration.ofSeconds(30))) {
      redeploy(f);
      var out = StreamFlows.await("out", Duration.ofSeconds(10));
      assertThat(out.payload().get("received").asInt()).isEqualTo(3);
      assertThat(runs()).as("pinged once").hasSize(1);
      assertThat(StreamFlows.all("err")).isEmpty();
    }
  }

  @Test
  void aPingLongerThanTheStopWaitLeavesByTheErrorOutputAndLeavesNoCommandRunning()
      throws Exception {
    command("exec sleep 60\n");
    try (StreamFlows f = running(Duration.ofSeconds(1))) {
      redeploy(f);
      var error = StreamFlows.await("err", Duration.ofSeconds(10));
      assertThat(error.error().what())
          .startsWith("interrupted: the node was stopped while handling this message")
          .contains("did not finish within");
      assertEnded(runs().getFirst());
      assertThat(runs()).as("not pinged again").hasSize(1);
      assertThat(StreamFlows.all("out")).isEmpty();
    }
  }

  /** One ping of one second, a second apart: the command gets 7 seconds in all. */
  @Test
  void aCommandThatNeverEndsIsEndedAtTheNodesOwnLimit() throws Exception {
    command("exec sleep 60\n");
    try (StreamFlows f = running(Duration.ofSeconds(30), new Ping.Config("127.0.0.1", 1, 1, 1.0, null, null))) {
      var error = StreamFlows.await("err", Duration.ofSeconds(30));
      assertThat(error.error().what()).contains("The ping command did not finish within 7 seconds");
      assertEnded(runs().getFirst());
      assertThat(StreamFlows.all("out")).isEmpty();
    }
  }

  @Test
  void aResetEndsTheCommandInsteadOfWaitingForIt() throws Exception {
    command("exec sleep 60\n");
    try (StreamFlows f = running(Duration.ofSeconds(30))) {
      f.engine.operate().perform("test", "ping", "reset", null);
      assertEnded(runs().getFirst());
      assertThat(StreamFlows.all("out")).isEmpty();
    }
  }
}
