// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.EngineLimits;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What leaves Execute Script when a deploy replaces it while its script runs. */
class ExecuteScriptStopTest {
  @TempDir Path dir;

  /** Each script says it runs by writing its process id to the file it is given. */
  private static ScriptFolders scripts() throws Exception {
    return new ScriptFolders()
        .script("short.sh", "#!/bin/sh\necho half\necho $$ >> \"$1\"\nsleep 2\necho whole\n")
        .script("long.sh", "#!/bin/sh\necho half\necho $$ >> \"$1\"\nexec sleep 60\n")
        .script(
            "traps.sh",
            "#!/bin/sh\ntrap 'echo tidied; exit 0' TERM\necho half\necho $$ >> \"$1\"\n"
                + "while true; do sleep 0.1; done\n")
        .readOnly();
  }

  private Map<String, Object> config(String script, int timeLimit) {
    return ExecuteScriptTest.cfg(
        script,
        "arguments", List.of(dir.resolve("runs").toString()),
        "nonZeroIsError", false,
        "timeLimit", timeLimit);
  }

  private List<String> runs() throws Exception {
    Path runs = dir.resolve("runs");
    return Files.exists(runs) ? Files.readAllLines(runs) : List.of();
  }

  /** Starts the script, then replaces its node by a deploy. */
  private StreamFlows deployedDuring(ScriptFolders folders, String script, Duration stopWait)
      throws Exception {
    StreamFlows f =
        new StreamFlows(
            Files.createDirectories(dir.resolve("area")),
            b ->
                b.nodeTypes(ExecuteScript.class)
                    .limits(EngineLimits.DEFAULTS.withBusyNodeAtDeploy(stopWait))
                    .scriptFolders(
                        new com.modcron.engine.spi.ScriptFolders(
                            List.of(
                                new com.modcron.engine.spi.ScriptFolders.Folder(
                                    "tools", folders.tools, Set.of())),
                            4,
                            1 << 20,
                            false)));
    f.node("script", "execute-script", config(script, 60))
        .sink("out")
        .sink("err")
        .wire("start", "out", "script")
        .wire("script", "out", "out")
        .wire("script", "error", "err")
        .deploy();
    f.fire(Map.of());
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (runs().isEmpty() && System.nanoTime() < end) Thread.sleep(10);
    assertThat(runs()).as("the script runs").hasSize(1);
    f.nodes.removeIf(n -> n.id().equals("script"));
    f.node("script", "execute-script", config(script, 59)).deploy();
    return f;
  }

  @Test
  void aScriptThatEndsWithinTheStopWaitOfADeployKeepsItsWholeResult() throws Exception {
    try (ScriptFolders folders = scripts();
        StreamFlows f = deployedDuring(folders, "short.sh", Duration.ofSeconds(30))) {
      var result = StreamFlows.await("out", Duration.ofSeconds(10)).payload();
      assertThat(result.get("exitCode").asInt()).isZero();
      assertThat(result.get("stdout").asString()).isEqualTo("half\nwhole\n");
      assertThat(runs()).as("run once").hasSize(1);
      assertThat(StreamFlows.all("err")).isEmpty();
    }
  }

  /** The second script catches the signal and exits 0, which alone would look like success. */
  @ParameterizedTest
  @ValueSource(strings = {"long.sh", "traps.sh"})
  void aScriptStillRunningPastTheStopWaitLeavesByTheErrorOutputOnly(String script)
      throws Exception {
    try (ScriptFolders folders = scripts();
        StreamFlows f = deployedDuring(folders, script, Duration.ofSeconds(1))) {
      var error = StreamFlows.await("err", Duration.ofSeconds(15));
      assertThat(error.error().what())
          .startsWith("interrupted: the node was stopped while handling this message")
          .contains("did not finish within");
      Thread.sleep(500); // a result the handler went on to send would be here by now
      assertThat(StreamFlows.all("out")).isEmpty();
      assertThat(StreamFlows.all("err")).isEmpty();
      assertThat(runs()).as("run once").hasSize(1);
    }
  }
}
