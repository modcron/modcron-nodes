// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import com.modcron.node.ScriptResult;
import com.modcron.node.ScriptRun;
import com.modcron.node.Scripts;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/** A run reported with a negative exit code and no time limit passed, which no local script gives. */
class ExecuteScriptEndedTest {
  @Test
  void aRunThatWasNotSeenToEndIsAnError() throws Exception {
    ExecuteScript.Config config =
        Json.MAPPER.convertValue(ExecuteScriptTest.cfg("gone.sh"), ExecuteScript.Config.class);
    Scripts scripts =
        new Scripts() {
          @Override
          public ScriptResult run(ScriptRun run) {
            return new ScriptResult(-1, new byte[0], new byte[0], false, false, Duration.ZERO);
          }

          @Override
          public List<String> list(String folder) {
            return List.of("gone.sh");
          }
        };
    var host =
        new TestHost<ExecuteScript.Config>(config) {
          @Override
          public Scripts scripts() {
            return scripts;
          }
        };
    assertThatThrownBy(() -> new ExecuteScript().onMessage(TestMessage.of("{}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessage("The script tools/gone.sh was stopped before it ended.");
  }
}
