// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** The limit tests of Execute Script: the time limit and the output limit. */
class ExecuteScriptLimitTest {
  @Test
  void theTimeLimitStopsTheScriptAndItsChildrenAndGoesToTheErrorOutputInWords() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual()) {
      Path pid = f.root.resolve("pid");
      try (NodeHarness h =
          ExecuteScriptTest.node(f, ExecuteScriptTest.cfg("slow.sh", "timeLimit", 1, "environment", List.of(Map.of("name", "PIDFILE", "value", pid.toString()))))
              .start()) {
        h.send("{}");
        String what = h.nextError().error().what();
        assertThat(what).contains("tools/slow.sh").contains("time limit of 1 s").contains("children");
        long child = Long.parseLong(Files.readString(pid).strip());
        Thread.sleep(500);
        assertThat(ProcessHandle.of(child).map(ProcessHandle::isAlive).orElse(false)).isFalse();
        h.expectNothing(java.time.Duration.ofMillis(200)); // not run again
      }
    }
  }

  @Test
  void outputPastTheLimitIsDroppedAndMarkedTruncatedNotAnError() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual();
        NodeHarness h = ExecuteScriptTest.node(f, ExecuteScriptTest.cfg("loud.sh", "outputLimit", 100)).start()) {
      h.send("{}");
      JsonNode r = h.next("out").payload();
      assertThat(r.get("truncated").asBoolean()).isTrue();
      assertThat(r.get("stdout").asString()).hasSize(100 * 1024);
      assertThat(r.get("stderr").asString()).hasSize(100 * 1024);
      assertThat(r.get("exitCode").asInt()).isZero();
    }
  }

  @Test
  void theDefaultOutputLimitIsOneMiBEach() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual();
        NodeHarness h = ExecuteScriptTest.node(f, ExecuteScriptTest.cfg("loud.sh")).start()) {
      h.send("{}");
      JsonNode r = h.next("out").payload();
      assertThat(r.get("truncated").asBoolean()).isTrue();
      assertThat(r.get("stdout").asString()).hasSize(1024 * 1024);
      assertThat(r.get("stderr").asString()).hasSize(1024 * 1024);
    }
  }

  @Test
  void limitsThatMakeNoSenseAreRefusedByTheDraftCheck() {
    assertThat(ExecuteScriptTest.validate(ExecuteScriptTest.cfg("a.sh", "timeLimit", 0), List.of())).extracting(p -> p.field()).contains("timeLimit");
    assertThat(ExecuteScriptTest.validate(ExecuteScriptTest.cfg("a.sh", "timeLimit", 0), List.of())).extracting(p -> p.message()).anySatisfy(m -> assertThat(m).contains("Script time limit must be"));
    assertThat(ExecuteScriptTest.validate(ExecuteScriptTest.cfg("a.sh", "outputLimit", 0), List.of())).extracting(p -> p.field()).contains("outputLimit");
  }
}
