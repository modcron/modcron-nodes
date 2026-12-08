// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.DraftView;
import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** Execute Script with real scripts in a read-only folder, through the engine. */
class ExecuteScriptTest {
  static Map<String, Object> cfg(String script, Object... more) {
    Map<String, Object> m = new java.util.HashMap<>();
    m.put("folder", "tools");
    m.put("script", script);
    for (int i = 0; i < more.length; i += 2) m.put((String) more[i], more[i + 1]);
    return m;
  }

  static NodeHarness.Builder node(ScriptFolders f, Map<String, Object> config) {
    return NodeHarness.of(ExecuteScript.class).config(config).scriptFolder("tools", f.tools);
  }

  static List<Problem> validate(Map<String, ?> values, List<String> outsideTriggers) {
    return validate(values, outsideTriggers, List.of("tools"));
  }

  static List<Problem> validate(Map<String, ?> values, List<String> outsideTriggers, List<String> folders) {
    DraftView draft =
        new DraftView() {
          public boolean reachableDownstream(String id) { return false; }
          public boolean reachableUpstream(String id) { return false; }
          public boolean secretExists(String name) { return true; }
          public boolean variableExists(String name) { return true; }
          public boolean outputWired(String output) { return true; }
          @Override
          public List<String> outsideInputTriggersUpstream() { return outsideTriggers; }
          @Override
          public List<String> scriptFolders() { return folders; }
        };
    return new ExecuteScript().validate(Configs.build(ExecuteScript.Config.class, values), draft);
  }

  @Test
  void argumentsReachTheScriptAsTheyAreNeverThroughAShell() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual();
        NodeHarness h = node(f, cfg("echo.sh", "arguments", List.of("a b", "$HOME", "; rm -rf /", "{{payload.x}}", "it's \"q\""))).start()) {
      h.send("{\"x\":\"`id`\"}");
      JsonNode r = h.next("out").payload();
      assertThat(r.get("stdout").asString()).isEqualTo("[a b]\n[$HOME]\n[; rm -rf /]\n[`id`]\n[it's \"q\"]\n");
      assertThat(r.get("exitCode").asInt()).isZero();
      assertThat(r.get("timedOut").asBoolean()).isFalse();
      assertThat(r.get("truncated").asBoolean()).isFalse();
      assertThat(r.has("tookMs")).isTrue();
    }
  }

  @Test
  void stdinFromTextAndFromAnAttachment() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual()) {
      try (NodeHarness h = node(f, cfg("cat.sh", "stdinFrom", "payload-text", "textPath", "payload.t")).start()) {
        h.send("{\"t\":\"héllo\"}");
        assertThat(h.next("out").payload().get("stdout").asString()).isEqualTo("héllo");
      }
      try (NodeHarness h = node(f, cfg("cat.sh", "stdinFrom", "attachment", "attachmentName", "in")).start()) {
        h.send(h.message("{}").withAttachment("in", "application/octet-stream", new byte[] {'a', 'b'}));
        assertThat(h.next("out").payload().get("stdout").asString()).isEqualTo("ab");
      }
    }
  }

  @Test
  void theEnvironmentIsCleanPlusTheRowsAndASecretComesFromAService() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual()) {
      try (NodeHarness h =
          node(f, cfg("env.sh", "environment", List.of(Map.of("name", "FOO", "value", "x{{payload.v}}")))).start()) {
        h.send("{\"v\":\"y\"}");
        assertThat(h.next("out").payload().get("stdout").asString()).isEqualTo("FOO=xy HOME_SET=yes LEAK=\n");
      }
      try (NodeHarness h =
          node(f, cfg("secret.sh", "environment", List.of(Map.of("name", "TOKEN", "secretFrom", "tok")), "resultPath", "payload.r"))
              .service("tok", new ScriptSecret("s3cr3t-value"))
              .start()) {
        h.send("{}");
        assertThat(h.next("out").payload().at("/r/stdout").asString()).isEqualTo("got s3cr3t-value\n");
        assertThat(String.join("\n", h.log())).doesNotContain("s3cr3t-value");
      }
    }
  }

  @Test
  void aSecretIsBlankedInTheErrorAndNeverInTheLog() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual();
        NodeHarness h =
            node(f, cfg("secret.sh", "nonZeroIsError", true, "environment", List.of(Map.of("name", "TOKEN", "secretFrom", "tok"))))
                .service("tok", new ScriptSecret("s3cr3t-value"))
                .start()) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).contains("exit code 4").contains("bad •••").doesNotContain("s3cr3t-value");
      assertThat(String.join("\n", h.log())).doesNotContain("s3cr3t-value");
    }
  }

  @Test
  void exitCodesAreAResultOrWithTheOptionAnError() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual()) {
      try (NodeHarness h = node(f, cfg("fail.sh")).start()) {
        h.send("{}");
        JsonNode r = h.next("out").payload();
        assertThat(r.get("exitCode").asInt()).isEqualTo(3);
        assertThat(r.get("stderr").asString()).isEqualTo("one\noops\n");
      }
      try (NodeHarness h = node(f, cfg("fail.sh", "nonZeroIsError", true)).start()) {
        h.send("{}");
        assertThat(h.nextError().error().what()).contains("exit code 3").contains("one\noops");
      }
    }
  }

  @Test
  void outputAsAttachmentsKeepsTheBytes() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual();
        NodeHarness h = node(f, cfg("echo.sh", "arguments", List.of("hi"), "outputAs", "attachments")).start()) {
      h.send("{}");
      Message m = h.next("out");
      assertThat(new String(m.attachments().get("stdout").bytesDoNotModify())).isEqualTo("[hi]\n");
      assertThat(m.attachments()).containsKey("stderr");
      assertThat(m.payload().get("stdout").asInt()).isEqualTo(5);
    }
  }

  @Test
  void aNameOutsideTheFolderIsRefusedInWordsAndNothingRuns() throws Exception {
    Path marker;
    try (ScriptFolders f = ScriptFolders.usual()) {
      marker = f.root.resolve("marker");
      for (String name : List.of("../mark.sh", "/bin/ls", "nothing.sh", "a/../mark.sh", "..", "mark.sh\n")) {
        try (NodeHarness h = node(f, cfg("{{payload.s}}", "environment", List.of(Map.of("name", "MARKER", "value", marker.toString())))).start()) {
          h.send(h.message("{\"s\":" + tools.jackson.databind.json.JsonMapper.builder().build().writeValueAsString(name) + "}"));
          assertThat(h.nextError().error().what()).as(name).containsIgnoringCase("script").doesNotContain("\n\n");
        }
      }
      assertThat(marker).doesNotExist();
    }
  }

  @Test
  void aMissingScriptSaysWhatTheFolderHas() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual();
        NodeHarness h = node(f, cfg("nothing.sh")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("no script 'nothing.sh'").contains("echo.sh");
    }
  }

  @Test
  void aServerWithNoScriptFoldersSaysSoInWords() {
    try (NodeHarness h = NodeHarness.of(ExecuteScript.class).config(cfg("echo.sh")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("no script folders");
    }
  }

  @Test
  void simulateRunsNothingAndShowsNoSecret() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual()) {
      Path marker = f.root.resolve("marker");
      try (NodeHarness h =
          node(f, cfg("mark.sh", "arguments", List.of("x y"), "environment",
                  List.of(Map.of("name", "MARKER", "value", marker.toString()), Map.of("name", "TOKEN", "secretFrom", "tok"))))
              .service("tok", new ScriptSecret("s3cr3t-value"))
              .simulating(true)
              .start()) {
        h.send("{}");
        JsonNode r = h.next("out").payload();
        assertThat(r.get("simulated").asBoolean()).isTrue();
        assertThat(r.get("script").asString()).isEqualTo("mark.sh");
        assertThat(r.get("arguments").get(0).asString()).isEqualTo("x y");
        assertThat(r.get("environment").toString()).contains("MARKER").contains("TOKEN");
        assertThat(r.toString()).doesNotContain("s3cr3t-value");
        assertThat(String.join("\n", h.log())).doesNotContain("s3cr3t-value");
      }
      assertThat(marker).doesNotExist();
    }
  }

  @Test
  void stoppingTheNodeDuringARunStopsTheScriptAndItIsNotRunAgain() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual()) {
      Path pid = f.root.resolve("pid");
      Path marker = f.root.resolve("count");
      NodeHarness h = node(f, cfg("slow.sh", "timeLimit", 30, "environment", List.of(Map.of("name", "PIDFILE", "value", pid.toString())))).start();
      h.send("{}");
      for (int i = 0; i < 200 && !Files.exists(pid); i++) Thread.sleep(25);
      long child = Long.parseLong(Files.readString(pid).strip());
      h.close();
      Thread.sleep(500);
      assertThat(ProcessHandle.of(child).map(ProcessHandle::isAlive).orElse(false)).isFalse();
      assertThat(marker).doesNotExist();
    }
  }

  @Test
  void theDraftCheckAsksForAFolderAScriptAndGoodNames() {
    assertThat(validate(Map.of(), List.of())).extracting(Problem::field).contains("folder", "script");
    assertThat(validate(cfg("../x.sh"), List.of())).anyMatch(p -> p.field().equals("script") && p.message().contains("'..'"));
    assertThat(validate(cfg("a/b.sh"), List.of())).anyMatch(p -> p.field().equals("script") && p.message().contains("no '/'"));
    assertThat(validate(cfg("a.sh", "environment", List.of(Map.of("name", "1X"))), List.of())).anyMatch(p -> p.field().equals("environment"));
    assertThat(validate(cfg("a.sh"), List.of())).isEmpty();
  }

  @Test
  void theDraftCheckWarnsWhenOutsideInputChoosesTheScriptOrItsArguments() {
    var plain = validate(cfg("a.sh", "arguments", List.of("fixed")), List.of("HTTP In"));
    assertThat(plain).isEmpty();
    var arg = validate(cfg("a.sh", "arguments", List.of("{{payload.q}}")), List.of("Hook"));
    assertThat(arg).hasSize(1);
    assertThat(arg.getFirst().severity()).isEqualTo(com.modcron.node.Severity.WARNING);
    assertThat(arg.getFirst().message()).contains("Hook").contains("Modcron's own user");
    assertThat(validate(cfg("{{payload.s}}"), List.of("Hook"))).hasSize(1);
    assertThat(validate(cfg("a.sh", "arguments", List.of("{{payload.q}}")), List.of())).isEmpty();
  }

  @Test
  void theDraftCheckSaysWhenTheServerHasNoScriptFoldersOrNotThisOne() {
    var none = validate(cfg("a.sh"), List.of(), List.of());
    assertThat(none).hasSize(1);
    assertThat(none.getFirst().field()).isEqualTo("folder");
    assertThat(none.getFirst().message()).startsWith("This server has no script folders");
    var other = validate(cfg("a.sh", "folder", "ops"), List.of(), List.of("tools", "backups"));
    assertThat(other).hasSize(1);
    assertThat(other.getFirst().message()).isEqualTo("No script folder 'ops' here; there are [tools, backups].");
  }

  @Test
  void folderAndScriptAreLiveChoices() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual();
        NodeHarness h = node(f, cfg("echo.sh")).start()) {
      assertThat(h.options("folder")).extracting(com.modcron.node.Choice::value).containsExactly("tools");
      assertThat(h.options("script")).extracting(com.modcron.node.Choice::value).noneMatch(n -> n.contains("/")).contains("echo.sh");
      assertThat(h.options("script")).extracting(com.modcron.node.Choice::value).contains("echo.sh", "cat.sh").doesNotContain("..");
    }
  }

  @Test
  void aTemplatedScriptNameStillRuns() throws Exception {
    try (ScriptFolders f = ScriptFolders.usual();
        NodeHarness h = node(f, cfg("{{payload.s}}", "arguments", List.of("z"))).start()) {
      h.send("{\"s\":\"echo.sh\"}");
      assertThat(h.next("out").payload().get("stdout").asString()).isEqualTo("[z]\n");
    }
  }

  @Test
  void theHelpSaysPlainlyWhoRunsTheScript() {
    var info = ExecuteScript.class.getAnnotation(com.modcron.node.NodeType.class);
    assertThat(info.description())
        .contains("runs as Modcron's own user and can do whatever that user can")
        .contains("keep those folders read-only")
        .contains("no script folders");
  }
}
