package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * {@code vars} in the JS Function (Node API 0.18): the namespace variables, read-only at every
 * depth, refused in words in sloppy code too; fetched only when used; never a secret.
 */
class JsFunctionVariablesTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static NodeHarness harness(String code) throws Exception {
    return NodeHarness.of(JsFunction.class)
        .config(Map.of("code", code))
        .variable("room", "Kitchen")
        .variable("limit", "42")
        .variable("on", "true")
        .variable("cfg", "{\"max\":3,\"list\":[1,2]}") // JSON kept as text
        .secret("token", "s3cr3t-value")
        .start();
  }

  static JsonNode once(String code) throws Exception {
    try (NodeHarness h = harness(code)) {
      h.send("{}");
      return h.next("out").payload();
    }
  }

  @Test
  void varsReadsTheNamespaceVariablesAsText() throws Exception {
    JsonNode p =
        once(
            "var cfg = JSON.parse(vars.cfg);"
                + " message.payload = { room: vars.room, limit: Number(vars.limit) + 1, text: vars.limit + 1, kind: typeof vars.limit, max: cfg.max,"
                + " second: cfg.list[1], on: vars.on === 'true', keys: Object.keys(vars).sort(),"
                + " all: JSON.parse(JSON.stringify(vars)), path: message.valueAt('vars.room') };"
                + " return message;");
    assertThat(p.path("room").asString()).isEqualTo("Kitchen");
    // text, like an environment variable: a script that wants a number says Number(…)
    assertThat(p.path("limit").asInt()).isEqualTo(43);
    assertThat(p.path("text").asString()).isEqualTo("421");
    assertThat(p.path("kind").asString()).isEqualTo("string");
    assertThat(p.path("max").asInt()).isEqualTo(3);
    assertThat(p.path("second").asInt()).isEqualTo(2);
    assertThat(p.path("on").asBoolean()).isTrue();
    assertThat(p.path("keys").toString()).isEqualTo("[\"cfg\",\"limit\",\"on\",\"room\"]");
    assertThat(p.path("all").path("cfg").asString()).isEqualTo("{\"max\":3,\"list\":[1,2]}");
    assertThat(p.path("path").asString()).isEqualTo("Kitchen");
  }

  @Test
  void everyWriteIsRefusedInWordsInSloppyCodeToo() throws Exception {
    String tryIt =
        "var r = {}; var t = function(n, f){ try { f(); r[n] = 'no error'; }"
            + " catch (e) { r[n] = e.name + ': ' + e.message; } };"
            + " t('set', function(){ vars.room = 'Hall'; });"
            + " t('add', function(){ vars.extra = 1; });"
            + " t('delete', function(){ delete vars.room; });"
            + " t('whole', function(){ vars = {}; });"
            + " r.after = vars.room + ' ' + vars.limit + ' ' + vars.on;"
            + " message.payload = r; return message;";
    JsonNode p = once(tryIt);
    String words = "TypeError: A variable cannot be changed by a flow: change it in Settings › Variables.";
    for (String n : new String[] {"set", "add", "delete", "whole"})
      assertThat(p.path(n).asString()).as(n).isEqualTo(words);
    assertThat(p.path("after").asString()).isEqualTo("Kitchen 42 true");
  }

  @Test
  void aMissingVariableIsUndefinedAndTheLogSaysSoOnce() throws Exception {
    try (NodeHarness h =
        harness(
            "message.payload = { a: vars.nope === undefined, b: typeof vars.nope,"
                + " j: JSON.stringify(vars).length > 0 }; return message;")) {
      h.send("{}");
      JsonNode p = h.next("out").payload();
      assertThat(p.path("a").asBoolean()).isTrue();
      assertThat(p.path("b").asString()).isEqualTo("undefined");
      h.send("{}");
      h.next("out");
      assertThat(h.log())
          .filteredOn(l -> l.contains("No variable"))
          .singleElement()
          .satisfies(l -> assertThat(l).contains("'nope'").contains("Settings › Variables"));
      // JSON.stringify asks for toJSON: that is no variable
      assertThat(h.log()).noneMatch(l -> l.contains("'toJSON'"));
    }
  }

  @Test
  void noSecretIsReachedThroughVarsByAnyName() throws Exception {
    JsonNode p =
        once(
            "message.payload = { a: String(vars.token), b: String(vars['token']),"
                + " c: JSON.stringify(vars), d: String(message.valueAt('vars.token')) };"
                + " return message;");
    assertThat(p.toString()).doesNotContain("s3cr3t");
    assertThat(p.path("a").asString()).isEqualTo("undefined");
    assertThat(p.path("d").asString()).isEqualTo("null");
  }

  @Test
  void eachMessageReadsAfreshAndAScriptThatDoesNotUseVarsWorksAsBefore() throws Exception {
    try (NodeHarness h =
        harness(
            "if (message.payload.use) { message.payload.room = vars.room; } return message;")) {
      h.send("{\"use\":false}");
      assertThat(h.next("out").payload().has("room")).isFalse();
      h.send("{\"use\":true}");
      assertThat(h.next("out").payload().path("room").asString()).isEqualTo("Kitchen");
      h.send("{\"use\":true}");
      assertThat(h.next("out").payload().path("room").asString()).isEqualTo("Kitchen");
    }
  }

  /**
   * A node keeps its realm across messages: after the namespace's variables change (a deploy that
   * restarts nothing), the next message's script reads the new values, not the ones the previous
   * message cached.
   */
  @Test
  void aMessageAfterAChangeReadsTheNewValuesInTheSameRealm() throws Exception {
    try (NodeHarness h = harness("message.payload = { room: vars.room }; return message;")) {
      h.send("{}");
      assertThat(h.next("out").payload().path("room").asString()).isEqualTo("Kitchen");
      var configure = h.engine().configure();
      var ns = configure.draft().configuration().namespaces().getFirst();
      Map<String, JsonNode> changed = new java.util.HashMap<>(ns.variables());
      changed.put("room", tools.jackson.databind.node.JsonNodeFactory.instance.stringNode("Hall"));
      configure.updateNamespace(ns.id(), ns.name(), changed);
      configure.deploy("test");
      h.send("{}");
      assertThat(h.next("out").payload().path("room").asString()).isEqualTo("Hall");
    }
  }
}
