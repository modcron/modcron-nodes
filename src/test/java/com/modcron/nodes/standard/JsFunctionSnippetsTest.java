// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Context;
import com.modcron.node.ErrorRecord;
import com.modcron.node.Hop;
import com.modcron.node.Snippet;
import com.modcron.node.NodeError;
import com.modcron.testing.CodeHelp;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * Every snippet of the Insert menu, put into the starting script and run through the real JS
 * Function, and checked for what its label says. A snippet that does not compile, or throws when it
 * should not, fails here.
 */
class JsFunctionSnippetsTest {
  static final Duration SOON = Duration.ofSeconds(10);
  static final Duration QUIET = Duration.ofMillis(300);

  /** The snippets the Code field carries, as the editor's Insert menu gets them. */
  static final List<Snippet> ALL =
      List.of(JsFunctionStartingScriptTest.codeField().snippets());

  static String snippet(String label) {
    return ALL.stream()
        .filter(s -> s.label().equals(label))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no snippet labelled " + label))
        .code();
  }

  /** The starting script with the snippet put in before its return, then {@code after}. */
  static String inserted(String label, String after) {
    String start = JsFunctionStartingScriptTest.startingScript();
    return start.replace("return message;", snippet(label) + after + "return message;");
  }

  /** The starting script with the snippet in place of its return (the snippet returns). */
  static String insteadOfReturn(String label) {
    return JsFunctionStartingScriptTest.startingScript().replace("return message;", snippet(label));
  }

  static NodeHarness start(String code, List<String> outputs, List<String> stores, Long contextBytes)
      throws Exception {
    var config =
        new java.util.LinkedHashMap<String, Object>(
            Map.of("code", code, "timeoutMillis", JsTestLimits.GENEROUS_MILLIS));
    if (outputs != null) config.put("outputNames", outputs);
    if (stores != null) config.put("stores", stores);
    var builder = NodeHarness.of(JsFunction.class).config(config);
    if (contextBytes != null) builder = builder.contextBytes(contextBytes);
    return builder.start();
  }

  static NodeHarness start(String code) throws Exception {
    return start(code, null, null, null);
  }

  static JsonNode once(NodeHarness h, String payload) {
    h.send(payload);
    return h.next("out", SOON).payload();
  }

  static JsonNode runHost(String code, JsFunctionTestHost host, String payload) throws Exception {
    return new JsFunction()
        .onMessage(TestMessage.of(payload), host.host(code))
        .emissions()
        .getFirst()
        .message()
        .payload();
  }

  /** A TestHost with a configured script, for snippets that need context, history or an error record. */
  static final class JsFunctionTestHost {
    TestHost<JsFunction.Config> last;

    TestHost<JsFunction.Config> host(String code) {
      last = new TestHost<>(new JsFunction.Config(code, null, null, JsTestLimits.GENEROUS_MILLIS));
      return last;
    }
  }

  // ------------------------------------------------------------------ the list itself

  @Test
  void theListIsAtMostTwentyAndEveryEntryIsComplete() {
    var items = ALL;
    assertThat(items).hasSizeLessThanOrEqualTo(20);
    assertThat(items.stream().map(Snippet::label).distinct().count())
        .as("labels are unique")
        .isEqualTo(items.size());
    for (var s : items) {
      assertThat(s.label()).isNotBlank();
      assertThat(s.code()).isNotBlank().endsWith("\n");
    }
    assertThat(items.stream().map(Snippet::group).distinct().toList())
        .containsExactly("Message", "Outputs", "Context", "History", "Log", "Stores", "Errors");
  }

  @Test
  void theCodeFieldCarriesTheReference() {
    assertThat(JsFunctionStartingScriptTest.codeField().reference())
        .isEqualTo(JsFunctionReference.TEXT)
        .isNotBlank();
  }

  @Test
  void theCodeHelpOfJsFunctionPassesTheSharedChecks() {
    CodeHelp.check(JsFunction.class);
  }

  /** Each label is read by a test below; this names them, so a new snippet cannot go unrun. */
  static final Set<String> COVERED =
      new HashSet<>(
          List.of(
              "Read a payload value, with a fallback",
              "Add a tag",
              "Send to one named output",
              "Send to several outputs",
              "Send a copy to every output",
              "Send nothing",
              "Get a node context value",
              "Set a node context value",
              "Get a flow context value",
              "Set a flow context value",
              "Count in node context",
              "Catch ContextFull",
              "Get the previous hop's payload",
              "Get the payload from a named node",
              "Log info with a value",
              "Get a record",
              "Put a record that is forgotten after 30 days",
              "Find records where a field has a value",
              "Throw to the error output with words",
              "Read the error on a message"));

  @Test
  void everySnippetHasATestAndEveryTestHasASnippet() {
    assertThat(ALL.stream().map(Snippet::label).toList())
        .containsExactlyInAnyOrderElementsOf(COVERED);
  }

  // ------------------------------------------------------------------ Message

  @Test
  void readThePayloadWithADefault() throws Exception {
    String code = inserted("Read a payload value, with a fallback", "message.payload = { name };\n");
    try (NodeHarness h = start(code)) {
      assertThat(once(h, "{\"name\":\"Ann\"}").get("name").asString()).isEqualTo("Ann");
      assertThat(once(h, "{}").get("name").asString()).isEqualTo("unknown");
      assertThat(once(h, "\"just text\"").get("name").asString()).isEqualTo("unknown");
    }
  }

  @Test
  void addATag() throws Exception {
    try (NodeHarness h = start(inserted("Add a tag", ""))) {
      h.send("{}");
      assertThat(h.next("out", SOON).tags()).contains("checked");
    }
  }

  // ------------------------------------------------------------------ Outputs

  static final List<String> TWO = List.of("out", "other");

  @Test
  void sendToOneOutput() throws Exception {
    try (NodeHarness h = start(insteadOfReturn("Send to one named output"), TWO, null, null)) {
      h.send("{\"n\":1}");
      assertThat(h.next("out", SOON).payload().get("n").asInt()).isEqualTo(1);
      assertThat(h.poll("other", QUIET)).isNull();
    }
  }

  @Test
  void sendToSeveralOutputs() throws Exception {
    try (NodeHarness h = start(insteadOfReturn("Send to several outputs"), TWO, null, null)) {
      h.send("{\"n\":2}");
      assertThat(h.next("out", SOON).payload().get("n").asInt()).isEqualTo(2);
      assertThat(h.next("other", SOON).payload().get("n").asInt()).isEqualTo(2);
    }
  }

  @Test
  void sendACopyToEveryOutput() throws Exception {
    try (NodeHarness h = start(insteadOfReturn("Send a copy to every output"), TWO, null, null)) {
      h.send("{\"n\":3}");
      assertThat(h.next("out", SOON).payload().get("n").asInt()).isEqualTo(3);
      assertThat(h.next("other", SOON).payload().get("n").asInt()).isEqualTo(3);
      assertThat(h.poll("out", QUIET)).as("one copy for each output").isNull();
    }
  }

  @Test
  void sendNothing() throws Exception {
    try (NodeHarness h = start(insteadOfReturn("Send nothing"))) {
      h.send("{}");
      h.expectNothing(QUIET);
    }
  }

  // ------------------------------------------------------------------ Context

  @Test
  void getANodeValue() throws Exception {
    String code = inserted("Get a node context value", "message.payload = { count };\n");
    var host = new JsFunctionTestHost();
    assertThat(runHost(code, host, "{}").get("count").asInt()).as("missing: 0").isEqualTo(0);
    host.last.contexts.computeIfAbsent(Context.Level.NODE, l -> new java.util.LinkedHashMap<>()).put(
        "count", TestMessage.JSON.readTree("5"));
    var again = new JsFunction().onMessage(TestMessage.of("{}"), host.last);
    assertThat(again.emissions().getFirst().message().payload().get("count").asInt()).isEqualTo(5);
  }

  @Test
  void setANodeValue() throws Exception {
    var host = new JsFunctionTestHost();
    runHost(inserted("Set a node context value", ""), host, "{\"a\":1}");
    assertThat(host.last.contexts.get(Context.Level.NODE).get("last").toString())
        .isEqualTo("{\"a\":1}");
    assertThat(host.last.contexts.get(Context.Level.FLOW)).isNull();
  }

  @Test
  void getAFlowValue() throws Exception {
    String code = inserted("Get a flow context value", "message.payload = { shared };\n");
    var host = new JsFunctionTestHost();
    assertThat(runHost(code, host, "{}").get("shared").isNull()).as("missing: null").isTrue();
    host.last.contexts.computeIfAbsent(Context.Level.FLOW, l -> new java.util.LinkedHashMap<>()).put(
        "shared", TestMessage.JSON.readTree("\"from the flow\""));
    var again = new JsFunction().onMessage(TestMessage.of("{}"), host.last);
    assertThat(again.emissions().getFirst().message().payload().get("shared").asString())
        .isEqualTo("from the flow");
  }

  @Test
  void setAFlowValue() throws Exception {
    var host = new JsFunctionTestHost();
    runHost(inserted("Set a flow context value", ""), host, "{\"a\":1}");
    assertThat(host.last.contexts.get(Context.Level.FLOW).get("shared").toString())
        .isEqualTo("{\"a\":1}");
    assertThat(host.last.contexts.get(Context.Level.NODE)).isNull();
    // and the next node of the flow reads it back with the Get a flow value snippet
    var reader = new JsFunctionTestHost();
    reader.host("x");
    String read = inserted("Get a flow context value", "message.payload = { shared };\n");
    var h2 = reader.host(read);
    h2.contexts.put(Context.Level.FLOW, host.last.contexts.get(Context.Level.FLOW));
    var out = new JsFunction().onMessage(TestMessage.of("{}"), h2);
    assertThat(out.emissions().getFirst().message().payload().get("shared").get("a").asInt())
        .isEqualTo(1);
  }

  @Test
  void countInTheNodeContext() throws Exception {
    String code = inserted("Count in node context", "message.payload = { count };\n");
    try (NodeHarness h = start(code)) {
      assertThat(once(h, "{}").get("count").asInt()).isEqualTo(1);
      assertThat(once(h, "{}").get("count").asInt()).isEqualTo(2);
      assertThat(once(h, "{}").get("count").asInt()).isEqualTo(3);
      assertThat(h.context(Context.Level.NODE).get("count").asInt()).isEqualTo(3);
    }
  }

  @Test
  void catchAFullContext() throws Exception {
    String code = inserted("Catch ContextFull", "message.tags.push('went-on');\n");
    // a node context too small for the value: the script catches ContextFull and goes on
    try (NodeHarness h = start(code, null, null, 200L)) {
      String big = "{\"text\":\"" + "x".repeat(2000) + "\"}";
      h.send(big);
      var out = h.next("out", SOON);
      assertThat(out.tags()).contains("went-on");
      assertThat(String.join("\n", h.log())).contains("The node context is full");
      assertThat(h.context(Context.Level.NODE).get("last")).as("the value was refused").isNull();
    }
    // with room, the same snippet stores the value and says nothing
    try (NodeHarness h = start(code)) {
      h.send("{\"text\":\"small\"}");
      assertThat(h.next("out", SOON).tags()).contains("went-on");
      assertThat(h.context(Context.Level.NODE).get("last").get("text").asString())
          .isEqualTo("small");
      assertThat(String.join("\n", h.log())).doesNotContain("context is full");
    }
  }

  @Test
  void withoutTheCatchAFullContextFailsTheMessage() throws Exception {
    // what the snippet is for: the same set, uncaught, leaves by the error output
    try (NodeHarness h =
        start("context.node.set('last', message.payload); return message;", null, null, 200L)) {
      h.send("{\"text\":\"" + "x".repeat(2000) + "\"}");
      assertThat(h.nextError().error().what()).contains("full");
    }
  }

  // ------------------------------------------------------------------ History

  static Hop hop(String name, String json) throws Exception {
    return new Hop(
        "n0", name, "http-request", "out", Instant.now(), TestMessage.JSON.readTree(json), Set.of(), 5, Map.of());
  }

  @Test
  void payloadOfThePreviousNode() throws Exception {
    String code = inserted("Get the previous hop's payload", "message.payload = { before };\n");
    var host = new JsFunctionTestHost();
    var withHop = TestMessage.of("{}").withHistory(List.of(hop("Fetch", "{\"x\":5}")));
    var kept = new JsFunction().onMessage(withHop, host.host(code)).emissions().getFirst().message();
    assertThat(kept.payload().get("before").get("x").asInt()).isEqualTo(5);

    assertThat(runHost(code, host, "{}").get("before").isNull()).as("no earlier node").isTrue();

    var lost = hop("Fetch", "{\"x\":5}").withoutPayload("too large", 9000);
    var notKept = TestMessage.of("{}").withHistory(List.of(lost));
    var out = new JsFunction().onMessage(notKept, host.host(code)).emissions().getFirst().message();
    assertThat(out.payload().get("before").isNull()).as("payloadNotKept is checked").isTrue();
  }

  @Test
  void payloadOfANamedNode() throws Exception {
    String code = inserted("Get the payload from a named node", "message.payload = { fetched };\n");
    var host = new JsFunctionTestHost();
    var history = List.of(hop("Fetch", "{\"x\":7}"), hop("Other", "{\"x\":8}"));
    var out =
        new JsFunction()
            .onMessage(TestMessage.of("{}").withHistory(history), host.host(code))
            .emissions()
            .getFirst()
            .message();
    assertThat(out.payload().get("fetched").get("x").asInt()).isEqualTo(7);
    assertThat(runHost(code, host, "{}").get("fetched").isNull()).as("no such node").isTrue();
    var lost = TestMessage.of("{}").withHistory(List.of(hop("Fetch", "{}").withoutPayload("too large", 9000)));
    var again = new JsFunction().onMessage(lost, host.host(code)).emissions().getFirst().message();
    assertThat(again.payload().get("fetched").isNull()).isTrue();
  }

  // ------------------------------------------------------------------ Log

  @Test
  void writeALogLineWithAValue() throws Exception {
    var host = new JsFunctionTestHost();
    runHost(inserted("Log info with a value", ""), host, "{\"a\":1}");
    assertThat(host.last.logLines).containsExactly("info: payload: {\"a\":1}");
  }

  // ------------------------------------------------------------------ Stores

  @Test
  void getARecord() throws Exception {
    String code = inserted("Get a record", "message.payload = { order };\n");
    try (NodeHarness h = start(code, null, List.of("orders"), null)) {
      assertThat(once(h, "{}").get("order").isNull()).as("missing: null").isTrue();
      h.store("orders").put("order-1", TestMessage.JSON.readTree("{\"total\":12}"));
      assertThat(once(h, "{}").get("order").get("total").asInt()).isEqualTo(12);
    }
  }

  @Test
  void putARecordThatExpires() throws Exception {
    try (NodeHarness h =
        start(inserted("Put a record that is forgotten after 30 days", ""), null, List.of("orders"), null)) {
      h.send("{\"total\":5}");
      h.next("out", SOON);
      var r = h.store("orders").record("order-1").orElseThrow();
      assertThat(r.value().get("total").asInt()).isEqualTo(5);
      assertThat(r.expiresAt()).isEqualTo(r.updatedAt().plus(Duration.ofDays(30)));
    }
  }

  @Test
  void findRecords() throws Exception {
    String code =
        inserted(
            "Find records where a field has a value",
            "message.payload = { ids: open.map((r) => r.key), cut: open.cut };\n");
    try (NodeHarness h = start(code, null, List.of("orders"), null)) {
      var store = h.store("orders");
      store.put("a", TestMessage.JSON.readTree("{\"status\":\"open\"}"));
      store.put("b", TestMessage.JSON.readTree("{\"status\":\"closed\"}"));
      store.put("c", TestMessage.JSON.readTree("{\"status\":\"open\"}"));
      var out = once(h, "{}");
      assertThat(out.get("ids").toString()).contains("\"a\"").contains("\"c\"").doesNotContain("\"b\"");
      assertThat(out.get("cut").asBoolean()).isFalse();
    }
  }

  @Test
  void aStoreNotInTheListIsRefusedInWords() throws Exception {
    // the snippets use the store "orders": it must be listed in the Stores field
    try (NodeHarness h = start(inserted("Get a record", ""), null, List.of(), null)) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("Stores list");
    }
  }

  // ------------------------------------------------------------------ Errors

  @Test
  void failWithAReason() throws Exception {
    try (NodeHarness h = start(insteadOfReturn("Throw to the error output with words"))) {
      h.send("{}");
      var error = h.nextError().error();
      assertThat(error.what()).contains("The payload has no name");
    }
    assertThatThrownBy(
            () ->
                new JsFunction()
                    .onMessage(
                        TestMessage.of("{}"),
                        new TestHost<>(
                            new JsFunction.Config(
                                insteadOfReturn("Throw to the error output with words"),
                                null,
                                null,
                                JsTestLimits.GENEROUS_MILLIS))))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("The payload has no name");
  }

  @Test
  void readTheErrorRecord() throws Exception {
    String code = inserted("Read the error on a message", "message.payload = { why };\n");
    var host = new JsFunctionTestHost();
    var record = new ErrorRecord("n7", "Fetch", "HTTP 503", false, Instant.parse("2025-01-01T10:15:30Z"));
    var out =
        new JsFunction()
            .onMessage(TestMessage.of("{}").withError(record), host.host(code))
            .emissions()
            .getFirst()
            .message();
    assertThat(out.payload().get("why").asString()).isEqualTo("HTTP 503");
    assertThat(runHost(code, host, "{}").get("why").isNull()).as("no error record: null").isTrue();
  }
}
