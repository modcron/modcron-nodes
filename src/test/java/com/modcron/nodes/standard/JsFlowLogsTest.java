// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.flowlog.FlowLogRefused.Reason;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tools.jackson.databind.JsonNode;

/**
 * A JS Function's logs through the real engine: {@code flowLog(name).write(entry)} reaches only the
 * logs the Logs field lists, the entry is written as the script gave it, and each refusal is an
 * ordinary Error the script can catch with the log's words; uncaught, the message goes to the
 * error output with those words.
 */
class JsFlowLogsTest {
  static final Duration SOON = Duration.ofSeconds(10);

  static NodeHarness start(String code, String... logs) throws Exception {
    return NodeHarness.of(JsFunction.class)
        .config(
            Map.of(
                "code", code, "flowLogs", List.of(logs), "timeoutMillis", JsTestLimits.GENEROUS_MILLIS))
        .start();
  }

  static String caught(String call) {
    return "try { " + call + "; return {payload: {threw: false}}; }"
        + " catch (e) { return {payload: {threw: true, isError: e instanceof Error, name: e.name,"
        + " message: e.message}}; }";
  }

  static JsonNode once(NodeHarness h, String payload) {
    h.send(payload);
    return h.next("out", SOON).payload();
  }

  // the README's flow

  @Test
  void aSignupFlowWritesOneEntryPerMessageAndPassesTheMessageOnUnchanged() throws Exception {
    String code =
        "flowLog('signups').write({ email: message.payload.email, plan: message.payload.plan });"
            + " return message;";
    try (NodeHarness h = start(code, "signups")) {
      JsonNode first = once(h, "{\"email\": \"ada@example.com\", \"plan\": \"pro\"}");
      once(h, "{\"email\": \"bo@example.com\", \"plan\": \"free\"}");
      assertThat(first.toString()).isEqualTo("{\"email\":\"ada@example.com\",\"plan\":\"pro\"}");
      List<NodeHarness.LogEntry> entries = h.flowLog("signups");
      assertThat(entries).hasSize(2);
      assertThat(entries.get(0).entry().toString())
          .isEqualTo("{\"email\":\"ada@example.com\",\"plan\":\"pro\"}");
      assertThat(entries.get(1).entry().path("email").asString()).isEqualTo("bo@example.com");
      assertThat(entries.get(1).number()).isEqualTo(entries.get(0).number() + 1);
      assertThat(entries.get(0).nodeId()).isNotBlank();
    }
  }

  @Test
  void aTextLogTakesTextAsItIsAndAnyOtherValueAsOneLineOfJson() throws Exception {
    String code =
        "const l = flowLog('notes'); l.write('Order ' + message.payload.id + ' received');"
            + " l.write([1, 'two']); l.write(3); return message;";
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .textFlowLog("notes")
            .config(
                Map.of(
                    "code", code, "flowLogs", List.of("notes"),
                    "timeoutMillis", JsTestLimits.GENEROUS_MILLIS))
            .start()) {
      once(h, "{\"id\": 1042}");
      List<NodeHarness.LogEntry> e = h.flowLog("notes");
      assertThat(e).allSatisfy(x -> assertThat(x.entry().isString()).isTrue());
      assertThat(e).extracting(x -> x.entry().asString())
          .containsExactly("Order 1042 received", "[1,\"two\"]", "3");
    }
  }

  @Test
  void writeReturnsNothingAndTheLogKeepsItsNameOnTheObject() throws Exception {
    String code =
        "const l = flowLog('signups'); message.payload = { back: l.write({a: 1}) === undefined,"
            + " name: l.name, frozen: Object.isFrozen(l) }; return message;";
    try (NodeHarness h = start(code, "signups")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("back").asBoolean()).isTrue();
      assertThat(r.path("name").asString()).isEqualTo("signups");
      assertThat(r.path("frozen").asBoolean()).isTrue();
    }
  }

  // refusals

  @Test
  void aLogNotInTheLogsListThrowsFlowLogUnavailableNamingTheList() throws Exception {
    try (NodeHarness h = start(caught("flowLog('audit')"), "signups")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("isError").asBoolean()).isTrue();
      assertThat(r.path("name").asString()).isEqualTo("FlowLogUnavailable");
      assertThat(r.path("message").asString())
          .isEqualTo("Add log 'audit' to this node's Logs list (it is not in it).");
      assertThat(h.flowLog("signups")).isEmpty();
    }
    try (NodeHarness h = start("flowLog('audit').write({}); return message;")) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .contains("FlowLogUnavailable")
          .contains("Add log 'audit' to this node's Logs list (it is not in it).");
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Reason.class,
      names = {"NOT_WRITTEN", "ENTRY_REFUSED", "UNAVAILABLE"})
  void eachRefusalIsAnErrorTheScriptCatchesAndNothingIsWritten(Reason reason) throws Exception {
    try (NodeHarness h = start(caught("flowLog('signups').write({a: 1})"), "signups")) {
      h.refuseFlowLog("signups", reason);
      JsonNode r = once(h, "{}");
      assertThat(r.path("threw").asBoolean()).isTrue();
      assertThat(r.path("isError").asBoolean()).isTrue();
      assertThat(r.path("name").asString()).isEqualTo(ScriptFlowLogs.errorName(reason));
      assertThat(r.path("message").asString()).isNotBlank();
      assertThat(h.flowLog("signups")).isEmpty();
      h.stopRefusingFlowLog("signups");
      assertThat(once(h, "{}").path("threw").asBoolean()).isFalse();
      assertThat(h.flowLog("signups")).hasSize(1);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Reason.class,
      names = {"NOT_WRITTEN", "ENTRY_REFUSED", "UNAVAILABLE"})
  void aRefusalTheScriptDoesNotCatchSendsTheMessageToTheErrorOutputInTheLogsWords(Reason reason)
      throws Exception {
    try (NodeHarness h = start("flowLog('signups').write({a: 1}); return message;", "signups")) {
      h.refuseFlowLog("signups", reason);
      h.send("{\"n\": 1}");
      var failed = h.nextError();
      assertThat(failed.error().what()).contains(ScriptFlowLogs.errorName(reason));
      assertThat(failed.payload().path("n").asInt()).isEqualTo(1);
      assertThat(h.flowLog("signups")).isEmpty();
      h.stopRefusingFlowLog("signups");
      assertThat(once(h, "{\"n\": 2}").path("n").asInt()).as("the next message goes on").isEqualTo(2);
    }
  }

  @Test
  void anErrorNameForEveryReason() {
    assertThat(ScriptFlowLogs.errorName(Reason.NOT_WRITTEN)).isEqualTo("FlowLogNotWritten");
    assertThat(ScriptFlowLogs.errorName(Reason.ENTRY_REFUSED)).isEqualTo("EntryRefused");
    assertThat(ScriptFlowLogs.errorName(Reason.UNAVAILABLE)).isEqualTo("FlowLogUnavailable");
    assertThat(ScriptFlowLogs.errorName(Reason.NOT_NAMED)).isEqualTo("FlowLogUnavailable");
  }

  @Test
  void aTextToAJsonLogIsEntryRefusedByTheLog() throws Exception {
    try (NodeHarness h = start(caught("flowLog('signups').write('just text')"), "signups")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("EntryRefused");
      assertThat(h.flowLog("signups")).isEmpty();
    }
  }

  @Test
  void anEntryFarOverTheLimitIsEntryRefusedBeforeItIsReadAndNothingIsWritten() throws Exception {
    String call =
        "flowLog('signups').write({ big: 'x'.repeat(" + (ScriptFlowLogs.MAX_GIVEN_CHARS + 1) + ") })";
    try (NodeHarness h = start(caught(call), "signups")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("EntryRefused");
      assertThat(r.path("message").asString())
          .startsWith(
              "Write a part of the message instead: the entry was not written to log 'signups'; it is ")
          .endsWith(" KB, and an entry is at most 256 KB.");
      assertThat(h.flowLog("signups")).isEmpty();
    }
  }

  @Test
  void theSizeInTheWordsIsInBytesOfUtf8AsTheLogCountsThem() throws Exception {
    for (String t : List.of("", "plain", "caf\u00e9", "\u20ac uro", "smile \ud83d\ude00")) {
      assertThat(ScriptFlowLogs.utf8Bytes(t))
          .as(t)
          .isEqualTo(t.getBytes(java.nio.charset.StandardCharsets.UTF_8).length);
    }
    // each euro sign is three bytes: the figure is the bytes, not the characters
    int chars = ScriptFlowLogs.MAX_GIVEN_CHARS + 1;
    String call = "flowLog('signups').write({ big: '\u20ac'.repeat(" + chars + ") })";
    try (NodeHarness h = start(caught(call), "signups")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("EntryRefused");
      long bytes = 3L * chars + "[{\"big\":\"\"}]".length();
      assertThat(r.path("message").asString())
          .contains("; it is " + Sizes.count((bytes + Sizes.KIB - 1) / Sizes.KIB) + " KB,");
    }
  }

    @Test
  void anEntryJustOverTheLogsLimitIsRefusedByTheLog() throws Exception {
    String call =
        "flowLog('signups').write({ big: 'x'.repeat(" + (ScriptFlowLogs.MAX_ENTRY_BYTES + 1) + ") })";
    try (NodeHarness h = start(caught(call), "signups")) {
      assertThat(once(h, "{}").path("name").asString()).isEqualTo("EntryRefused");
      assertThat(h.flowLog("signups")).isEmpty();
    }
  }

  @Test
  void wrongEntriesAreTypeErrorsInWordsAndNothingIsWritten() throws Exception {
    try (NodeHarness h = start(caught("flowLog('signups').write()"), "signups")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("TypeError");
      assertThat(r.path("message").asString())
          .isEqualTo("write needs an entry, such as an object or a text");
    }
    for (String[] c :
        new String[][] {
          {"function(){}", "function"}, {"Symbol('s')", "symbol"}, {"10n", "bigint"}
        }) {
      try (NodeHarness h = start(caught("flowLog('signups').write(" + c[0] + ")"), "signups")) {
        JsonNode r = once(h, "{}");
        assertThat(r.path("name").asString()).as(c[0]).isEqualTo("TypeError");
        assertThat(r.path("message").asString())
            .as(c[0])
            .isEqualTo("write takes a JSON value, not a " + c[1]);
        assertThat(h.flowLog("signups")).isEmpty();
      }
    }
  }

  @Test
  void numbersBooleansAndListsReachTheLogWhichJudgesThemByItsType() throws Exception {
    // a JSON log takes only objects: EntryRefused, not a TypeError
    for (String v : List.of("3", "true", "[1, 2]")) {
      try (NodeHarness h = start(caught("flowLog('signups').write(" + v + ")"), "signups")) {
        assertThat(once(h, "{}").path("name").asString()).as(v).isEqualTo("EntryRefused");
        assertThat(h.flowLog("signups")).isEmpty();
      }
    }
  }

  @Test
  void nullIsAnEntryEveryLogRefuses() throws Exception {
    try (NodeHarness h = start(caught("flowLog('signups').write(null)"), "signups")) {
      assertThat(once(h, "{}").path("name").asString()).isEqualTo("EntryRefused");
      assertThat(h.flowLog("signups")).isEmpty();
    }
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .textFlowLog("notes")
            .config(
                Map.of(
                    "code", caught("flowLog('notes').write(null)"), "flowLogs", List.of("notes"),
                    "timeoutMillis", JsTestLimits.GENEROUS_MILLIS))
            .start()) {
      assertThat(once(h, "{}").path("name").asString()).isEqualTo("EntryRefused");
      assertThat(h.flowLog("notes")).isEmpty();
    }
  }

  // simulate

  @Test
  void aSimulatedRunWritesNoEntry() {
    SimulationResult r =
        NodeTester.run(
            JsFunction.class,
            "{\"code\": \"flowLog('signups').write({a: 1}); return message;\","
                + " \"flowLogs\": [\"signups\"], \"timeoutMillis\": "
                + JsTestLimits.GENEROUS_MILLIS
                + "}",
            "{\"a\": 1}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs().getFirst().message().payload().path("a").asInt()).isEqualTo(1);
  }

  @Test
  void aSimulatedRunRefusesWhatARealWriteWould() {
    SimulationResult r =
        NodeTester.run(
            JsFunction.class,
            "{\"code\": \"flowLog('audit').write({a: 1}); return message;\","
                + " \"flowLogs\": [\"signups\"], \"timeoutMillis\": "
                + JsTestLimits.GENEROUS_MILLIS
                + "}",
            "{}");
    assertThat(r.error()).isNotNull();
    assertThat(r.error()).contains("FlowLogUnavailable").contains("Logs list");
  }
}
