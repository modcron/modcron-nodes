// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Saved flows meet {@code flowLog} as a new built-in name: a script that has a {@code flowLog} of
 * its own (a function, a variable, a parameter) keeps using its own, at run time and in the draft
 * check, and a JS Function saved without a Logs field reads and runs as before.
 */
class JsFlowLogUpgradeTest {
  static final Duration SOON = Duration.ofSeconds(10);

  static NodeHarness start(String code) throws Exception {
    return NodeHarness.of(JsFunction.class)
        .config(Map.of("code", code, "timeoutMillis", JsTestLimits.GENEROUS_MILLIS))
        .start();
  }

  static JsonNode once(String code) throws Exception {
    try (NodeHarness h = start(code)) {
      h.send("{\"email\": \"ada@example.com\"}");
      return h.next("out", SOON).payload();
    }
  }

  static List<Problem> check(String code) {
    return new JsFunction().validate(new JsFunction.Config(code, null, null, 1000), null);
  }

  @Test
  void aScriptsOwnFlowLogFunctionWinsOverTheBuiltIn() throws Exception {
    String code =
        "function flowLog(name) { return { write: function(e){ return name + ':' + e; } }; }"
            + " message.payload = flowLog('mine').write(message.payload.email); return message;";
    assertThat(once(code).asString()).isEqualTo("mine:ada@example.com");
  }

  @ParameterizedTest
  @ValueSource(strings = {"var", "let", "const"})
  void aScriptsOwnFlowLogVariableWinsOverTheBuiltIn(String declaration) throws Exception {
    String code =
        declaration
            + " flowLog = [];"
            + " flowLog.push(message.payload.email);"
            + " message.payload = { kept: flowLog }; return message;";
    assertThat(once(code).path("kept").toString()).isEqualTo("[\"ada@example.com\"]");
  }

  @Test
  void aParameterNamedFlowLogIsTheCallersValue() throws Exception {
    String code =
        "var count = function(flowLog) { return flowLog.length; };"
            + " message.payload = count([1, 2, 3]); return message;";
    assertThat(once(code).asInt()).isEqualTo(3);
  }

  @Test
  void aPropertyNamedFlowLogIsAnOrdinaryProperty() throws Exception {
    String code =
        "var o = { flowLog: 'x' }; o.flowLog = 'y';"
            + " message.payload = o.flowLog; return message;";
    assertThat(once(code).asString()).isEqualTo("y");
  }

  @Test
  void theDraftCheckSaysNothingAboutAScriptsOwnFlowLog() {
    assertThat(
            check(
                "function flowLog(n) { return n; } flowLog('signups'); var x = flowLog('x');"
                    + " return message;"))
        .isEmpty();
    assertThat(check("let flowLog = 1; flowLog = 2; return message;")).isEmpty();
  }

  // saved before the Logs field

  static JsFunction.Config read(String json) {
    return Configs.fromJson(JsFunction.Config.class, JsonMapper.builder().build().readTree(json));
  }

  @Test
  void aConfigSavedWithoutTheLogsFieldReadsWithNoLogsAndEverythingElseAsSaved() {
    JsFunction.Config c =
        read(
            "{\"code\":\"return message;\",\"stores\":[\"orders\"],\"outputNames\":[\"a\",\"b\"],"
                + "\"timeoutMillis\":250,\"bigArraysMb\":16}");
    assertThat(c.flowLogs() == null || c.flowLogs().isEmpty()).isTrue();
    assertThat(c.code()).isEqualTo("return message;");
    assertThat(c.stores()).containsExactly("orders");
    assertThat(c.outputNames()).containsExactly("a", "b");
    assertThat(c.timeoutMillis()).isEqualTo(250);
    assertThat(c.bigArraysMb()).isEqualTo(16);
  }

  @Test
  void aScriptSavedWithoutTheLogsFieldRunsAsBefore() throws Exception {
    String code = "message.payload = { seen: message.payload.email }; return message;";
    assertThat(once(code).path("seen").asString()).isEqualTo("ada@example.com");
    assertThat(check(code)).isEmpty();
  }
}
