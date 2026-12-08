// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import org.junit.jupiter.api.Test;

/** Runs nodes through the real engine, so config binding and defaults are checked too. */
class InEngineTest {

  @Test
  void changeThroughTheEngine() {
    SimulationResult r =
        NodeTester.run(
            Change.class,
            "{\"set\":[{\"path\":\"payload.b\",\"value\":2}],\"addTags\":[\"t\"]}",
            "{\"a\":1}");
    assertThat(r.error()).isNull();
    assertThat(r.toString()).contains("\"b\"");
  }

  @Test
  void routerThroughTheEngineWithMissingFields() {
    SimulationResult r =
        NodeTester.run(
            Router.class,
            "{\"rules\":[{\"path\":\"payload.t\",\"operator\":\"equals\",\"value\":\"x\",\"output\":\"X\"}]}",
            "{\"t\":\"x\"}");
    assertThat(r.toString()).contains("X");
  }

  @Test
  void jsFunctionThroughTheEngine() {
    SimulationResult r =
        NodeTester.run(
            JsFunction.class,
            "{\"code\":\"message.payload.n += 1; return message;\",\"timeoutMillis\":"
                + JsTestLimits.GENEROUS_MILLIS
                + "}",
            "{\"n\":1}");
    assertThat(r.toString()).contains("2");
  }

  @Test
  void aSecretValueAScriptPrintsIsBlankedInTheNodeLog() {
    String value = "test-only-value-not-a-token-7f3a"; // not a real credential
    var secrets =
        new com.modcron.engine.spi.SecretResolver() {
          public String resolve(String namespaceId, String name) {
            return name.equals("api-key") ? value : null;
          }

          public java.util.Collection<String> knownValues() {
            return java.util.List.of(value);
          }
        };
    String code =
        "console.log('key', '" + value + "'); print('" + value + "');"
            + " console.error({k: '" + value + "'}); return message;";
    SimulationResult r =
        com.modcron.engine.NodeTester.of(JsFunction.class)
            .setUp(
                new com.modcron.engine.NodeTester.SetUp() {
                  public void configure(com.modcron.engine.EngineBuilder b) {
                    b.secrets(secrets);
                  }
                })
            .run(
                tools.jackson.databind.json.JsonMapper.builder()
                    .build()
                    .createObjectNode()
                    .put("code", code)
                    .put("timeoutMillis", JsTestLimits.GENEROUS_MILLIS)
                    .toString(),
                "{}");
    assertThat(r.error()).isNull();
    // what the script printed; a simulation may add lines of its own ("Simulated: would sleep ...")
    var printed = r.logLines().stream().filter(l -> !l.text().startsWith("Simulated: ")).toList();
    assertThat(printed).hasSize(3);
    assertThat(r.logLines()).allSatisfy(l -> assertThat(l.text()).doesNotContain(value));
    assertThat(printed.get(0).text()).isEqualTo("key *****");
    assertThat(printed.get(0).level()).isEqualTo(com.modcron.engine.LogLevel.INFO);
    assertThat(printed.get(2).text()).isEqualTo("{\"k\":\"*****\"}");
    assertThat(printed.get(2).level()).isEqualTo(com.modcron.engine.LogLevel.ERROR);
  }
}
