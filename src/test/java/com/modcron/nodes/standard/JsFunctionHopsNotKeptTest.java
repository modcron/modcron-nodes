// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.LogQuery;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeType;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.Triggerable;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * With core's modcron.message.history-payload-bytes set, an older hop keeps its line
 * but not its payload. A JS Function's previous(n), previousByType and previousByName used to give
 * the script null for the whole hop (the lookup swallowed every runtime error). Now the hop is
 * there without a payload, says payloadNotKept, and reading .payload throws an Error in core's
 * words; a hop that does not exist is still null; other failures reach the script. Real engine, a
 * 3-hop flow with large payloads.
 */
class JsFunctionHopsNotKeptTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Stands in for core's Manual trigger (that node type is not a dependency of this plugin). */
  @NodeType(id = "manual", name = "Manual", category = "triggers")
  public static class Manual implements TriggerNode<NoConfig>, Triggerable<NoConfig> {
    @Override
    public void start(TriggerHost<NoConfig> host) {}
  }

  private static Node js(String id, String code) {
    return new Node(
        id,
        null,
        id,
        "js-function",
        JSON.createObjectNode()
            .put("code", code)
            .put("timeoutMillis", JsTestLimits.GENEROUS_MILLIS),
        null,
        null);
  }

  /** What the last node reports about the hops before it, as JSON. */
  private static final String READER =
      """
      var r = {};
      var hop = message.previous(2);
      r.name = hop.nodeName;
      r.output = hop.output;
      r.hasAt = typeof hop.at === 'string';
      r.notKept = hop.payloadNotKept === undefined ? null : hop.payloadNotKept;
      r.keys = Object.keys(hop).sort();
      r.hasPayloadKey = 'payload' in hop;
      try { var x = hop.payload; r.read = 'no error'; }
      catch (e) { r.err = { isError: e instanceof Error, name: e.name, text: e.message }; }
      r.stringify = JSON.parse(JSON.stringify(hop)).payload === undefined;
      var byName = message.previousByName('a');
      r.byName = byName === null ? null : byName.nodeName;
      try { byName.payload; r.byNameRead = 'no error'; } catch (e) { r.byNameErr = e.name; }
      var byType = message.previousByType('js-function');
      r.byTypeName = byType === null ? null : byType.nodeName;
      var kept = message.previous(1);
      r.keptName = kept.nodeName;
      r.keptLength = kept.payload.b.length;
      r.keptNotKept = kept.payloadNotKept === undefined ? null : kept.payloadNotKept;
      r.out99 = message.previous(99);
      r.byNameNone = message.previousByName('nobody');
      r.byTypeNone = message.previousByType('no-such-type');
      try { message.valueAt('history[-2].payload.a'); r.pathRead = 'no error'; }
      catch (e) { r.pathErr = { name: e.name, text: e.message }; }
      r.pathKept = message.valueAt('history[-1].payload.b').length;
      r.pathLine = message.valueAt('history[-2].nodeName');
      r.pathMissing = message.valueAt('history[-99].payload');
      try { message.valueAt('nonsense('); r.badPath = 'no error'; }
      catch (e) { r.badPathErr = e.name; }
      try { message.previous('abc'); r.badN = 'no error'; } catch (e) { r.badNErr = e.name; }
      log.info('result ' + JSON.stringify(r));
      return message;
      """;

  /** Runs m -> a -> b -> c, each of a and b making a payload of about 20,000 characters. */
  private static JsonNode run(Long historyPayloadBytes) throws Exception {
    var builder =
        Engine.builder().classPathNodeTypes(false).nodeTypes(Manual.class, JsFunction.class);
    if (historyPayloadBytes != null) {
      builder.historyPayloadBytes(historyPayloadBytes);
    }
    Engine e = builder.build();
    e.start();
    try {
      List<Node> nodes =
          List.of(
              new Node("m", null, "m", "manual", JSON.readTree("{}"), null, null),
              js("a", "message.payload = {a: 'a'.repeat(20000)}; return message;"),
              js("b", "message.payload = {b: 'b'.repeat(20000)}; return message;"),
              js("c", READER));
      List<Connection> connections =
          List.of(
              new Connection("c1", new Connection.From("m", "out"), new Connection.To("a")),
              new Connection("c2", new Connection.From("a", "out"), new Connection.To("b")),
              new Connection("c3", new Connection.From("b", "out"), new Connection.To("c")));
      e.configure().putFlow(new Flow("f1", "default", "f1", "", nodes, connections, List.of()));
      e.configure().deploy("test");
      e.operate().trigger("test", "m", JSON.readTree("{\"n\":1}"), null, null);

      long end = System.currentTimeMillis() + 15_000;
      List<String> lines = List.of();
      while (System.currentTimeMillis() < end && lines.isEmpty()) {
        Thread.sleep(10);
        lines =
            e.operate().log(new LogQuery(null, null, null, "c", null, 1000, null)).stream()
                .map(l -> l.text())
                .filter(t -> t.startsWith("result "))
                .toList();
      }
      assertThat(lines).as("the script of the last node ran to its end").hasSize(1);
      return JSON.readTree(lines.getFirst().substring("result ".length()));
    } finally {
      e.shutdown(Duration.ZERO);
    }
  }

  @Test
  void anOlderHopWithoutItsPayloadIsStillThereAndReadingItsPayloadThrowsInCoresWords()
      throws Exception {
    JsonNode r = run(24L * 1024);

    // the line of the hop is there
    assertThat(r.path("name").asString()).isEqualTo("a");
    assertThat(r.path("output").asString()).isEqualTo("out");
    assertThat(r.path("hasAt").asBoolean()).isTrue();
    assertThat(r.path("byName").asString()).isEqualTo("a");
    assertThat(r.path("byTypeName").asString()).isEqualTo("b");
    assertThat(r.path("keys").toString())
        .isEqualTo(
            "[\"at\",\"nodeId\",\"nodeName\",\"nodeTypeId\",\"output\",\"payloadNotKept\","
                + "\"priority\",\"tags\"]");

    // it says so, and has no payload value
    assertThat(r.path("notKept").path("reason").asString()).isEqualTo("history-limit");
    assertThat(r.path("notKept").path("bytes").asLong()).isGreaterThan(20_000);
    assertThat(r.path("stringify").asBoolean()).as("JSON.stringify leaves no payload").isTrue();

    // reading it throws an Error, in core's words
    assertThat(r.path("read").isMissingNode()).as("reading .payload threw").isTrue();
    assertThat(r.path("err").path("isError").asBoolean()).isTrue();
    assertThat(r.path("err").path("name").asString()).isEqualTo("PayloadNotKept");
    assertThat(r.path("err").path("text").asString())
        .startsWith("The payload of the hop from 'a' (at ")
        .contains("is not kept")
        .contains("modcron.message.history-payload-bytes");
    assertThat(r.path("byNameRead").isMissingNode()).isTrue();
    assertThat(r.path("byNameErr").asString()).isEqualTo("PayloadNotKept");

    // valueAt into it: the same error; the line and the kept payload read as before
    assertThat(r.path("pathRead").isMissingNode()).as("valueAt into it threw").isTrue();
    assertThat(r.path("pathErr").path("name").asString()).isEqualTo("PayloadNotKept");
    assertThat(r.path("pathErr").path("text").asString())
        .contains("is not kept")
        .contains("history[-2].payload.a");
    assertThat(r.path("pathLine").asString()).isEqualTo("a");
    assertThat(r.path("pathKept").asInt()).isEqualTo(20_000);
  }

  @Test
  void aKeptHopGivesItsPayloadAsBeforeAndAMissingHopIsStillNull() throws Exception {
    JsonNode r = run(24L * 1024);

    assertThat(r.path("keptName").asString()).isEqualTo("b");
    assertThat(r.path("keptLength").asInt()).isEqualTo(20_000);
    assertThat(r.path("keptNotKept").isNull()).as("no payloadNotKept on a kept hop").isTrue();
    assertThat(r.path("out99").isNull()).isTrue();
    assertThat(r.path("byNameNone").isNull()).isTrue();
    assertThat(r.path("byTypeNone").isNull()).isTrue();
    assertThat(r.path("pathMissing").isNull()).isTrue();
  }

  @Test
  void otherFailuresReachTheScriptAsErrorsNotNull() throws Exception {
    JsonNode r = run(24L * 1024);

    assertThat(r.path("badPath").isMissingNode()).as("a path that is not valid threw").isTrue();
    assertThat(r.path("badPathErr").asString()).isEqualTo("Error");
    assertThat(r.path("badN").isMissingNode()).as("a hop count that is no number threw").isTrue();
    assertThat(r.path("badNErr").asString()).isEqualTo("Error");
  }

  @Test
  void withTheSettingOffNothingChanges() throws Exception {
    JsonNode r = run(null);
    // the same script in the same flow: reads of every payload work; no hop says payloadNotKept
    assertThat(r.path("read").asString()).isEqualTo("no error");
    assertThat(r.path("notKept").isNull()).isTrue();
    assertThat(r.path("hasPayloadKey").asBoolean()).isTrue();
    assertThat(r.path("keys").toString())
        .isEqualTo(
            "[\"at\",\"nodeId\",\"nodeName\",\"nodeTypeId\",\"output\",\"payload\","
                + "\"priority\",\"tags\"]");
    assertThat(r.path("name").asString()).isEqualTo("a");
    assertThat(r.path("keptLength").asInt()).isEqualTo(20_000);
    assertThat(r.path("keptNotKept").isNull()).isTrue();
    assertThat(r.path("byNameRead").asString()).isEqualTo("no error");
    assertThat(r.path("pathRead").asString()).isEqualTo("no error");
    assertThat(r.path("out99").isNull()).isTrue();
    assertThat(r.path("byNameNone").isNull()).isTrue();
    assertThat(r.path("pathMissing").isNull()).isTrue();
  }
}
