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
import tools.jackson.databind.json.JsonMapper;

/**
 * Guards that history entries never leak a change from one hop into another (entries
 * will share the payload parts a hop did not change). A JS Function changes the payload in place
 * and only its own entry shows it; the entries before it, and the trigger's, stay as they were.
 * Runs a real flow through the real engine.
 */
class JsFunctionHistoryTest {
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

  @Test
  void aHopsChangeShowsInItsOwnHistoryEntryOnly() throws Exception {
    Engine e =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Manual.class, JsFunction.class)
            .build();
    e.start();
    try {
      List<Node> nodes =
          List.of(
              new Node("m", null, "m", "manual", JSON.readTree("{}"), null, null),
              js("a", "return message;"),
              js(
                  "b",
                  "message.payload.order.lines.push(99); message.payload.order.status = 'set';"
                      + " return message;"),
              js(
                  "c",
                  "log.info('result ' + message.previous(1).payload.order.lines.length + ' '"
                      + " + message.previous(2).payload.order.lines.length + ' '"
                      + " + message.previous(3).payload.order.lines.length + ' '"
                      + " + ('status' in message.previous(2).payload.order)); return message;"));
      List<Connection> connections =
          List.of(
              new Connection("c1", new Connection.From("m", "out"), new Connection.To("a")),
              new Connection("c2", new Connection.From("a", "out"), new Connection.To("b")),
              new Connection("c3", new Connection.From("b", "out"), new Connection.To("c")));
      e.configure().putFlow(new Flow("f1", "default", "f1", "", nodes, connections, List.of()));
      e.configure().deploy("test");
      e.operate().trigger("test", "m", JSON.readTree("{\"order\":{\"lines\":[1,2,3]}}"), null, null);

      long end = System.currentTimeMillis() + 15_000;
      List<String> results = List.of();
      while (System.currentTimeMillis() < end && results.isEmpty()) {
        Thread.sleep(10);
        results =
            e.operate().log(new LogQuery(null, null, null, "c", null, 1000, null)).stream()
                .map(l -> l.text())
                .filter(t -> t.startsWith("result "))
                .toList();
      }
      // previous(1) is B's entry (4 lines), previous(2) is A's (3, no status), previous(3) the trigger's (3)
      assertThat(results).containsExactly("result 4 3 3 false");
    } finally {
      e.shutdown(Duration.ZERO);
    }
  }
}
