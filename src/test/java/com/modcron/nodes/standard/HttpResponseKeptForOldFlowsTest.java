// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.HttpReply;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP Response is kept for old flows: it is not offered for new nodes, a node of it has a quiet
 * hint that says what answers now, and a saved flow with it still deploys and answers callers.
 */
class HttpResponseKeptForOldFlowsTest {
  final HttpInReplyConnectorFlowTest.Listener listener = new HttpInReplyConnectorFlowTest.Listener();
  Engine engine;

  @AfterEach
  void stop() {
    if (engine != null) engine.close();
    FilePagesFlowTest.Sink.GOT.clear();
  }

  Engine engine() {
    if (engine == null) {
      engine =
          Engine.builder()
              .classPathNodeTypes(false)
              .nodeTypes(HttpIn.class, HttpResponse.class, FilePagesFlowTest.Sink.class)
              .httpListener(listener)
              .build();
      engine.start();
    }
    return engine;
  }

  @Test
  void theTypeIsNotOfferedForNewNodesAndSaysWhatReplacesIt() {
    var info =
        engine().monitor().nodeTypes().stream()
            .filter(t -> t.id().equals("http-response"))
            .findFirst()
            .orElseThrow();
    assertThat(info.palette()).isFalse();
    assertThat(info.replacedBy()).isEqualTo("http-in");
    assertThat(info.description())
        .startsWith("Kept for old flows: answer through the reply connector of HTTP In instead.");
    var in = engine().monitor().nodeTypes().stream().filter(t -> t.id().equals("http-in")).findFirst().orElseThrow();
    assertThat(in.palette()).isTrue();
  }

  /** The flow of an old install: HTTP In waits for the HTTP Response that answers. */
  private void deployOldFlow() {
    var nodes =
        List.of(
            HttpInReplyConnectorFlowTest.node(
                "h", "http-in", Map.of("path", "/old", "reply", "wait", "waitSeconds", 30)),
            HttpInReplyConnectorFlowTest.node(
                "r", "http-response", Map.of("status", 201, "body", "made {{payload.body.k}}")),
            HttpInReplyConnectorFlowTest.sink("error"));
    List<Connection> wires =
        List.of(
            HttpInReplyConnectorFlowTest.wire("h", "out", "r"),
            HttpInReplyConnectorFlowTest.wire("r", "error", "error"));
    engine().configure().putFlow(new Flow("f", "default", "f", "", nodes, wires, List.of()));
  }

  @Test
  void aNodeOfItHasAQuietHintAndNoErrorAndTheFlowDeploys() {
    deployOldFlow();
    var check = engine().configure().check();
    assertThat(check.problems().stream().filter(p -> p.severity().name().equals("ERROR")).toList()).isEmpty();
    assertThat(check.hints().stream().filter(h -> h.rule().equals("replaced-type")).toList())
        .singleElement()
        .satisfies(
            h -> {
              assertThat(h.nodeId()).isEqualTo("r");
              assertThat(h.might()).isFalse();
              assertThat(h.message())
                  .contains("'HTTP Response', kept for old flows and replaced by 'HTTP In'");
            });
    engine().configure().deploy("test");
  }

  @Test
  void aSavedFlowWithItStillAnswersItsCallers() throws Exception {
    deployOldFlow();
    engine().configure().deploy("test");
    HttpReply r = listener.request("/old", "{\"k\":7}").get(10, TimeUnit.SECONDS);
    assertThat(r.status()).isEqualTo(201);
    assertThat(new String(r.body(), StandardCharsets.UTF_8)).isEqualTo("made 7");
  }
}
