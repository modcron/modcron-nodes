// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.HttpRequest;
import com.modcron.node.NodeError;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * JSON from outside input nested deeper than 200 levels is refused; an HTTP answer that deep,
 * whose request was carried out, is kept as text on the error output.
 */
class JsonDepthTest {
  static String nested(int levels) {
    return "[".repeat(levels) + "]".repeat(levels);
  }

  @Test
  void httpInAnswers400ForABodyNestedTooDeep() {
    var host = new TestHost<>(new HttpIn.Config("/d", "POST", "accepted", null));
    new HttpIn().start(host);
    var ok = new TestHost.Reply();
    host.httpHandler.handle(request(nested(200)), ok);
    assertThat(ok.answer.status()).isEqualTo(202);
    assertThat(host.emitted).hasSize(1);

    var refused = new TestHost.Reply();
    host.httpHandler.handle(request(nested(201)), refused);
    assertThat(refused.answer.status()).isEqualTo(400);
    assertThat(new String(refused.answer.body(), StandardCharsets.UTF_8))
        .contains("nested deeper than 200 levels");
    assertThat(host.emitted).hasSize(1);
  }

  static HttpRequest request(String body) {
    return new HttpRequest(
        "POST",
        "/d",
        Map.of(),
        Map.of(),
        "application/json",
        body.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void webSocketInDropsAFrameNestedTooDeepAndLogsAWarning() {
    for (String as : new String[] {"auto", "json"}) {
      var h = new TestHost<>(WebSocketTest.listen(as, false, false));
      new WebSocketIn().start(h);
      var conn = TestHost.connection("c", "/chat");
      h.wsHandler.text(conn, nested(200));
      assertThat(h.emitted).as(as).hasSize(1);
      assertThat(h.emitted.getFirst()[1]).isNotNull();
      h.wsHandler.text(conn, nested(201));
      assertThat(h.emitted).as(as).hasSize(1);
      assertThat(h.logLines).anyMatch(l -> l.startsWith("warn:") && l.contains("200 levels"));
    }
  }

  @Test
  void mqttInRefusesABodyNestedTooDeepAsItDoesAnyUnreadableMessage() {
    for (String as : new String[] {"auto", "json"}) {
      var h = new TestHost<>(new MqttIn.Config(null, "t", 0, as, null));
      assertThat(MqttIn.build(h, incoming(nested(200)), as)).as(as).isNotNull();
      assertThatThrownBy(() -> MqttIn.build(h, incoming(nested(201)), as))
          .as(as)
          .isInstanceOf(Json.TooDeepException.class)
          .hasMessageContaining("nested deeper than 200 levels");
    }
  }

  static MqttShared.Incoming incoming(String body) {
    return new MqttShared.Incoming("t", body.getBytes(StandardCharsets.UTF_8), 0, false, false);
  }

  @Test
  void httpRequestSendsAnAnswerNestedTooDeepToTheErrorOutput() throws Exception {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        ex -> {
          int levels = Integer.parseInt(ex.getRequestURI().getQuery());
          byte[] b = nested(levels).getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.start();
    try {
      String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/?";
      var node = new HttpRequestNode();
      var okHost = new TestHost<>(config(base + 200));
      var out = node.onMessage(TestMessage.of("{}"), okHost);
      assertThat(out.emissions().getFirst().message().payload().get("body").isArray()).isTrue();
      // the request was carried out: the answer is kept as text, never dropped
      var bad = node.onMessage(TestMessage.of("{}"), new TestHost<>(config(base + 201)));
      assertThat(bad.isError()).isTrue();
      assertThat(bad.errorWhat())
          .contains("nested deeper than 200 levels")
          .contains("The GET request was carried out");
      assertThat(bad.errorMessage().payload().get("body").asString()).isEqualTo(nested(201));
    } finally {
      server.stop(0);
    }
  }

  static HttpRequestNode.Config config(String url) {
    return new HttpRequestNode.Config("GET", url, Map.of(), null, null, 5, null, null, null, null);
  }

  @Test
  void jsFunctionRefusesAReturnedValueNestedTooDeep() throws Exception {
    var node = new JsFunction();
    String ok = "var a = []; for (var i = 1; i < 199; i++) a = [a]; return {payload: a};";
    var okHost = new TestHost<>(new JsFunction.Config(ok, null, null, JsTestLimits.GENEROUS_MILLIS));
    assertThat(node.onMessage(TestMessage.of("{}"), okHost).emissions()).hasSize(1);
    String bad = "var a = []; for (var i = 1; i < 200; i++) a = [a]; return {payload: a};";
    var badHost = new TestHost<>(new JsFunction.Config(bad, null, null, JsTestLimits.GENEROUS_MILLIS));
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), badHost))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("nested deeper than 200 levels");
  }

  @Test
  void transformJsonParseRefusesTextNestedTooDeep() throws Exception {
    var node = new Transform();
    var host = new TestHost<>(new Transform.Config("json-parse", "payload.raw", null, null, null));
    var ok = node.onMessage(TestMessage.of("{\"raw\":\"" + nested(200) + "\"}"), host);
    assertThat(ok.emissions()).hasSize(1);
    assertThatThrownBy(
            () -> node.onMessage(TestMessage.of("{\"raw\":\"" + nested(201) + "\"}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("nesting depth");
  }

  @Test
  void theMapperIsTheOneSharedByTheNodes() {
    assertThat(Json.MAPPER.tokenStreamFactory().streamReadConstraints().getMaxNestingDepth())
        .isEqualTo(200);
    assertThat(List.of(Json.TOO_DEEP_TEXT)).containsExactly("nested deeper than 200 levels");
  }
}
