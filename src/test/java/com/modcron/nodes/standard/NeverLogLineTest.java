// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpRequest;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A message that can never fit this server is not "refused" and the flow is not "backed up": the
 * node log says so in its own line, with the engine's words, at every door that can get one. The
 * busy line is unchanged (see {@code HttpInRefusedEmitTest}).
 */
class NeverLogLineTest {

  /** What the engine says of an ask it can never give: carries the fragment standard reads. */
  private static final String ENGINE_NEVER =
      "The message asks for more than " + Refusal.EVER + ". Send a smaller one";

  private static final String ENGINE_BUSY = "the inbox of a node is full for now";

  /** Working memory that refuses every ask in the engine's words for a never. */
  private static final NodeMemory NEVER_MEMORY =
      new NodeMemory() {
        @Override
        public MemoryLease reserve(long bytes) {
          throw new Overloaded(ENGINE_NEVER);
        }

        @Override
        public MemoryLease reserve(long bytes, Duration wait) {
          throw new Overloaded(ENGINE_NEVER);
        }
      };

  /** About 100 KB: above what a door reads without asking for working memory. */
  private static final String JSON = TriggerJsonValueReserveTest.LONG_TEXT;

  private static HttpRequest post(String path, String body) {
    return new HttpRequest(
        "POST",
        path,
        Map.of(),
        Map.of("content-length", List.of(String.valueOf(body.length()))),
        "application/json",
        body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  /** One warn line, with the engine's fragment and with none of the busy line's words. */
  private static void assertOneNeverLine(List<String> lines) {
    assertThat(lines).singleElement().satisfies(NeverLogLineTest::assertNeverLine);
  }

  private static void assertNeverLine(String line) {
    assertThat(line)
        .startsWith("warn: ")
        .contains(Refusal.EVER)
        .doesNotContain("backed up", "was refused", "refused");
  }

  // HTTP In

  @Test
  void httpInEmitNeverLogsOneNeverLine() {
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    host.emitRefusal = new Overloaded(ENGINE_NEVER);
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(post("/r", "x"), reply);
    assertThat(reply.answer.status()).isEqualTo(413);
    assertOneNeverLine(host.logLines);
  }

  @Test
  void httpInBodyNeverLogsOneNeverLine() {
    var host =
        new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30)) {
          @Override
          public NodeMemory memory() {
            return NEVER_MEMORY;
          }
        };
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(post("/r", JSON), reply);
    assertThat(reply.answer.status()).isEqualTo(413);
    assertOneNeverLine(host.logLines);
  }

  @Test
  void httpInBusyStillLogsTheBusyLine() {
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    host.emitRefusal = new Overloaded(ENGINE_BUSY);
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(post("/r", "x"), reply);
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(host.logLines)
        .singleElement()
        .asString()
        .isEqualTo("warn: A message was refused, the flow is backed up: " + ENGINE_BUSY);
  }

  // HTTP Stream In

  @Test
  void httpStreamInEmitNeverLogsOneNeverLine() {
    var host =
        new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null));
    host.emitRefusal = new Overloaded(ENGINE_NEVER);
    var node = new HttpStreamIn();
    node.start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(post("/in", "x"), reply);
    node.stop(host);
    assertThat(reply.answer.status()).isEqualTo(413);
    assertOneNeverLine(host.logLines);
  }

  @Test
  void httpStreamInBodyNeverLogsOneNeverLine() {
    var host =
        new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null)) {
          @Override
          public NodeMemory memory() {
            return NEVER_MEMORY;
          }
        };
    var node = new HttpStreamIn();
    node.start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(post("/in", JSON), reply);
    node.stop(host);
    assertThat(reply.answer.status()).isEqualTo(413);
    assertOneNeverLine(host.logLines);
  }

  @Test
  void httpStreamInStreamedBodyNeverLogsOneNeverLine() {
    var host =
        new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, "stream", null));
    host.emitRefusal = new Overloaded(ENGINE_NEVER);
    var node = new HttpStreamIn();
    node.start(host);
    var reply = new TestHost.Reply();
    host.streamingHandler.handle(
        new HttpRequest("POST", "/in", Map.of(), Map.of(), "text/plain", new byte[0]),
        new java.io.ByteArrayInputStream("x".getBytes()),
        reply);
    node.stop(host);
    assertThat(reply.answer.status()).isEqualTo(413);
    assertOneNeverLine(host.logLines);
  }

  // WebSocket In

  @Test
  void webSocketInEmitNeverLogsOneNeverLine() {
    var h = WebSocketBusyTest.busyHost(WebSocketBusyTest.listen("reply"));
    h.emitRefusal = new Overloaded(ENGINE_NEVER);
    new WebSocketIn().start(h);
    var client = new WebSocketBusyTest.Client();
    h.wsHandler.text(client, "plain text");
    assertThat(client.closeReason).isEqualTo(Refusal.CLOSE_REASON);
    assertOneNeverLine(h.logLines);
  }

  @Test
  void webSocketInBodyNeverLogsOneNeverLine() {
    var h =
        new TestHost<>(TriggerJsonValueReserveTest.listen(null, null)) {
          @Override
          public NodeMemory memory() {
            return NEVER_MEMORY;
          }
        };
    var node = new WebSocketIn();
    node.start(h);
    var client = new WebSocketBusyTest.Client();
    h.wsHandler.text(client, JSON);
    node.stop(h);
    assertThat(client.closeReason).isEqualTo(Refusal.CLOSE_REASON);
    assertOneNeverLine(h.logLines);
  }

  // MQTT In

  @Test
  void mqttInQoS0NeverLogsOneNeverLine() {
    var h = MqttBusyTest.host();
    h.emitRefusal = new Overloaded(ENGINE_NEVER);
    new MqttIn().receive(h, null, MqttBusyTest.msg());
    assertOneNeverLine(h.logLines);
  }
}
