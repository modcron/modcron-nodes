// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.NodeTester;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class WebSocketTest {
  static WebSocketIn.Config listen(String as, boolean connect, boolean disconnect) {
    return new WebSocketIn.Config("listen", "chat", null, null, null, as, connect, disconnect);
  }

  static Message emitted(TestHost<?> h, int i) {
    return (Message) h.emitted.get(i)[1];
  }

  @Test
  void framesRefusedBecauseTheFlowIsBackedUpAreDroppedWithOneLogLine() {
    var h = new TestHost<>(listen(null, false, false));
    new WebSocketIn().start(h);
    h.emitRefusal =
        new com.modcron.node.Overloaded(
            "WebSocket In: the inbox of gate is closed for want of memory; try again later");
    var conn = TestHost.connection("c1", "/chat");
    for (int i = 0; i < 50; i++) {
      h.wsHandler.text(conn, "{\"n\":" + i + "}");
    }
    assertThat(h.emitted).isEmpty();
    // Said once (not 50 times, not never), with the reason naming the node
    assertThat(h.logLines.stream().filter(l -> l.startsWith("warn: ")))
        .singleElement()
        .asString()
        .contains("inbox of gate");
  }

  @Test
  void listensOnAPathAndTurnsFramesIntoMessages() throws Exception {
    var h = new TestHost<>(listen(null, false, false));
    h.recordFailures = true;
    new WebSocketIn().start(h);
    assertThat(h.wsListenPath).isEqualTo("/chat");
    var conn = TestHost.connection("c1", "/chat");
    h.wsHandler.opened(conn);
    h.wsHandler.text(conn, "{\"a\":[1,2]}");
    h.wsHandler.text(conn, "hello");
    h.wsHandler.text(conn, "{not json");
    h.wsHandler.binary(conn, new byte[] {1, 2, 3});

    assertThat(h.emitted).hasSize(4);
    assertThat(h.emitted.get(0)[0]).isEqualTo("out");
    var json = emitted(h, 0).payload();
    assertThat(json.get("connectionId").asString()).isEqualTo("c1");
    assertThat(json.get("path").asString()).isEqualTo("/chat");
    assertThat(json.get("payload").get("a").get(1).asInt()).isEqualTo(2);
    assertThat(emitted(h, 1).payload().get("payload").asString()).isEqualTo("hello");
    assertThat(emitted(h, 2).payload().get("payload").asString()).isEqualTo("{not json");
    var bin = emitted(h, 3);
    assertThat(bin.payload().has("payload")).isFalse();
    assertThat(bin.payload().get("size").asInt()).isEqualTo(3);
    assertThat(bin.attachments().get("payload").copyBytes()).containsExactly(1, 2, 3);
  }

  @Test
  void textModes() {
    var text = new TestHost<>(listen("text", false, false));
    new WebSocketIn().start(text);
    text.wsHandler.text(TestHost.connection("c", "/chat"), "{\"a\":1}");
    assertThat(emitted(text, 0).payload().get("payload").asString()).isEqualTo("{\"a\":1}");
    var json = new TestHost<>(listen("json", false, false));
    new WebSocketIn().start(json);
    json.wsHandler.text(TestHost.connection("c", "/chat"), "42");
    json.wsHandler.text(TestHost.connection("c", "/chat"), "nope");
    assertThat(emitted(json, 0).payload().get("payload").asInt()).isEqualTo(42);
    assertThat(emitted(json, 1).payload().get("payload").asString()).isEqualTo("nope");
    assertThat(json.logLines).anyMatch(l -> l.contains("not JSON"));
    var auto = new TestHost<>(listen("auto", false, false));
    new WebSocketIn().start(auto);
    auto.wsHandler.text(TestHost.connection("c", "/chat"), "42");
    assertThat(emitted(auto, 0).payload().get("payload").asString()).isEqualTo("42");
  }

  @Test
  void connectAndDisconnectEventsAreOptionalOutputs() {
    var node = new WebSocketIn();
    assertThat(node.outputs(listen(null, false, false))).containsExactly("out");
    assertThat(node.outputs(listen(null, true, true)))
        .containsExactly("out", "connected", "disconnected");
    var h = new TestHost<>(listen(null, true, true));
    node.start(h);
    var conn = TestHost.connection("c9", "/chat");
    h.wsHandler.opened(conn);
    h.wsHandler.closed(conn, 1001, "going away");
    assertThat(h.emitted.get(0)[0]).isEqualTo("connected");
    var up = emitted(h, 0).payload();
    assertThat(up.get("event").asString()).isEqualTo("connected");
    assertThat(up.get("query").get("token").asString()).isEqualTo("t1");
    assertThat(up.get("headers").get("origin").asString()).isEqualTo("http://x");
    assertThat(h.emitted.get(1)[0]).isEqualTo("disconnected");
    assertThat(emitted(h, 1).payload().get("code").asInt()).isEqualTo(1001);
    assertThat(emitted(h, 1).payload().get("reason").asString()).isEqualTo("going away");

    var quiet = new TestHost<>(listen(null, false, false));
    new WebSocketIn().start(quiet);
    quiet.wsHandler.opened(conn);
    quiet.wsHandler.closed(conn, 1000, "");
    assertThat(quiet.emitted).isEmpty();
  }

  @Test
  void aDisabledTriggerDropsFramesAndStopClosesTheRegistration() {
    var node = new WebSocketIn();
    var h = new TestHost<>(listen(null, false, false));
    node.start(h);
    h.disabled = true;
    h.wsHandler.text(TestHost.connection("c", "/chat"), "x");
    assertThat(h.emitted).isEmpty();
    node.stop(h);
    assertThat(h.wsRegistrationClosed).isTrue();
  }

  @Test
  void connectModeReconnectsWithBackOffOrFailsTheTrigger() throws Exception {
    var c =
        new WebSocketIn.Config(
            "connect",
            null,
            "wss://example.test/feed",
            Map.of("Authorization", "Bearer x"),
            true,
            null,
            null,
            null);
    var h = new TestHost<>(c);
    h.recordFailures = true;
    var node = new WebSocketIn();
    node.start(h);
    assertThat(h.wsConnectUrl.toString()).isEqualTo("wss://example.test/feed");
    assertThat(h.wsConnectHeaders).containsEntry("Authorization", "Bearer x");
    assertThat(h.wsConnectTrust).isEqualTo(com.modcron.node.TlsTrust.VERIFIED);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    h.wsHandler.opened(conn);
    h.wsHandler.closed(conn, 1006, "gone");
    assertThat(h.failures).isEmpty();
    assertThat(h.logLines).anyMatch(l -> l.contains("connecting again in 1 s"));
    long end = System.currentTimeMillis() + 5000;
    while (h.wsConnects < 2 && System.currentTimeMillis() < end) {
      Thread.sleep(20);
    }
    assertThat(h.wsConnects).isEqualTo(2);
    node.stop(h);
    h.wsHandler.closed(conn, 1006, "after stop");
    assertThat(h.failures).isEmpty();

    var noRetry =
        new TestHost<>(
            new WebSocketIn.Config(
                "connect", null, "ws://x.test/f", null, false, null, null, null));
    noRetry.recordFailures = true;
    new WebSocketIn().start(noRetry);
    noRetry.wsHandler.closed(TestHost.connection("c", "ws://x.test/f"), 1006, "refused");
    assertThat(noRetry.failures).hasSize(1);
    // a 1006 before it opened is the engine's connect failing: its words are said as they are
    assertThat(noRetry.failures.getFirst().getMessage())
        .isEqualTo("The WebSocket connection is down: refused");
    var dropped =
        new TestHost<>(
            new WebSocketIn.Config(
                "connect", null, "ws://x.test/f", null, false, null, null, null));
    dropped.recordFailures = true;
    new WebSocketIn().start(dropped);
    var open = TestHost.connection("d", "ws://x.test/f");
    dropped.wsHandler.opened(open);
    dropped.wsHandler.closed(open, 1006, "gone");
    assertThat(dropped.failures.getFirst().getMessage()).contains("closed with 1006 gone");
  }

  @Test
  void inValidates() {
    var draft = TestHost.draft(false, false, Set.of());
    var node = new WebSocketIn();
    assertThat(node.validate(listen(null, false, false), draft)).isEmpty();
    assertThat(
            node.validate(
                new WebSocketIn.Config("listen", " ", null, null, null, "x", null, null), draft))
        .hasSize(2);
    assertThat(
            node.validate(
                new WebSocketIn.Config("connect", null, "http://x", null, null, null, null, null),
                draft))
        .hasSize(1);
    assertThat(
            node.validate(
                new WebSocketIn.Config("both", null, null, null, null, null, null, null), draft))
        .hasSize(1);
  }

  // ---- Out

  static WebSocketOut.Config out(String target, String path, String attachment) {
    return new WebSocketOut.Config(target, null, path, null, attachment);
  }

  @Test
  void outAnswersTheConnectionTheMessageCameFrom() throws Exception {
    var h = new TestHost<>(out("connection", null, null));
    h.wsOpen.add("c1");
    var m = TestMessage.of("{\"connectionId\":\"c1\",\"payload\":{\"reply\":true}}");
    var result = new WebSocketOut().onMessage(m, h);
    assertThat(result.emissions().getFirst().message()).isSameAs(m);
    assertThat(h.wsSent).hasSize(1);
    assertThat(h.wsSent.getFirst()[0]).isEqualTo("c1");
    assertThat(h.wsSent.getFirst()[1]).isEqualTo("{\"reply\":true}");
    new WebSocketOut()
        .onMessage(TestMessage.of("{\"connectionId\":\"c1\",\"payload\":\"plain\"}"), h);
    assertThat(h.wsSent.get(1)[1]).isEqualTo("plain");
  }

  @Test
  void outBroadcastsToAPathAndSendsAttachmentsAsBinary() throws Exception {
    var h =
        new TestHost<>(
            new WebSocketOut.Config("path", null, "{{payload.room}}", "payload.text", null));
    h.wsOpen.addAll(List.of("a", "b"));
    new WebSocketOut().onMessage(TestMessage.of("{\"room\":\"chat\",\"text\":\"hi all\"}"), h);
    assertThat(h.wsSent.getFirst()[0]).isEqualTo("/chat");
    assertThat(h.wsSent.getFirst()[1]).isEqualTo("hi all");
    var wss = new TestHost<>(out("path", "wss://example.test/feed", "bin"));
    new WebSocketOut()
        .onMessage(TestMessage.of("{}").withAttachment("bin", "x/y", new byte[] {7, 8}), wss);
    assertThat(wss.wsSent.getFirst()[0]).isEqualTo("wss://example.test/feed");
    assertThat((byte[]) wss.wsSent.getFirst()[1]).containsExactly(7, 8);
    // Nobody connected on the path is not an error.
    var none = new TestHost<>(out("path", "/empty", null));
    var res = new WebSocketOut().onMessage(TestMessage.of("{\"payload\":\"x\"}"), none);
    assertThat(res.isError()).isFalse();
  }

  @Test
  void outBroadcastsWithoutWaitingAndSaysHowManyWereDropped() throws Exception {
    var h = new TestHost<>(out("path", "/chat", null));
    h.wsOpen.addAll(List.of("a", "b", "slow1", "slow2"));
    h.wsSlow.addAll(List.of("slow1", "slow2"));
    var m = TestMessage.of("{\"payload\":\"hi\"}");
    var res = new WebSocketOut().onMessage(m, h);
    // a dropped client is not an error: the message passes on unchanged
    assertThat(res.isError()).isFalse();
    assertThat(res.emissions().getFirst().message()).isSameAs(m);
    assertThat(h.wsSent).hasSize(1);
    assertThat(h.logLines).containsExactly("debug: Sent to 2 connection(s) on /chat; 2 dropped");
    var all = new TestHost<>(out("path", "/chat", null));
    all.wsOpen.addAll(List.of("a", "b"));
    new WebSocketOut().onMessage(m, all);
    assertThat(all.logLines).containsExactly("debug: Sent to 2 connection(s) on /chat");
  }

  @Test
  void outToAConnectionClosedForBeingTooSlowGoesToTheErrorOutput() {
    var h = new TestHost<>(out("connection", null, null));
    // the engine's send returns false for a connection closed 1013
    assertThatThrownBy(
            () ->
                new WebSocketOut()
                    .onMessage(
                        TestMessage.of("{\"connectionId\":\"slow\",\"payload\":\"x\"}"), h))
        .isInstanceOf(NodeError.class)
        .hasMessage(
            "The connection slow is not open (closed, or closed because its client did not read"
                + " what was sent to it)");
  }

  @Test
  void aBinaryFrameFromWebSocketInIsEchoedAsBinary() throws Exception {
    var h = new TestHost<>(out("connection", null, null));
    h.wsOpen.add("c1");
    var m =
        TestMessage.of("{\"connectionId\":\"c1\",\"size\":2}")
            .withAttachment("payload", "application/octet-stream", new byte[] {4, 5});
    new WebSocketOut().onMessage(m, h);
    assertThat((byte[]) h.wsSent.getFirst()[1]).containsExactly(4, 5);
  }

  @Test
  void outErrors() {
    var h = new TestHost<>(out("connection", null, null));
    assertThatThrownBy(() -> new WebSocketOut().onMessage(TestMessage.of("{\"payload\":\"x\"}"), h))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("no connection id");
    assertThatThrownBy(() ->
            new WebSocketOut()
                .onMessage(TestMessage.of("{\"connectionId\":\"gone\",\"payload\":\"x\"}"), h))
        .hasMessageContaining("not open");
    assertThatThrownBy(
            () -> new WebSocketOut().onMessage(TestMessage.of("{\"connectionId\":\"c\"}"), h))
        .hasMessageContaining("no value at payload.payload");
    var att = new TestHost<>(out("connection", null, "nope"));
    assertThatThrownBy(() -> new WebSocketOut().onMessage(TestMessage.of("{}"), att))
        .hasMessageContaining("no attachment named nope");
    var noPath = new TestHost<>(out("path", "", null));
    assertThatThrownBy(
            () -> new WebSocketOut().onMessage(TestMessage.of("{\"payload\":\"x\"}"), noPath))
        .hasMessageContaining("no path");
  }

  @Test
  void outValidatesAndBothAreRegisteredNotSimulateSafe() {
    var draft = TestHost.draft(false, false, Set.of());
    assertThat(new WebSocketOut().validate(out("connection", null, null), draft)).isEmpty();
    assertThat(new WebSocketOut().validate(out("path", "", null), draft)).hasSize(1);
    assertThat(new WebSocketOut().validate(out("x", null, null), draft)).hasSize(1);
    for (Class<? extends Record> k : List.of(WebSocketIn.Config.class, WebSocketOut.Config.class)) {
      for (var rc : k.getRecordComponents()) {
        assertThat(rc.getAnnotation(com.modcron.node.Field.class).help())
            .as(rc.getName())
            .isNotBlank();
      }
    }
    assertThat(WebSocketOut.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe())
        .isFalse();
    assertThat(JsFunction.class.getAnnotation(com.modcron.node.NodeType.class).shortName())
        .isEqualTo("JS f()");
  }

  @Test
  void throughTheEngineConfigBinds() {
    var r =
        NodeTester.run(
            WebSocketOut.class,
            "{\"target\":\"path\",\"path\":\"/chat\",\"bodyPath\":\"payload.t\"}",
            "{\"t\":\"x\"}");
    assertThat(r.error()).isNull();
  }

  @Test
  void webSocketInCanUseAnExtraListener() {
    var h =
        new TestHost<>(
            new WebSocketIn.Config(
                "listen", "/feed", null, null, null, null, null, null, "public"));
    new WebSocketIn().start(h);
    assertThat(h.wsListenerName).isEqualTo("public");
    assertThat(h.wsListenPath).isEqualTo("/feed");
  }
}
