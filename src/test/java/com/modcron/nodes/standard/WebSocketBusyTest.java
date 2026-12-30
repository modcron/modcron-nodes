// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Overloaded;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.WebSocketConnection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/**
 * WebSocket In when the flow cannot take a message (the engine's emit throws {@link Overloaded}):
 * the sender is told. Listen mode closes that client's connection or replies (setting 'When the
 * flow has no room'); connect mode raises the node's alarm.
 */
class WebSocketBusyTest {
  static final String REASON =
      "WebSocket In: the inbox of gate-node is closed for want of memory; try again later";

  /** A client's connection that records what it was sent and whether it was closed. */
  static class Client implements WebSocketConnection {
    final List<String> sent = new CopyOnWriteArrayList<>();
    volatile int closes;
    volatile int closeCode = -1;
    volatile String closeReason;

    public String id() {
      return "c1";
    }

    public String path() {
      return "/chat";
    }

    public Map<String, String> query() {
      return Map.of();
    }

    public Map<String, List<String>> headers() {
      return Map.of();
    }

    public boolean isOpen() {
      return closes == 0;
    }

    public boolean send(String text) {
      sent.add(text);
      return true;
    }

    public boolean send(byte[] data) {
      return true;
    }

    public void close() {
      closes++;
      closeCode = 1000;
    }

    @Override
    public void close(int code, String reason) {
      closes++;
      closeCode = code;
      closeReason = reason;
    }
  }

  static WebSocketIn.Config listen(String whenBusy) {
    return new WebSocketIn.Config(
        "listen", "chat", null, null, null, null, null, null, null, whenBusy);
  }

  static WebSocketIn.Config connect() {
    return new WebSocketIn.Config(
        "connect", null, "wss://example.test/feed", null, true, null, null, null);
  }

  static TestHost<WebSocketIn.Config> busyHost(WebSocketIn.Config c) {
    var h = new TestHost<>(c);
    h.emitRefusal = new Overloaded(REASON);
    h.clock =
        java.time.Clock.fixed(
            java.time.Instant.parse("2026-12-05T12:34:56Z"), java.time.ZoneOffset.UTC);
    return h;
  }

  @Test
  void listenModeClosesTheClientsConnectionByDefault() {
    for (String setting : new String[] {null, "close"}) {
      var h = busyHost(listen(setting));
      new WebSocketIn().start(h);
      var client = new Client();
      h.wsHandler.text(client, "{\"n\":1}");
      assertThat(client.closes).as("closed, setting " + setting).isEqualTo(1);
      assertThat(client.sent).isEmpty();
      assertThat(h.logLines).anyMatch(l -> l.startsWith("warn: ") && l.contains(REASON));
    }
  }

  /** The close is 1013 with the reason, and the reason names no node (the client sees it). */
  @Test
  void listenModeClosesWith1013AndTheReason() {
    for (String setting : new String[] {null, "close"}) {
      var h = busyHost(listen(setting));
      new WebSocketIn().start(h);
      var client = new Client();
      h.wsHandler.text(client, "{\"n\":1}");
      assertThat(client.closeCode).as("setting " + setting).isEqualTo(1013);
      assertThat(client.closeReason).isEqualTo("the flow is busy: try again shortly");
      assertThat(client.closeReason).doesNotContain("gate-node", "Test node", "inbox");
    }
  }

  @Test
  void replyModeSendsOneErrorFrameKeepsTheConnectionAndTheNextMessageGoesThrough() {
    var h = busyHost(listen("reply"));
    new WebSocketIn().start(h);
    var client = new Client();
    h.wsHandler.text(client, "{\"n\":1}");
    assertThat(client.sent)
        .containsExactly(
            "{\"error\":{\"code\":\"flow-busy\",\"message\":\"The flow is not taking messages now;"
                + " try again later.\"}}");
    assertThat(client.closes).isZero();
    assertThat(client.isOpen()).isTrue();
    assertThat(h.emitted).isEmpty();

    h.emitRefusal = null; // the flow has room again
    h.wsHandler.text(client, "{\"n\":2}");
    assertThat(h.emitted).hasSize(1);
    assertThat(client.sent).hasSize(1);
    assertThat(client.closes).isZero();
  }

  @Test
  void aBinaryFrameIsTreatedTheSame() {
    var h = busyHost(listen("reply"));
    new WebSocketIn().start(h);
    var client = new Client();
    h.wsHandler.binary(client, new byte[] {1, 2});
    assertThat(client.sent).hasSize(1);
  }

  @Test
  void theClientNeverSeesANodeNameOrTheEnginesReason() {
    for (String setting : new String[] {"close", "reply"}) {
      var h = busyHost(listen(setting));
      new WebSocketIn().start(h);
      var client = new Client();
      h.wsHandler.text(client, "x");
      assertThat(client.sent.size() + client.closes).as("the client was told").isEqualTo(1);
      for (String s : client.sent) {
        assertThat(s).doesNotContain("gate-node", "Test node", "inbox", "memory");
      }
      assertThat(WebSocketIn.BUSY_CLOSE_REASON).doesNotContain("gate-node", "Test node", "inbox");
      assertThat(h.logLines).anyMatch(l -> l.contains("gate-node")); // the log has it
    }
  }

  @Test
  void aStoppedOrDisabledTriggerBehavesAsBefore() {
    for (String setting : new String[] {"close", "reply"}) {
      var h = new TestHost<>(listen(setting));
      new WebSocketIn().start(h);
      h.emitRefusal = new TriggerDisabled("stopped");
      var client = new Client();
      h.wsHandler.text(client, "x");
      assertThat(client.closes).isZero();
      assertThat(client.sent).isEmpty();
      assertThat(h.logLines).isEmpty();
    }
  }

  @Test
  void aRefusedConnectEventTellsNobody() {
    var c =
        new WebSocketIn.Config("listen", "chat", null, null, null, null, true, null, null, "reply");
    var h = busyHost(c);
    new WebSocketIn().start(h);
    var client = new Client();
    h.wsHandler.opened(client);
    assertThat(client.sent).isEmpty();
    assertThat(client.closes).isZero();
  }

  @Test
  void connectModeRaisesTheAlarmWithTheCountAndClearsItOnTheNextSuccess() {
    var h = busyHost(connect());
    var node = new WebSocketIn();
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    h.wsHandler.opened(conn);
    h.wsHandler.text(conn, "a");
    assertThat(h.alarm)
        .isEqualTo("the flow has no room: 1 message from the other end dropped since 12:34 UTC");
    int raised = h.alarms.size();
    for (int i = 0; i < 4; i++) {
      h.wsHandler.text(conn, "b");
    }
    assertThat(h.alarms).as("not renewed at every frame").hasSize(raised);
    h.advance(Duration.ofSeconds(11));
    h.wsHandler.text(conn, "c");
    assertThat(h.alarm)
        .isEqualTo("the flow has no room: 6 messages from the other end dropped since 12:34 UTC");
    assertThat(h.alarm).doesNotContain("gate-node", "Test node");
    assertThat(h.failures).isEmpty();
    assertThat(h.logLines.stream().filter(l -> l.startsWith("warn: ")).count()).isLessThan(3);

    h.emitRefusal = null;
    int cleared = h.alarmsCleared.get();
    h.wsHandler.text(conn, "d");
    assertThat(h.alarm).isNull();
    assertThat(h.alarmsCleared.get()).isEqualTo(cleared + 1);
    h.wsHandler.text(conn, "e");
    assertThat(h.alarmsCleared.get()).as("cleared once").isEqualTo(cleared + 1);
    node.stop(h);
  }

  @Test
  void connectModeNeverClosesTheConnection() {
    var h = busyHost(connect());
    var node = new WebSocketIn();
    node.start(h);
    var client = new Client();
    h.wsHandler.opened(client);
    h.wsHandler.text(client, "a");
    assertThat(client.closes).isZero();
    assertThat(client.sent).isEmpty();
    node.stop(h);
  }

  @Test
  void theNotConnectedAlarmWinsAndTheBusyOneAppliesOnlyWhileConnected() throws Exception {
    var h = busyHost(connect());
    h.recordFailures = true;
    var node = new WebSocketIn();
    node.waitUnitMillis = 1;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    for (int i = 0; i < 3; i++) {
      h.wsHandler.closed(conn, 1006, "gone");
    }
    assertThat(h.alarm).startsWith("Not connected since");
    int raised = h.alarms.size();
    int cleared = h.alarmsCleared.get();

    h.wsHandler.opened(conn); // connected again, but the not-connected alarm stands until stable
    h.wsHandler.text(conn, "a");
    assertThat(h.alarms).as("no busy alarm over the not-connected one").hasSize(raised);
    assertThat(h.alarm).startsWith("Not connected since");

    h.emitRefusal = null;
    h.wsHandler.text(conn, "b"); // a success must not clear the not-connected alarm either
    assertThat(h.alarmsCleared.get()).isEqualTo(cleared);

    long end = System.currentTimeMillis() + 3000;
    while (h.alarm != null && System.currentTimeMillis() < end) Thread.sleep(2);
    assertThat(h.alarm).as("the stable connection ended the not-connected alarm").isNull();

    h.emitRefusal = new Overloaded(REASON);
    h.wsHandler.text(conn, "c");
    assertThat(h.alarm).startsWith("the flow has no room: ");

    // the connection drops while busy: one alarm, the not-connected text takes over
    for (int i = 0; i < 3; i++) {
      h.wsHandler.closed(conn, 1006, "gone");
    }
    assertThat(h.alarm).startsWith("Not connected since");
    node.stop(h);
  }
}
