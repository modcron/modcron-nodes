// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * TCP In, UDP In and File Watch: a message that can never fit this server gets the never line in
 * the node log, a refusal that is "not now" the busy line (see {@code NeverLogLineTest} for the
 * HTTP, WebSocket and MQTT doors).
 */
class SocketAndWatchNeverLogTest {

  private static final String NEVER =
      "The message asks for more than " + Refusal.EVER + ". Send a smaller one";
  private static final String BUSY = "the inbox of a node is full for now";

  /** The lines about a message: a stop or a start may add others. */
  private static List<String> messageLines(List<String> lines) {
    return lines.stream().filter(l -> l.contains("A message")).toList();
  }

  private static void assertNeverLine(List<String> lines) {
    assertThat(lines)
        .singleElement()
        .asString()
        .isEqualTo("warn: A message can never fit this server and was not taken: " + NEVER);
  }

  private static void assertBusyLine(List<String> lines) {
    assertThat(lines)
        .singleElement()
        .asString()
        .isEqualTo("warn: A message was refused, the flow is backed up: " + BUSY);
  }

  private static void tcp(RuntimeException refusal, java.util.function.Consumer<List<String>> check)
      throws Exception {
    var host =
        new TestHost<>(
            new TcpIn.Config(
                "feed", null, null, null, null, null, null, null, null, null, null, null, null,
                null));
    var handler = new SocketInBehindTest.SocketHandlerCapture();
    host.sockets = handler;
    var node = new TcpIn();
    node.start(host);
    var peer = new SocketInBehindTest.SocketHandlerCapture.Peer("tcp-1", true);
    handler.handler.opened(peer);
    host.emitRefusal = refusal;
    Assertions.assertThrows(
        Overloaded.class, () -> handler.handler.received(peer, "a".getBytes(StandardCharsets.UTF_8)));
    node.stop(host);
    check.accept(messageLines(host.logLines));
  }

  private static void udp(RuntimeException refusal, java.util.function.Consumer<List<String>> check)
      throws Exception {
    var host = new TestHost<>(new UdpIn.Config("logs", null, null));
    var handler = new SocketInBehindTest.SocketHandlerCapture();
    host.sockets = handler;
    var node = new UdpIn();
    node.start(host);
    var peer = new SocketInBehindTest.SocketHandlerCapture.Peer("udp-1", false);
    host.emitRefusal = refusal;
    Assertions.assertThrows(
        Overloaded.class, () -> handler.handler.received(peer, "a".getBytes(StandardCharsets.UTF_8)));
    node.stop(host);
    check.accept(messageLines(host.logLines));
  }

  private static void watch(RuntimeException refusal, java.util.function.Consumer<List<String>> check)
      throws Exception {
    var h = new FileWatchWaitingTest.Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = refusal;
    h.change("in/f.txt");
    node.stop(h);
    check.accept(messageLines(h.logLines));
  }

  @Test
  void tcpInNeverLogsTheNeverLine() throws Exception {
    tcp(new Overloaded(NEVER), SocketAndWatchNeverLogTest::assertNeverLine);
  }

  @Test
  void tcpInBusyStillLogsTheBusyLine() throws Exception {
    tcp(new Overloaded(BUSY), SocketAndWatchNeverLogTest::assertBusyLine);
  }

  @Test
  void udpInNeverLogsTheNeverLine() throws Exception {
    udp(new Overloaded(NEVER), SocketAndWatchNeverLogTest::assertNeverLine);
  }

  @Test
  void udpInBusyStillLogsTheBusyLine() throws Exception {
    udp(new Overloaded(BUSY), SocketAndWatchNeverLogTest::assertBusyLine);
  }

  @Test
  void fileWatchNeverLogsTheNeverLine() throws Exception {
    watch(new Overloaded(NEVER), SocketAndWatchNeverLogTest::assertNeverLine);
  }

  @Test
  void fileWatchBusyStillLogsTheBusyLine() throws Exception {
    watch(new Overloaded(BUSY), SocketAndWatchNeverLogTest::assertBusyLine);
  }
}
