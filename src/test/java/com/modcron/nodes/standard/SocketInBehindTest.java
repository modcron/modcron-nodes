// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * TCP In and UDP In in a real engine while the flow behind them cannot take messages: TCP is slowed
 * and loses nothing, UDP drops and says so.
 */
class SocketInBehindTest {
  static final Duration WAIT = Duration.ofSeconds(10);

  @Test
  void tcpWaitsWhileTheFlowIsBehindAndLosesNothingNorTheirOrder() throws Exception {
    try (BehindFlow flow =
            new BehindFlow(TcpIn.class, "feed", "tcp", 100, "{\"socket\":\"feed\"}");
        Socket s = new Socket(InetAddress.getByName("127.0.0.1"), flow.port())) {
      var out = s.getOutputStream();
      // big enough that the gate's inbox is the one the server closes
      String pad = "x".repeat(60_000);
      out.write(("first" + pad + "\n").getBytes(StandardCharsets.UTF_8)); // in the gate's hands
      for (String n : new String[] {"second", "second-b", "second-c", "second-d"}) {
        out.write((n + pad + "\n").getBytes(StandardCharsets.UTF_8)); // waiting in its inbox
      }
      out.flush();
      BehindFlow.await(() -> flow.figures().open() == 1, WAIT);
      Thread.sleep(300);
      flow.behind();
      out.write("third\nfourth\nfifth\n".getBytes(StandardCharsets.UTF_8));
      out.flush();
      BehindFlow.await(
          () -> flow.refused() > 3, WAIT); // offered again and again, refused each time
      assertThat(flow.figures().open()).isEqualTo(1); // the sender is slowed, not cut off
      flow.relieve();
      BehindFlow.await(() -> BehindFlow.Gate.TAKEN.size() == 8, WAIT);
      assertThat(BehindFlow.Gate.TAKEN)
          .extracting(t -> t.replace(pad, ""))
          .containsExactly(
              "first", "second", "second-b", "second-c", "second-d", "third", "fourth", "fifth");
    }
  }

  @Test
  void aRefusedFrameKeepsItsSequenceNumberWhenItIsOfferedAgain() throws Exception {
    var host =
        new TestHost<>(
            new TcpIn.Config(
                "feed", null, null, null, null, null, null, null, null, null, null, null, null,
                null));
    var handler = new SocketHandlerCapture();
    host.sockets = handler;
    TcpIn node = new TcpIn();
    node.start(host);
    var peer = new SocketHandlerCapture.Peer("tcp-1", true);
    handler.handler.opened(peer);

    host.emitRefusal = new com.modcron.node.Overloaded("no room");
    for (int i = 0; i < 3; i++) {
      org.junit.jupiter.api.Assertions.assertThrows(
          com.modcron.node.Overloaded.class,
          () -> handler.handler.received(peer, "a".getBytes(StandardCharsets.UTF_8)));
    }
    assertThat(host.emitted).isEmpty();
    host.emitRefusal = null;
    handler.handler.received(peer, "a".getBytes(StandardCharsets.UTF_8));
    handler.handler.received(peer, "b".getBytes(StandardCharsets.UTF_8));
    var first = (com.modcron.node.Message) host.emitted.get(0)[1];
    var second = (com.modcron.node.Message) host.emitted.get(1)[1];
    assertThat(first.payload().get("sequence").asLong()).isEqualTo(1);
    assertThat(second.payload().get("sequence").asLong()).isEqualTo(2);
    assertThat(host.logLines).hasSize(1); // the refusals are logged once in ten seconds
  }

  @Test
  void udpDropsWhileTheFlowIsBehindCountsThemAndSaysSo() throws Exception {
    try (BehindFlow flow =
            new BehindFlow(UdpIn.class, "logs", "udp", 100, "{\"socket\":\"logs\"}");
        DatagramSocket d = new DatagramSocket()) {
      var to = InetAddress.getByName("127.0.0.1");
      String pad = "x".repeat(60_000);
      send(d, to, flow.port(), "first" + pad);
      for (String n : new String[] {"second", "second-b", "second-c", "second-d"}) {
        send(d, to, flow.port(), n + pad);
      }
      BehindFlow.await(() -> flow.figures().received() == 5, WAIT);
      Thread.sleep(300);
      flow.behind();
      for (int i = 0; i < 5; i++) send(d, to, flow.port(), "lost" + i);
      BehindFlow.await(() -> flow.figures().dropped() >= 5, WAIT);
      assertThat(flow.figures().dropped()).isEqualTo(5);
      BehindFlow.await(() -> flow.nodeAlarm() != null, WAIT);
      assertThat(flow.nodeAlarm().text())
          .startsWith("Dropping UDP datagrams: ")
          .endsWith(
              "since the flow fell behind on socket logs: it cannot keep up with what arrives.");
      flow.relieve();
      BehindFlow.await(() -> BehindFlow.Gate.TAKEN.size() == 5, WAIT);
      Thread.sleep(300);
      assertThat(BehindFlow.Gate.TAKEN)
          .extracting(t -> t.replace(pad, ""))
          .containsExactly("first", "second", "second-b", "second-c", "second-d"); // five are gone
    }
  }

  static void send(DatagramSocket d, InetAddress to, int port, String text) throws Exception {
    byte[] b = text.getBytes(StandardCharsets.UTF_8);
    d.send(new DatagramPacket(b, b.length, to, port));
  }

  /** Stands in for the engine's socket source: keeps the node's handler so a test can call it. */
  static final class SocketHandlerCapture implements com.modcron.node.SocketSource {
    com.modcron.node.SocketHandler handler;

    com.modcron.node.SocketOptions options;

    @Override
    public com.modcron.node.Registration listen(
        String name, com.modcron.node.Framing framing, com.modcron.node.SocketHandler h) {
      handler = h;
      return () -> {};
    }

    @Override
    public com.modcron.node.Registration listen(
        String name,
        com.modcron.node.Framing framing,
        com.modcron.node.SocketOptions options,
        com.modcron.node.SocketHandler h) {
      this.options = options;
      return listen(name, framing, h);
    }

    record Peer(String id, boolean tcp) implements com.modcron.node.SocketPeer {
      public String address() {
        return "10.0.0.7";
      }

      public int port() {
        return 4000;
      }

      public void send(byte[] bytes) {}
    }
  }
}
