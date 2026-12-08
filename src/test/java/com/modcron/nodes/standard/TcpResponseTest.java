// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.NamedSocket;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** TCP In or UDP In wired to TCP Response in a real engine: the answer goes back to the sender. */
class TcpResponseTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static Engine flow(String protocol, String inType, String inConfig, String respConfig)
      throws Exception {
    int port;
    var lo = InetAddress.getByName("127.0.0.1");
    if (protocol.equals("udp")) {
      try (var d = new DatagramSocket(0, lo)) {
        port = d.getLocalPort();
      }
    } else {
      try (var s = new ServerSocket(0, 1, lo)) {
        port = s.getLocalPort();
      }
    }
    Engine e =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(TcpIn.class, UdpIn.class, TcpResponse.class)
            .sockets(List.of(new NamedSocket("s", protocol, port, "127.0.0.1", Set.of(), 100)))
            .build();
    e.start();
    e.configure()
        .putFlow(
            new Flow(
                "f1",
                "default",
                "f1",
                "",
                List.of(
                    new Node("t", null, "t", inType, JSON.readTree(inConfig), null, null),
                    new Node(
                        "r", null, "r", "tcp-response", JSON.readTree(respConfig), null, null)),
                List.of(
                    new Connection("c1", new Connection.From("t", "out"), new Connection.To("r"))),
                List.of()));
    e.configure().deploy("test");
    BehindFlow.await(
        () -> e.monitor().sockets().stream().anyMatch(f -> f.listening() != null),
        java.time.Duration.ofSeconds(10));
    return e;
  }

  static int port(Engine e) {
    return e.monitor().sockets().get(0).port();
  }

  @Test
  void aTcpFrameIsAnsweredOnItsOwnConnectionWithTheFramingSet() throws Exception {
    Engine e =
        flow(
            "tcp",
            "tcp-in",
            "{\"socket\":\"s\"}",
            "{\"send\":\"payload.payload\",\"framing\":\"delimiter\",\"delimiter\":\"!\\\\r\\\\n\"}");
    try (Socket a = new Socket(InetAddress.getByName("127.0.0.1"), port(e));
        Socket b = new Socket(InetAddress.getByName("127.0.0.1"), port(e))) {
      a.setSoTimeout(5000);
      b.setSoTimeout(5000);
      a.getOutputStream().write("from a\n".getBytes(StandardCharsets.UTF_8));
      b.getOutputStream().write("from b\n".getBytes(StandardCharsets.UTF_8));
      assertThat(new String(a.getInputStream().readNBytes(9), StandardCharsets.UTF_8))
          .isEqualTo("from a!\r\n");
      assertThat(new String(b.getInputStream().readNBytes(9), StandardCharsets.UTF_8))
          .isEqualTo("from b!\r\n");
    } finally {
      e.close();
    }
  }

  @Test
  void closeAfterReplyClosesTheConnectionOnceTheAnswerIsWritten() throws Exception {
    Engine e =
        flow(
            "tcp",
            "tcp-in",
            "{\"socket\":\"s\"}",
            "{\"send\":\"payload.payload\",\"closeAfterReply\":true}");
    try (Socket a = new Socket(InetAddress.getByName("127.0.0.1"), port(e));
        Socket b = new Socket(InetAddress.getByName("127.0.0.1"), port(e))) {
      a.setSoTimeout(5000);
      b.setSoTimeout(5000);
      a.getOutputStream().write("one\n".getBytes(StandardCharsets.UTF_8));
      // the answer arrives whole, then the end of the stream
      assertThat(new String(a.getInputStream().readAllBytes(), StandardCharsets.UTF_8))
          .isEqualTo("one\n");
      // the other connection is not touched
      org.assertj.core.api.Assertions.assertThat(b.isClosed()).isFalse();
      b.setSoTimeout(500);
      org.assertj.core.api.Assertions.assertThatThrownBy(() -> b.getInputStream().read())
          .isInstanceOf(java.net.SocketTimeoutException.class);
    } finally {
      e.close();
    }
  }

  @Test
  void withoutCloseAfterReplyTheConnectionStaysOpenForTheNextFrame() throws Exception {
    Engine e = flow("tcp", "tcp-in", "{\"socket\":\"s\"}", "{\"send\":\"payload.payload\"}");
    try (Socket a = new Socket(InetAddress.getByName("127.0.0.1"), port(e))) {
      a.setSoTimeout(5000);
      a.getOutputStream().write("one\ntwo\n".getBytes(StandardCharsets.UTF_8));
      assertThat(new String(a.getInputStream().readNBytes(8), StandardCharsets.UTF_8))
          .isEqualTo("one\ntwo\n");
    } finally {
      e.close();
    }
  }

  @Test
  void aUdpDatagramIsAnsweredWithOneDatagramAndNoFraming() throws Exception {
    Engine e = flow("udp", "udp-in", "{\"socket\":\"s\"}", "{\"send\":\"payload.payload\"}");
    try (DatagramSocket d = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
      d.setSoTimeout(5000);
      byte[] q = "ping".getBytes(StandardCharsets.UTF_8);
      d.send(new DatagramPacket(q, q.length, InetAddress.getByName("127.0.0.1"), port(e)));
      DatagramPacket r = new DatagramPacket(new byte[100], 100);
      d.receive(r);
      assertThat(new String(r.getData(), 0, r.getLength(), StandardCharsets.UTF_8))
          .isEqualTo("ping");
    } finally {
      e.close();
    }
  }

  @Test
  void aConnectionThatIsGoneGivesTheErrorOutputInWordsWithTheMessageUnchanged() {
    try (var h = com.modcron.testing.NodeHarness.of(TcpResponse.class).config("{}").start()) {
      h.send("{\"payload\":\"hi\",\"connection\":\"tcp-999\"}");
      var m = h.nextError();
      assertThat(m.error().what()).contains("That connection is no longer open.");
      assertThat(m.payload().get("payload").asString()).isEqualTo("hi");
    }
  }

  @Test
  void aMessageThatNamesNoConnectionIsRefusedInWords() {
    try (var h = com.modcron.testing.NodeHarness.of(TcpResponse.class).config("{}").start()) {
      h.send("{\"payload\":\"hi\"}");
      assertThat(h.nextError().error().what()).contains("names no connection");
    }
  }

  @Test
  void theSettingsAreChecked() {
    assertThat(
            new TcpResponse()
                .validate(
                    new TcpResponse.Config(
                        null, null, null, null, null, null, null, null, null, null),
                    null))
        .isEmpty();
    assertThat(
            new TcpResponse()
                .validate(
                    new TcpResponse.Config(
                        null, null, "latin9", "delimiter", "", null, null, null, null, null),
                    null))
        .extracting(p -> p.field())
        .containsExactlyInAnyOrder("encoding", "delimiter");
  }
}
