// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** UDP In on a socket the harness binds on this machine: one datagram, one message. */
class UdpInTest {
  static final Duration WAIT = Duration.ofSeconds(5);

  NodeHarness h;
  DatagramSocket client;

  @AfterEach
  void stop() {
    if (client != null) client.close();
    if (h != null) h.close();
  }

  NodeHarness start(Object... more) throws Exception {
    Map<String, Object> c = new LinkedHashMap<>();
    c.put("socket", "logs");
    for (int i = 0; i < more.length; i += 2) c.put((String) more[i], more[i + 1]);
    h = NodeHarness.of(UdpIn.class).socket("logs", "udp").config(c).start();
    client = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"));
    return h;
  }

  void send(byte[] data) throws Exception {
    client.send(
        new DatagramPacket(
            data, data.length, InetAddress.getByName("127.0.0.1"), h.socketPort("logs")));
  }

  @Test
  void aDatagramIsOneMessageWithItsSenderAndNoSequence() throws Exception {
    start();
    send("<13>Dec  6 host app: hello\n".getBytes());
    Message m = h.next("out", WAIT);
    var p = m.payload();
    assertThat(p.get("payload").asString()).isEqualTo("<13>Dec  6 host app: hello\n");
    assertThat(p.get("peer").get("address").asString()).isEqualTo("127.0.0.1");
    assertThat(p.get("peer").get("port").asInt()).isEqualTo(client.getLocalPort());
    assertThat(p.get("connection").asString()).isNotBlank();
    assertThat(p.has("sequence")).isFalse();
    assertThat(m.tags()).containsExactly("udp-in");
  }

  @Test
  void twoDatagramsAreTwoMessagesFromTheSameSender() throws Exception {
    start();
    send("a".getBytes());
    send("b".getBytes());
    Message a = h.next("out", WAIT);
    Message b = h.next("out", WAIT);
    assertThat(a.payload().get("payload").asString()).isEqualTo("a");
    assertThat(b.payload().get("payload").asString()).isEqualTo("b");
    assertThat(a.payload().get("connection")).isEqualTo(b.payload().get("connection"));
  }

  @Test
  void asBytesGivesTheDatagramAsAnAttachment() throws Exception {
    start("asBytes", true);
    send(new byte[] {(byte) 0xde, (byte) 0xad, 0});
    Message m = h.next("out", WAIT);
    assertThat(m.payload().has("payload")).isFalse();
    assertThat(m.payload().get("size").asInt()).isEqualTo(3);
    assertThat(m.attachments().get("payload").copyBytes())
        .containsExactly((byte) 0xde, (byte) 0xad, 0);
  }

  @Test
  void theEncodingTurnsBytesIntoText() throws Exception {
    start("encoding", "ISO-8859-1");
    send(new byte[] {'c', 'a', 'f', (byte) 0xe9});
    assertThat(h.next("out", WAIT).payload().get("payload").asString()).isEqualTo("caf\u00e9");
  }

  /** Limit test: the largest UDP datagram, 65,507 bytes, arrives whole. */
  @Test
  void limitTestTheLargestDatagramArrivesWhole() throws Exception {
    start("asBytes", true);
    send(new byte[65_507]);
    assertThat(h.next("out", WAIT).attachments().get("payload").size()).isEqualTo(65_507);
  }

  /** The Socket field says udp: the draft check refuses a TCP socket, in words. */
  @Test
  void aTcpSocketIsRefusedByTheDraftCheck() {
    org.assertj.core.api.Assertions.assertThatThrownBy(() ->
            NodeHarness.of(UdpIn.class)
                .socket("feed", "tcp")
                .config(java.util.Map.of("socket", "feed"))
                .start())
        .hasMessageContaining("feed")
        .hasMessageContaining("TCP");
  }

  @Test
  void theSettingsAreCheckedBeforeTheDeploy() {
    assertThat(new UdpIn().validate(new UdpIn.Config("logs", null, null), null)).isEmpty();
    assertThat(new UdpIn().validate(new UdpIn.Config("", null, null), null))
        .extracting(p -> p.field())
        .containsExactly("socket");
    assertThat(new UdpIn().validate(new UdpIn.Config("logs", "latin9", null), null))
        .extracting(p -> p.field())
        .containsExactly("encoding");
  }
}
