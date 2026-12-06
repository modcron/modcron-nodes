// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** UDP Out against a datagram socket in this process. */
class UdpOutTest {
  NodeHarness h;

  @AfterEach
  void stop() {
    if (h != null) h.close();
  }

  static DatagramSocket listener() throws Exception {
    DatagramSocket d = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"));
    d.setSoTimeout(5_000);
    return d;
  }

  static byte[] receive(DatagramSocket d) throws Exception {
    DatagramPacket p = new DatagramPacket(new byte[70_000], 70_000);
    d.receive(p);
    return java.util.Arrays.copyOf(p.getData(), p.getLength());
  }

  Map<String, Object> config(DatagramSocket d, Object... more) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("host", "127.0.0.1");
    m.put("port", d.getLocalPort());
    for (int i = 0; i < more.length; i += 2) m.put((String) more[i], more[i + 1]);
    return m;
  }

  @Test
  void sendsExactlyTheBytesAndPassesTheMessageOnUnchanged() throws Exception {
    try (DatagramSocket d = listener()) {
      h = NodeHarness.of(UdpOut.class).config(config(d)).start();
      h.send("\"<13>hello\"");
      Message out = h.next("out");
      assertThat(out.payload().asString()).isEqualTo("<13>hello");
      assertThat(new String(receive(d), StandardCharsets.UTF_8)).as("no line end added").isEqualTo("<13>hello");
    }
  }

  @Test
  void textGoesInTheEncodingAndAttachmentsAndBase64AsRawBytes() throws Exception {
    try (DatagramSocket d = listener()) {
      h = NodeHarness.of(UdpOut.class).config(config(d, "encoding", "ISO-8859-1")).start();
      h.send("\"caf\u00e9\"");
      h.next("out");
      assertThat(receive(d)).containsExactly('c', 'a', 'f', 0xe9);
      h.send("{\"bytes\":\"AAH/\"}");
      h.next("out");
      assertThat(receive(d)).containsExactly(0, 1, 0xff);
      h.close();
      h = NodeHarness.of(UdpOut.class).config(config(d, "send", "attachments.raw")).start();
      h.send(h.message("{}").withAttachment("raw", "application/octet-stream", new byte[] {9, 8, 7}));
      h.next("out");
      assertThat(receive(d)).containsExactly(9, 8, 7);
    }
  }

  @Test
  void aDatagramOfTheLargestSizeGoesAndOneByteMoreIsRefusedInWords() throws Exception {
    try (DatagramSocket d = listener()) {
      h = NodeHarness.of(UdpOut.class).config(config(d, "send", "attachments.big")).start();
      h.send(h.message("{}").withAttachment("big", "application/octet-stream", new byte[65_507]));
      h.next("out");
      assertThat(receive(d)).hasSize(65_507);
      h.send(h.message("{}").withAttachment("big", "application/octet-stream", new byte[65_508]));
      Message e = h.nextError();
      assertThat(e.error().what())
          .isEqualTo("A UDP datagram holds at most 65,507 bytes; this one has 65,508.");
    }
  }

  @Test
  void aMissingValueAndANameThatDoesNotResolveAreSaidInWords() throws Exception {
    try (DatagramSocket d = listener()) {
      h = NodeHarness.of(UdpOut.class).config(config(d, "send", "payload.nope")).start();
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("There is no value at payload.nope");
      h.close();
      h = NodeHarness.of(UdpOut.class).config(Map.of("host", "no-such-host.invalid", "port", 9)).start();
      h.send("\"x\"");
      assertThat(h.nextError().error().what()).contains("no-such-host.invalid");
    }
  }
}
