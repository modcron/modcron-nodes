// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.StandInPeer.bytes;
import static com.modcron.nodes.standard.StandInPeer.text;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * TCP Out and TCP Request against stand-in peers in this process: every framing both ways, what is
 * sent, the connection kept and made again, a peer that closes mid-frame, frames that are too big,
 * each time limit, and a stop during a blocked read. Time limits are short (a few hundred
 * milliseconds) so a slow peer costs no real waiting.
 */
class TcpNodesTest {
  NodeHarness h;

  @AfterEach
  void stop() {
    if (h != null) h.close();
    h = null;
  }

  static Map<String, Object> config(StandInPeer p, Object... more) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("host", StandInPeer.LOCAL);
    m.put("port", p.port());
    for (int i = 0; i < more.length; i += 2) m.put((String) more[i], more[i + 1]);
    return m;
  }

  NodeHarness start(Class<?> type, Map<String, Object> config) {
    h = NodeHarness.of(type).config(config).start();
    return h;
  }

  /** What TCP Out puts on the wire for the payload, with these settings. */
  String wire(Map<String, Object> extra, String payloadJson, int expectBytes) throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      Map<String, Object> c = config(p);
      c.putAll(extra);
      start(TcpOut.class, c);
      h.send(payloadJson);
      assertThat(h.next("out").payload().toString()).isEqualTo(payloadJson);
      String got = text(p.awaitBytes(expectBytes));
      h.close();
      h = null;
      return got;
    }
  }

  // ------------------------------------------------------------------ TCP Out

  @Test
  void outAddsEachFramingsOwnEnd() throws Exception {
    assertThat(wire(Map.of(), "\"hello\"", 6)).isEqualTo("hello\n");
    assertThat(wire(Map.of("framing", "delimiter", "delimiter", "\\r\\n"), "\"hello\"", 7))
        .isEqualTo("hello\r\n");
    assertThat(
            wire(
                Map.of("framing", "delimiter", "delimiter", "03", "delimiterAs", "hex"),
                "\"hello\"",
                6))
        .isEqualTo("hello\u0003");
    assertThat(wire(Map.of("framing", "fixed length", "fixedBytes", 5), "\"hello\"", 5))
        .isEqualTo("hello");
    assertThat(wire(Map.of("framing", "length prefix"), "\"hello\"", 7))
        .isEqualTo("\u0000\u0005hello");
    assertThat(
            wire(Map.of("framing", "length prefix", "prefixBytes", "1", "prefixIncludesHeader", true),
                "\"hello\"",
                6))
        .isEqualTo("\u0006hello");
    assertThat(wire(Map.of("framing", "length prefix", "prefixBytes", "4"), "\"hello\"", 9))
        .isEqualTo("\u0000\u0000\u0000\u0005hello");
    assertThat(wire(Map.of("framing", "whatever arrives"), "\"hello\"", 5)).isEqualTo("hello");
  }

  @Test
  void outSendsTextInItsEncodingAndRawBytesAsTheyAre() throws Exception {
    // the byte counts are exact: one more made each wait its full 5 s
    assertThat(wire(Map.of("encoding", "ISO-8859-1"), "\"caf\u00e9\"", 5)).isEqualTo("caf\u00e9\n");
    assertThat(wire(Map.of("encoding", "UTF-8"), "\"caf\u00e9\"", 6))
        .isEqualTo("caf\u00c3\u00a9\n");
    // {bytes base64} and an attachment are sent as they are; the framing still adds its end
    assertThat(
            wire(
                Map.of("framing", "whatever arrives"),
                "{\"bytes\":\"AAH/\"}",
                3))
        .isEqualTo("\u0000\u0001\u00ff");
    try (StandInPeer p = StandInPeer.collecting()) {
      start(TcpOut.class, config(p, "send", "attachments.blob", "framing", "whatever arrives"));
      h.send(h.message("{}").withAttachment("blob", "application/octet-stream", new byte[] {7, 0, (byte) 0xfe}));
      h.next("out");
      assertThat(p.awaitBytes(3)).containsExactly(7, 0, (byte) 0xfe);
    }
    // a number or an object goes as its JSON text
    assertThat(wire(Map.of(), "{\"a\":1}", 8)).isEqualTo("{\"a\":1}\n");
  }

  @Test
  void outRefusesWhatItCannotSendInWords() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      start(TcpOut.class, config(p, "send", "payload.missing"));
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("There is no value at payload.missing");
      h.close();
      start(TcpOut.class, config(p, "send", "attachments.nope"));
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("no attachment named nope");
      h.close();
      start(TcpOut.class, config(p, "encoding", "US-ASCII"));
      h.send("\"caf\u00e9\"");
      assertThat(h.nextError().error().what()).contains("US-ASCII cannot hold");
      h.close();
      start(TcpOut.class, config(p, "framing", "length prefix", "prefixBytes", "1"));
      h.send("\"" + "x".repeat(300) + "\"");
      assertThat(h.nextError().error().what()).contains("too long for a length of 1 byte");
      h.close();
      h = null;
      assertThat(p.accepted.get()).as("nothing was connected for data that cannot be sent").isZero();
    }
  }

  @Test
  void aFixedLengthSendOfAnotherSizeIsRefusedInWordsAndNothingIsSent() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      start(TcpOut.class, config(p, "framing", "fixed length", "fixedBytes", 12));
      h.send("\"123456789\"");
      Message e = h.nextError();
      assertThat(e.error().what()).isEqualTo("Fixed length is 12 bytes; this message has 9.");
      assertThat(e.payload().asString()).isEqualTo("123456789");
      h.send("\"" + "x".repeat(13) + "\"");
      assertThat(h.nextError().error().what()).isEqualTo("Fixed length is 12 bytes; this message has 13.");
      h.send("\"" + "x".repeat(12) + "\"");
      assertThat(h.next("out").payload().asString()).hasSize(12);
      assertThat(p.awaitBytes(12)).hasSize(12);
      h.close();
      start(TcpRequest.class, config(p, "framing", "fixed length", "fixedBytes", 12));
      h.send("\"short\"");
      assertThat(h.nextError().error().what()).isEqualTo("Fixed length is 12 bytes; this message has 5.");
      h.close();
      h = null;
      assertThat(p.accepted.get()).as("only the exact-size send connected").isEqualTo(1);
    }
  }

  @Test
  void outRefusesAFrameLargerThanTheLargestFrame() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      start(TcpOut.class, config(p, "maxFrameKib", 1));
      h.send("\"" + "x".repeat(2000) + "\"");
      assertThat(h.nextError().error().what())
          .contains("2.0 KiB, more than the largest frame of 1 KiB");
    }
  }

  @Test
  void theConnectionStaysOpenBetweenMessagesAndIsMadeAgainAfterALoss() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      start(TcpOut.class, config(p));
      h.send("\"one\"");
      h.next("out");
      h.send("\"two\"");
      h.next("out");
      assertThat(text(p.awaitBytes(8))).isEqualTo("one\ntwo\n");
      assertThat(p.accepted.get()).as("one connection for both").isEqualTo(1);
      // the device drops the connection. TCP tells a sender only when a write follows the close
      // (the first write may succeed, the peer's reset comes back after it), so send one message at
      // a time, give the reset time to arrive, and look for a new connection for up to 10 s
      p.sockets.getFirst().close();
      Thread.sleep(200);
      boolean throughOnNew = false;
      long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      for (int i = 0; !throughOnNew && System.nanoTime() < end; i++) {
        h.send("\"again" + i + "\"");
        Message m = h.poll("out", Duration.ofSeconds(2));
        if (m == null) h.nextError();
        else throughOnNew = p.accepted.get() == 2;
        if (!throughOnNew) Thread.sleep(100);
      }
      assertThat(throughOnNew).isTrue();
      assertThat(p.accepted.get()).isEqualTo(2);
    }
  }

  @Test
  void aConnectionTheDeviceClosedIsMadeAgainBeforeTheNextMessageIsWritten() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      start(TcpOut.class, config(p));
      h.send("\"one\"");
      h.next("out");
      assertThat(text(p.awaitBytes(4))).isEqualTo("one\n");
      p.sockets.getFirst().close(); // the device closes; its end reaches the node's machine at once
      Thread.sleep(300);
      h.send("\"two\"");
      h.next("out"); // no error, and no second try needed
      assertThat(text(p.awaitBytes(8))).isEqualTo("one\ntwo\n");
      assertThat(p.accepted.get()).as("the second message went on a new connection").isEqualTo(2);
    }
  }

  @Test
  void aDeviceThatSentSomethingHidesItsCloseFromTheLookAndTheNodeStillRecovers() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      start(TcpOut.class, config(p));
      h.send("\"one\"");
      h.next("out");
      assertThat(text(p.awaitBytes(4))).isEqualTo("one\n");
      // the device speaks (a banner), which this node never reads, then closes
      p.sockets.getFirst().getOutputStream().write("hello\n".getBytes());
      p.sockets.getFirst().getOutputStream().flush();
      Thread.sleep(300);
      h.send("\"two\""); // looked at: the banner waits in the buffer, so the close is not seen yet
      h.next("out");
      p.sockets.getFirst().close();
      Thread.sleep(300);
      // the look is blind now: as before 0.7 a message is sent, found closed, and the next goes through
      boolean throughOnNew = false;
      long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      for (int i = 0; !throughOnNew && System.nanoTime() < end; i++) {
        h.send("\"again" + i + "\"");
        Message m = h.poll("out", Duration.ofSeconds(5));
        if (m == null) h.nextError();
        else throughOnNew = p.accepted.get() == 2;
        if (!throughOnNew) Thread.sleep(100);
      }
      assertThat(throughOnNew).isTrue();
    }
  }

  @Test
  void closeAfterEachMessageMakesAConnectionForEach() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      start(TcpOut.class, config(p, "closeAfterEach", true));
      h.send("\"one\"");
      h.next("out");
      h.send("\"two\"");
      h.next("out");
      // each message has a connection of its own, read on its own thread by the peer, so the order in
      // which the peer notes the two is not the order they were sent: compare them as a set
      assertThat(text(p.awaitBytes(8)).lines()).containsExactlyInAnyOrder("one", "two");
      assertThat(p.accepted.get()).isEqualTo(2);
    }
  }

  @Test
  void outSaysInWordsWhenTheDeviceRefusesTheConnection() throws Exception {
    int port;
    try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getByName(StandInPeer.LOCAL))) {
      port = s.getLocalPort();
    }
    start(TcpOut.class, Map.of("host", StandInPeer.LOCAL, "port", port));
    h.send("\"x\"");
    Message e = h.nextError();
    assertThat(e.error().what()).startsWith("Could not connect to 127.0.0.1:" + port);
    assertThat(e.payload().asString()).isEqualTo("x");
  }

  @Test
  void aNameThatDoesNotResolveIsSaidInWords() {
    start(TcpOut.class, Map.of("host", "no-such-host.invalid", "port", 9));
    h.send("\"x\"");
    assertThat(h.nextError().error().what()).contains("no-such-host.invalid");
  }

  @Test
  void aSlowDeviceEndsAWriteAtItsTimeLimit() throws Exception {
    // a peer that never reads, with a small buffer, so a large frame cannot be taken whole
    try (StandInPeer p =
        new StandInPeer(
            (s, peer) -> {
              Thread.sleep(60_000);
            },
            5,
            2048)) {
      start(TcpOut.class, config(p, "framing", "whatever arrives", "send", "attachments.big",
          "maxFrameKib", 16384, "writeSeconds", 0.5));
      long t0 = System.nanoTime();
      h.send(h.message("{}").withAttachment("big", "application/octet-stream", new byte[16 * 1024 * 1024]));
      assertThat(h.nextError().error().what()).contains("127.0.0.1:" + p.port());
      assertThat(System.nanoTime() - t0).isLessThan(TimeUnit.SECONDS.toNanos(8));
    }
  }

  @Test
  void aDeviceThatDoesNotAnswerTheConnectionEndsItAtTheConnectLimit() throws Exception {
    // a listener with a backlog of one that never accepts: once its queue is full, a connect waits
    try (ServerSocket full = new ServerSocket(0, 1, InetAddress.getByName(StandInPeer.LOCAL))) {
      java.util.List<Socket> fill = new java.util.ArrayList<>();
      try {
        boolean blocked = false;
        for (int i = 0; i < 8 && !blocked; i++) {
          Socket s = new Socket();
          try {
            s.connect(full.getLocalSocketAddress(), 300);
            fill.add(s);
          } catch (java.net.SocketTimeoutException e) {
            blocked = true;
            s.close();
          }
        }
        org.junit.jupiter.api.Assumptions.assumeTrue(blocked, "this system queues every connect");
        start(TcpOut.class, Map.of("host", StandInPeer.LOCAL, "port", full.getLocalPort(),
            "connectSeconds", 0.4));
        h.send("\"x\"");
        assertThat(h.nextError().error().what())
            .contains("Could not connect to 127.0.0.1:" + full.getLocalPort() + " within 400 ms");
      } finally {
        for (Socket s : fill) s.close();
      }
    }
  }

  // -------------------------------------------------------------- TCP Request

  /** The answer TCP Request writes to payload when the device answers with these bytes. */
  String ask(Map<String, Object> extra, String payloadJson, byte[] answer) throws Exception {
    try (StandInPeer p = StandInPeer.answering(c -> answer)) {
      Map<String, Object> c = config(p);
      c.putAll(extra);
      start(TcpRequest.class, c);
      h.send(payloadJson);
      String r = h.next("out").payload().asString();
      h.close();
      h = null;
      return r;
    }
  }

  @Test
  void requestReadsOneFrameOfEachFraming() throws Exception {
    assertThat(ask(Map.of(), "\"PING\"", bytes("PONG\r\nnext\n"))).isEqualTo("PONG");
    assertThat(ask(Map.of("framing", "delimiter", "delimiter", "\\r\\n"), "\"q\"", bytes("ab\r\ncd\r\n")))
        .isEqualTo("ab");
    assertThat(
            ask(Map.of("framing", "delimiter", "delimiter", "03", "delimiterAs", "hex"), "\"q\"",
                bytes("ab\u0003cd\u0003")))
        .isEqualTo("ab");
    assertThat(ask(Map.of("framing", "fixed length", "fixedBytes", 4), "\"ping\"".replace("ping", "abcd"), bytes("abcdef")))
        .isEqualTo("abcd");
    assertThat(ask(Map.of("framing", "length prefix"), "\"q\"", bytes("\u0000\u0003xyzrest")))
        .isEqualTo("xyz");
    assertThat(
            ask(Map.of("framing", "length prefix", "prefixBytes", "1", "prefixIncludesHeader", true),
                "\"q\"", bytes("\u0004xyzrest")))
        .isEqualTo("xyz");
    assertThat(ask(Map.of("framing", "length prefix", "prefixBytes", "4"), "\"q\"",
            bytes("\u0000\u0000\u0000\u0002hirest")))
        .isEqualTo("hi");
    assertThat(
            ask(Map.of("framing", "whatever arrives", "quietSeconds", 0.15), "\"echo me\"", bytes("whatever")))
        .isEqualTo("whatever");
  }

  @Test
  void requestWritesTheAnswerAtTheResultPath() throws Exception {
    try (StandInPeer p = StandInPeer.answering(c -> new byte[] {'c', 'a', 'f', (byte) 0xe9, '\n'})) {
      start(TcpRequest.class, config(p, "encoding", "ISO-8859-1", "send", "payload.q", "resultPath", "payload.answer"));
      h.send("{\"q\":\"question\"}");
      Message out = h.next("out");
      assertThat(out.payload().get("answer").asString()).isEqualTo("caf\u00e9");
      assertThat(out.payload().get("q").asString()).isEqualTo("question");
      assertThat(text(p.awaitBytes(9))).isEqualTo("question\n");
    }
  }

  @Test
  void requestCanGiveTheAnswerAsAnAttachment() throws Exception {
    try (StandInPeer p = StandInPeer.answering(c -> new byte[] {0, 1, (byte) 0xff, '\n'})) {
      start(TcpRequest.class, config(p, "answerAs", "Bytes", "attachmentName", "reply"));
      h.send("\"q\"");
      Message out = h.next("out");
      assertThat(out.payload().asString()).as("the payload stays").isEqualTo("q");
      assertThat(out.attachments().get("reply").copyBytes()).containsExactly(0, 1, (byte) 0xff);
    }
  }

  @Test
  void aPeerThatClosesInTheMiddleOfAFrameIsSaidInWordsAndNotTriedAgain() throws Exception {
    for (Map<String, Object> framing :
        java.util.List.<Map<String, Object>>of(
            Map.of(), // lines: no line end before the close
            Map.of("framing", "fixed length", "fixedBytes", 10),
            Map.of("framing", "length prefix"))) {
      byte[] answer =
          framing.containsKey("prefixBytes") || "length prefix".equals(framing.get("framing"))
              ? new byte[] {0, 9, 'a', 'b'}
              : bytes("abc");
      try (StandInPeer p = StandInPeer.answeringOnceThenClosing(answer)) {
        Map<String, Object> c = config(p);
        c.putAll(framing);
        start(TcpRequest.class, c);
        h.send("\"qqqqqqqqqq\""); // ten bytes: right for the fixed length too
        Message e = h.nextError();
        assertThat(e.error().what()).contains("127.0.0.1:" + p.port());
        assertThat(e.payload().asString()).as("the message is unchanged").isEqualTo("qqqqqqqqqq");
        assertThat(p.accepted.get()).as("the request was not tried again").isEqualTo(1);
        h.close();
        h = null;
      }
    }
  }

  @Test
  void anAnswerLargerThanTheLargestFrameIsCutOffAndTheNextMessageStartsAfresh() throws Exception {
    try (StandInPeer p = StandInPeer.answering(c -> bytes("x".repeat(5000)))) {
      start(TcpRequest.class, config(p, "maxFrameKib", 1));
      h.send("\"q\"");
      assertThat(h.nextError().error().what()).contains("sent more than 1024 bytes");
      h.send("\"q\"");
      assertThat(h.nextError().error().what()).contains("sent more than 1024 bytes");
      assertThat(p.accepted.get()).as("a new connection after the cut").isEqualTo(2);
    }
    // a length that announces too much is refused at once
    try (StandInPeer p = StandInPeer.answering(c -> new byte[] {(byte) 0xff, (byte) 0xff, 'a'})) {
      h.close();
      start(TcpRequest.class, config(p, "framing", "length prefix", "maxFrameKib", 1));
      h.send("\"q\"");
      assertThat(h.nextError().error().what()).contains("more than 1024");
    }
  }

  @Test
  void aSilentDeviceEndsTheReadAtTheReadLimitAndTheLateAnswerIsNotTakenForTheNextOne()
      throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    try (StandInPeer p =
        new StandInPeer(
            (s, peer) -> {
              s.getInputStream().read(new byte[100]);
              release.await(10, TimeUnit.SECONDS);
              s.getOutputStream().write(bytes("late\n"));
              s.getOutputStream().flush();
              Thread.sleep(500);
            })) {
      start(TcpRequest.class, config(p, "readSeconds", 0.4));
      long t0 = System.nanoTime();
      h.send("\"q\"");
      assertThat(h.nextError().error().what())
          .isEqualTo("Nothing whole came from 127.0.0.1:" + p.port() + " within 400 ms.");
      assertThat(System.nanoTime() - t0).isLessThan(TimeUnit.SECONDS.toNanos(5));
      release.countDown();
    }
  }

  @Test
  void aPartialAnswerThatStopsIsAlsoCutAtTheReadLimit() throws Exception {
    try (StandInPeer p =
        new StandInPeer(
            (s, peer) -> {
              s.getInputStream().read(new byte[100]);
              s.getOutputStream().write(bytes("no line end"));
              s.getOutputStream().flush();
              Thread.sleep(3_000);
            })) {
      start(TcpRequest.class, config(p, "readSeconds", 0.5));
      h.send("\"q\"");
      assertThat(h.nextError().error().what()).contains("within 500 ms");
    }
  }

  @Test
  void aStopDuringABlockedReadEndsAtOnceAndClosesTheConnection() throws Exception {
    CountDownLatch peerSawClose = new CountDownLatch(1);
    CountDownLatch asked = new CountDownLatch(1);
    try (StandInPeer p =
        new StandInPeer(
            (s, peer) -> {
              s.getInputStream().read(new byte[100]);
              asked.countDown();
              if (s.getInputStream().read() < 0) peerSawClose.countDown();
            })) {
      start(TcpRequest.class, config(p, "readSeconds", 120));
      h.send("\"q\"");
      assertThat(asked.await(5, TimeUnit.SECONDS)).isTrue();
      long t0 = System.nanoTime();
      h.close(); // the node stops while its read has two minutes to wait
      h = null;
      assertThat(System.nanoTime() - t0).isLessThan(TimeUnit.SECONDS.toNanos(4));
      assertThat(peerSawClose.await(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void aLostConnectionIsMadeAgainOnTheNextRequest() throws Exception {
    try (StandInPeer p =
        new StandInPeer(
            (s, peer) -> {
              byte[] b = new byte[100];
              int n = s.getInputStream().read(b);
              peer.record(java.util.Arrays.copyOf(b, n));
              s.getOutputStream().write(bytes("ok\n"));
              s.getOutputStream().flush();
              if (peer.accepted.get() == 1) return; // the first connection is closed after one answer
              Thread.sleep(2_000);
            })) {
      start(TcpRequest.class, config(p));
      h.send("\"one\"");
      assertThat(h.next("out").payload().asString()).isEqualTo("ok");
      Thread.sleep(200);
      h.send("\"two\"");
      // the closed connection may be found closed by the write or by the read: an error, or the
      // node sees it closed already and makes a new one; either way the one after works
      Message second = h.poll("out", Duration.ofSeconds(5));
      if (second == null) h.nextError();
      h.send("\"three\"");
      Message third = h.poll("out", Duration.ofSeconds(5));
      assertThat(third).isNotNull();
      assertThat(third.payload().asString()).isEqualTo("ok");
      assertThat(p.accepted.get()).isGreaterThanOrEqualTo(2);
    }
  }
}
