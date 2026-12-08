// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * TCP In on a socket the harness binds on this machine: every framing, frames split across reads,
 * what a message carries, the connections it reports, and what happens when a node stops while
 * connections are open or a sender goes past a limit.
 */
class TcpInTest {
  static final Duration WAIT = Duration.ofSeconds(5);

  NodeHarness h;
  final List<Socket> sockets = new ArrayList<>();

  @AfterEach
  void stop() throws IOException {
    for (Socket s : sockets) s.close();
    if (h != null) h.close();
    h = null;
  }

  NodeHarness start(Object... more) {
    Map<String, Object> c = new LinkedHashMap<>();
    c.put("socket", "feed");
    for (int i = 0; i < more.length; i += 2) c.put((String) more[i], more[i + 1]);
    h = NodeHarness.of(TcpIn.class).socket("feed", "tcp").config(c).start();
    return h;
  }

  Socket connect() throws IOException {
    Socket s = new Socket(InetAddress.getByName("127.0.0.1"), h.socketPort("feed"));
    s.setSoTimeout(5_000);
    sockets.add(s);
    return s;
  }

  static void write(Socket s, String text) throws IOException {
    write(s, text.getBytes(StandardCharsets.UTF_8));
  }

  static void write(Socket s, byte[] bytes) throws IOException {
    s.getOutputStream().write(bytes);
    s.getOutputStream().flush();
  }

  String next() {
    return h.next("out", WAIT).payload().get("payload").asString();
  }

  // ------------------------------------------------------------ the message

  @Test
  void aFrameIsOneMessageWithItsSenderItsConnectionAndItsNumber() throws Exception {
    start();
    Socket s = connect();
    write(s, "hello\n");
    Message m = h.next("out", WAIT);
    var p = m.payload();
    assertThat(p.get("payload").asString()).isEqualTo("hello");
    assertThat(p.get("peer").get("address").asString()).isEqualTo("127.0.0.1");
    assertThat(p.get("peer").get("port").asInt()).isEqualTo(s.getLocalPort());
    assertThat(p.get("connection").asString()).isNotBlank();
    assertThat(p.get("sequence").asLong()).isEqualTo(1);
    assertThat(m.tags()).containsExactly("tcp-in");
    assertThat(m.attachments()).isEmpty();
  }

  @Test
  void eachConnectionHasItsOwnIdAndCountsItsFramesFromOne() throws Exception {
    start();
    Socket a = connect();
    Socket b = connect();
    write(a, "a1\na2\n");
    write(b, "b1\n");
    List<Message> got = new ArrayList<>();
    for (int i = 0; i < 3; i++) got.add(h.next("out", WAIT));
    Map<String, List<Message>> byText = new LinkedHashMap<>();
    for (Message m : got)
      byText.computeIfAbsent(m.payload().get("payload").asString(), k -> new ArrayList<>()).add(m);
    var a1 = byText.get("a1").get(0).payload();
    var a2 = byText.get("a2").get(0).payload();
    var b1 = byText.get("b1").get(0).payload();
    assertThat(a1.get("connection").asString()).isEqualTo(a2.get("connection").asString());
    assertThat(a1.get("connection").asString()).isNotEqualTo(b1.get("connection").asString());
    assertThat(a1.get("sequence").asLong()).isEqualTo(1);
    assertThat(a2.get("sequence").asLong()).isEqualTo(2);
    assertThat(b1.get("sequence").asLong()).isEqualTo(1);
  }

  @Test
  void asBytesGivesTheFrameAsAnAttachmentAndItsSizeInThePayload() throws Exception {
    start("asBytes", true, "framing", "fixed length", "fixedBytes", 4);
    write(connect(), new byte[] {(byte) 0xff, 0, 10, (byte) 0x80});
    Message m = h.next("out", WAIT);
    assertThat(m.payload().has("payload")).isFalse();
    assertThat(m.payload().get("size").asInt()).isEqualTo(4);
    assertThat(m.attachments().get("payload").copyBytes())
        .containsExactly((byte) 0xff, 0, 10, (byte) 0x80);
  }

  @Test
  void textIsDecodedInTheChosenEncodingAndBadBytesAreReplacedAndLogged() throws Exception {
    start("encoding", "ISO-8859-1");
    Socket s = connect();
    write(s, new byte[] {'c', 'a', 'f', (byte) 0xe9, '\n'});
    assertThat(next()).isEqualTo("caf\u00e9");
    h.close();
    h = null;
    start(); // UTF-8
    write(connect(), new byte[] {'a', (byte) 0xff, 'b', '\n'});
    assertThat(next()).isEqualTo("a\uFFFDb");
    assertThat(h.log()).anyMatch(l -> l.contains("not valid in UTF-8") && l.contains("127.0.0.1"));
  }

  // ---------------------------------------------------------------- framing

  @Test
  void linesEndInLfOrCrLf() throws Exception {
    start();
    write(connect(), "one\ntwo\r\nthree\n");
    assertThat(next()).isEqualTo("one");
    assertThat(next()).isEqualTo("two");
    assertThat(next()).isEqualTo("three");
  }

  @Test
  void delimiterAsTextAndAsHex() throws Exception {
    start("framing", "delimiter", "delimiter", ";\\r\\n");
    write(connect(), "a;\r\nb;\r\n");
    assertThat(next()).isEqualTo("a");
    assertThat(next()).isEqualTo("b");
    h.close();
    h = null;
    start("framing", "delimiter", "delimiter", "03", "delimiterAs", "hex");
    write(connect(), "x\u0003y\u0003");
    assertThat(next()).isEqualTo("x");
    assertThat(next()).isEqualTo("y");
  }

  @Test
  void fixedLengthFramesAreCutEveryNBytes() throws Exception {
    start("framing", "fixed length", "fixedBytes", 3);
    write(connect(), "abcdefg");
    assertThat(next()).isEqualTo("abc");
    assertThat(next()).isEqualTo("def");
    h.expectNothing(Duration.ofMillis(300)); // "g" is not a whole frame
  }

  @Test
  void lengthPrefixFramesAreTheBodyWithoutTheLength() throws Exception {
    start("framing", "length prefix"); // 2 bytes, big-endian, not counting itself
    write(connect(), new byte[] {0, 5, 'h', 'e', 'l', 'l', 'o', 0, 2, 'o', 'k'});
    assertThat(next()).isEqualTo("hello");
    assertThat(next()).isEqualTo("ok");
  }

  @Test
  void lengthPrefixThatCountsItself() throws Exception {
    start("framing", "length prefix", "prefixBytes", "1", "prefixIncludesHeader", true);
    write(connect(), new byte[] {6, 'h', 'e', 'l', 'l', 'o'});
    assertThat(next()).isEqualTo("hello");
  }

  @Test
  void whateverArrivesIsOneFramePerBurst() throws Exception {
    start("framing", "whatever arrives", "quietSeconds", 0.2);
    Socket s = connect();
    write(s, "burst one");
    assertThat(next()).isEqualTo("burst one");
    write(s, "burst two");
    assertThat(next()).isEqualTo("burst two");
  }

  @Test
  void aFrameSplitAcrossReadsIsOneMessage() throws Exception {
    start();
    Socket s = connect();
    write(s, "spl");
    Thread.sleep(150);
    write(s, "it fr");
    Thread.sleep(150);
    write(s, "ame\nnext\n");
    assertThat(next()).isEqualTo("split frame");
    assertThat(next()).isEqualTo("next");
    h.close();
    h = null;

    start("framing", "length prefix");
    s = connect();
    write(s, new byte[] {0}); // half of the length
    Thread.sleep(150);
    write(s, new byte[] {4, 'a', 'b'}); // the rest of the length and half the body
    Thread.sleep(150);
    write(s, new byte[] {'c', 'd'});
    assertThat(next()).isEqualTo("abcd");
  }

  // ------------------------------------------------------------ connections

  @Test
  void connectionsAreReportedOnTheirOwnOutputsOnlyWhenAskedFor() throws Exception {
    start();
    assertThat(h.outputNames()).containsExactly("out");
    h.close();
    h = null;

    start("reportConnections", true);
    assertThat(h.outputNames()).containsExactlyInAnyOrder("out", "opened", "closed");
    Socket s = connect();
    Message opened = h.next("opened", WAIT);
    assertThat(opened.payload().get("event").asString()).isEqualTo("opened");
    assertThat(opened.payload().get("peer").get("port").asInt()).isEqualTo(s.getLocalPort());
    write(s, "x\n");
    Message frame = h.next("out", WAIT);
    assertThat(frame.payload().get("connection").asString())
        .isEqualTo(opened.payload().get("connection").asString());
    s.close();
    Message closed = h.next("closed", WAIT);
    assertThat(closed.payload().get("event").asString()).isEqualTo("closed");
    assertThat(closed.payload().get("connection").asString())
        .isEqualTo(opened.payload().get("connection").asString());
    assertThat(opened.tags()).containsExactly("tcp-in");
  }

  @Test
  void aStopClosesTheOpenConnectionsAtOnce() throws Exception {
    start();
    Socket s = connect();
    write(s, "hi\n");
    assertThat(next()).isEqualTo("hi");
    long t0 = System.nanoTime();
    h.disable();
    assertThat(s.getInputStream().read()).isEqualTo(-1);
    assertThat(Duration.ofNanos(System.nanoTime() - t0)).isLessThan(Duration.ofSeconds(3));
    h.enable();
    Socket again = connect();
    write(again, "back\n");
    assertThat(next()).isEqualTo("back");
  }

  // ------------------------------------------------------------------ limits

  /** Limit test: the node's default of 16 connections; the 17th is closed at once. */
  @Test
  void limitTestAConnectionPastTheNodesMaxConnectionsIsClosedAtOnce() throws Exception {
    start();
    List<Socket> held = new ArrayList<>();
    for (int i = 0; i < 16; i++) held.add(connect());
    Socket extra = connect();
    assertThat(extra.getInputStream().read()).isEqualTo(-1);
    // one of the 16 still works
    write(held.get(15), "still\n");
    assertThat(next()).isEqualTo("still");
  }

  /** Limit test: Max connections tightens to 2; the third is closed at once. */
  @Test
  void limitTestMaxConnectionsSetOnTheNodeTightensTheSockets() throws Exception {
    start("maxConnections", 2);
    Socket one = connect();
    connect();
    Socket extra = connect();
    assertThat(extra.getInputStream().read()).isEqualTo(-1);
    write(one, "ok\n");
    assertThat(next()).isEqualTo("ok");
  }

  /** The node cannot ask for more than its socket allows: the start fails in words. */
  @Test
  void limitTestMoreConnectionsThanTheSocketAllowsStopsTheStartInWords() {
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> start("maxConnections", 101))
        .hasMessageContaining("101")
        .hasMessageContaining("allows (100)");
  }

  /** The node cannot ask for a larger frame than its socket allows. */
  @Test
  void limitTestAFrameLimitAboveTheSocketsStopsTheStartInWords() {
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> start("maxFrameKib", 128))
        .hasMessageContaining("131072")
        .hasMessageContaining("allows (65536)");
  }

  /** Limit test: a frame past 64 KiB (the default) cuts the sender off, and no message is made. */
  @Test
  void limitTestAFrameLargerThanTheDefaultCutsTheConnection() throws Exception {
    start();
    assertCutOff(connect(), 64 * 1024 + 16);
    h.expectNothing(Duration.ofMillis(200));
  }

  /** Limit test: Max frame size 1 KiB tightens: a frame of 2 KiB cuts the sender off. */
  @Test
  void limitTestMaxFrameSizeSetOnTheNodeTightensTheSockets() throws Exception {
    start("maxFrameKib", 1);
    Socket small = connect();
    write(small, "small\n");
    assertThat(next()).isEqualTo("small");
    assertCutOff(connect(), 2048);
    h.expectNothing(Duration.ofMillis(200));
  }

  /** Limit test: a frame of exactly 64 KiB (the default) is still taken. */
  @Test
  void limitTestAFrameOfExactlyTheDefaultIsTaken() throws Exception {
    start();
    Socket s = connect();
    byte[] big = new byte[64 * 1024 + 1];
    java.util.Arrays.fill(big, (byte) 'x');
    big[big.length - 1] = '\n';
    write(s, big);
    assertThat(next()).hasSize(64 * 1024);
  }

  /** Idle close: a connection silent for the time set is closed; one that talks is not. */
  @Test
  void limitTestASilentConnectionIsClosedWhenIdleCloseIsUp() throws Exception {
    start("idleCloseMinutes", 0.01); // 0.6 s
    Socket silent = connect();
    Socket talker = connect();
    long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    int r = -2;
    while (System.nanoTime() < end && r == -2) {
      write(talker, "hi\n");
      try {
        silent.setSoTimeout(200);
        r = silent.getInputStream().read();
      } catch (SocketTimeoutException e) {
        r = -2;
      } catch (java.net.SocketException reset) {
        r = -1;
      }
    }
    assertThat(r).as("the silent connection was closed").isEqualTo(-1);
    write(talker, "still here\n");
    List<String> got = new ArrayList<>();
    for (int i = 0; i < 50 && !got.contains("still here"); i++) got.add(next());
    assertThat(got).contains("still here");
  }

  /** Idle close 0 never closes a silent connection. */
  @Test
  void idleCloseZeroNeverClosesASilentConnection() throws Exception {
    start("idleCloseMinutes", 0);
    Socket silent = connect();
    silent.setSoTimeout(1_000);
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> silent.getInputStream().read())
        .isInstanceOf(SocketTimeoutException.class);
  }

  private static void assertCutOff(Socket s, int bytes) throws Exception {
    byte[] big = new byte[bytes];
    java.util.Arrays.fill(big, (byte) 'x');
    try {
      write(s, big);
    } catch (IOException peerClosedEarly) {
      // the cut-off may come before all of it is written
    }
    int r;
    try {
      r = s.getInputStream().read();
    } catch (java.net.SocketException reset) {
      r = -1;
    } catch (SocketTimeoutException e) {
      r = -2;
    }
    assertThat(r).isEqualTo(-1);
  }

  // ------------------------------------------------------------- validation

  /** The Socket field says tcp: the draft check refuses a UDP socket, in words. */
  @Test
  void aUdpSocketIsRefusedByTheDraftCheck() {
    org.assertj.core.api.Assertions.assertThatThrownBy(() ->
            h =
                NodeHarness.of(TcpIn.class)
                    .socket("feed", "udp")
                    .config(Map.of("socket", "feed"))
                    .start())
        .hasMessageContaining("feed")
        .hasMessageContaining("UDP");
  }

  @Test
  void theSettingsAreCheckedBeforeTheDeploy() {
    var ok =
        new TcpIn.Config(
            "feed", null, null, null, null, null, null, null, null, null, null, null, null, null);
    assertThat(new TcpIn().validate(ok, null)).isEmpty();
    assertThat(
            new TcpIn()
                .validate(
                    new TcpIn.Config(
                        " ", null, null, null, null, null, null, null, null, null, null, null, null,
                        null),
                    null))
        .extracting(p -> p.field())
        .containsExactly("socket");
    assertThat(
            new TcpIn()
                .validate(
                    new TcpIn.Config(
                        "feed",
                        "fixed length",
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null),
                    null))
        .extracting(p -> p.field())
        .containsExactly("fixedBytes");
    assertThat(
            new TcpIn()
                .validate(
                    new TcpIn.Config(
                        "feed",
                        "fixed length",
                        null,
                        null,
                        2 * 1024 * 1024,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null),
                    null))
        .extracting(p -> p.field())
        .containsExactly("fixedBytes");
    assertThat(
            new TcpIn()
                .validate(
                    new TcpIn.Config(
                        "feed",
                        "delimiter",
                        "",
                        null,
                        null,
                        null,
                        null,
                        null,
                        "latin9",
                        null,
                        null,
                        null,
                        null,
                        null),
                    null))
        .extracting(p -> p.field())
        .containsExactlyInAnyOrder("delimiter", "encoding");
  }
}
