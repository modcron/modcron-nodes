// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpRequest;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/**
 * HTTP In, HTTP Stream In (a whole body) and WebSocket In ask for the working memory of the value
 * they parse from JSON text they received as Transform's json-parse counts it ({@link
 * Json#treeEstimate}, one shared rule: {@link Json#reserveTree}), not a flat multiple of the text:
 * a list of small records is counted at about 37 times its text, a long text value at about its
 * own size. Nothing is asked for a text under 64 KB or one that is not read as JSON. With no room,
 * HTTP answers 503 and WebSocket In tells the sender as for a flow with no room; nothing goes into the flow.
 */
class TriggerJsonValueReserveTest {

  /** Working memory that records each ask, a grow too (and whether it waits), giving or refusing it. */
  static final class Recording implements NodeMemory {
    record Ask(long bytes, boolean waits) {}

    final List<Ask> asked = new CopyOnWriteArrayList<>();
    final List<Long> open = new CopyOnWriteArrayList<>();
    volatile boolean refuse;

    @Override
    public MemoryLease reserve(long bytes) {
      return take(bytes, false);
    }

    @Override
    public MemoryLease reserve(long bytes, Duration wait) {
      return take(bytes, true);
    }

    private MemoryLease take(long bytes, boolean waits) {
      asked.add(new Ask(bytes, waits));
      if (refuse) throw new Overloaded("no room for " + bytes + " bytes now");
      open.add(bytes);
      return new MemoryLease() {
        boolean closed;
        long held = bytes;

        @Override
        public long bytes() {
          return held;
        }

        @Override
        public void grow(long more) {
          grown(more, false);
        }

        @Override
        public void grow(long more, Duration wait) {
          grown(more, true);
        }

        private void grown(long more, boolean waits) {
          asked.add(new Ask(more, waits));
          if (refuse) throw new Overloaded("no room for " + more + " bytes more now");
          open.remove(Long.valueOf(held));
          held += more;
          open.add(held);
        }

        @Override
        public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
          if (!closed) open.remove(Long.valueOf(held));
          closed = true;
        }
      };
    }
  }

  /** About 100 KB of small records, the shape that ended a server. */
  static final String RECORDS = "[" + "{\"i\":1,\"v\":\"ab\"},".repeat(6_000) + "{\"i\":0}]";

  /** About 100 KB in one text value. */
  static final String LONG_TEXT = "{\"t\":\"" + "x".repeat(100_000) + "\"}";

  static HttpRequest request(String body, String type, boolean withLength) {
    Map<String, List<String>> headers =
        withLength ? Map.of("content-length", List.of(String.valueOf(body.length()))) : Map.of();
    return new HttpRequest(
        "POST", "/in", Map.of(), headers, type, body.getBytes(StandardCharsets.UTF_8));
  }

  static TestHost<HttpIn.Config> httpIn(Recording memory) {
    var host =
        new TestHost<>(new HttpIn.Config("/in", "POST", "accepted", null)) {
          @Override
          public NodeMemory memory() {
            return memory;
          }
        };
    new HttpIn().start(host);
    return host;
  }

  @Test
  void theRuleCountsSmallRecordsFarAboveTwelveTimesAndALongTextAtAboutItsSize() {
    // what the flat rule asked (12 times the text) fell short of the value of small records
    assertThat(Json.treeEstimate(RECORDS)).isGreaterThan(30L * RECORDS.length());
    assertThat(Json.treeEstimate(LONG_TEXT)).isLessThan(2L * LONG_TEXT.length());
  }

  /** A lease the caller holds for the message grows by the value: no second lease is taken. */
  @Test
  void theRuleGrowsALeaseHeldForTheMessageInsteadOfTakingASecond() throws Exception {
    var memory = new Recording();
    long[] grown = {0};
    boolean[] refuse = {false};
    MemoryLease held =
        new MemoryLease() {
          @Override
          public long bytes() {
            return 1000 + grown[0];
          }

          @Override
          public void grow(long more) {
            if (refuse[0]) throw new Overloaded("no room to grow by " + more);
            grown[0] += more;
          }

          @Override
          public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
            throw new UnsupportedOperationException();
          }

          @Override
          public void close() {}
        };
    assertThat(Json.reserveTree(memory, held, RECORDS, true, "hint")).isNull();
    assertThat(grown[0]).isEqualTo(Json.treeEstimate(RECORDS));
    assertThat(Json.reserveTree(memory, held, "{\"k\":1}", true, "hint")).isNull();
    assertThat(grown[0]).as("a small text grows nothing").isEqualTo(Json.treeEstimate(RECORDS));
    assertThat(memory.asked).isEmpty();
    refuse[0] = true;
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> Json.reserveTree(memory, held, RECORDS, true, "A hint."))
        .isInstanceOf(Overloaded.class)
        .hasMessageStartingWith("no room to grow by ")
        .hasMessageEndingWith(" A hint.");
    assertThat(Json.treeNeed("{\"k\":1}")).isZero();
    assertThat(Json.treeNeed(RECORDS)).isEqualTo(Json.treeEstimate(RECORDS));
  }

  @Test
  void httpInAsksForTheValueAsCountedFromTheTextWaitingForRoom() {
    var memory = new Recording();
    var host = httpIn(memory);
    for (String body : new String[] {RECORDS, LONG_TEXT}) {
      memory.asked.clear();
      var reply = new TestHost.Reply();
      host.httpHandler.handle(request(body, "application/json", true), reply);
      // the value, and for the long text what the parser holds while it reads it, in one lease
      assertThat(memory.asked.stream().mapToLong(Recording.Ask::bytes).sum())
          .isEqualTo(Json.treeNeed(body));
      assertThat(memory.asked).allMatch(Recording.Ask::waits);
      assertThat(reply.answer.status()).isEqualTo(202);
      assertThat(memory.open).as("given back once the message is made").isEmpty();
    }
    assertThat(host.emitted).hasSize(2);
  }

  /**
   * Bodies this node does not read, or not to their end, though sent as JSON: only what is read
   * before the parse fails is asked for. The server gives no figure for one cut short (and would ask
   * for a typical value of its length); it counts one with a byte order mark, and one nested deeper
   * than this node reads, as whole values.
   */
  @Test
  void httpInAsksForABodyItDoesNotReadOnlyWhatIsReadOfIt() {
    String cut = RECORDS.substring(0, RECORDS.length() - 1);
    String marked = "\uFEFF" + RECORDS;
    String deep = "[".repeat(Json.MAX_NESTING_DEPTH + 1) + RECORDS + "]".repeat(Json.MAX_NESTING_DEPTH + 1);
    assertThat(com.modcron.node.MemoryEstimate.jsonTree(cut)).isEmpty();
    for (String counted : new String[] {marked, deep})
      assertThat(com.modcron.node.MemoryEstimate.jsonTree(counted).getAsLong())
          .isGreaterThan(Json.treeNeed(counted));
    for (String body : new String[] {cut, marked, deep}) {
      for (boolean withLength : new boolean[] {true, false}) {
        var memory = new Recording();
        var host = httpIn(memory);
        var reply = new TestHost.Reply();
        host.httpHandler.handle(request(body, "application/json", withLength), reply);
        assertThat(memory.asked)
            .containsExactly(new Recording.Ask(Json.treeNeed(body), withLength));
        assertThat(memory.open).isEmpty();
        if (body == deep) {
          assertThat(reply.answer.status()).isEqualTo(400);
          assertThat(host.emitted).isEmpty();
          continue;
        }
        assertThat(reply.answer.status()).isEqualTo(202);
        var message = (com.modcron.node.Message) host.emitted.getFirst()[1];
        assertThat(message.payload().path("body").asString()).as("stays text").isEqualTo(body);
      }
    }
  }

  /** What a long text needs beyond its value is refused: what was given for the value goes back. */
  @Test
  void httpInGivesTheValuesMemoryBackWhenWhatALongTextNeedsBesideItIsRefused() {
    for (boolean withLength : new boolean[] {true, false}) {
      var memory = new Recording();
      var host =
          new TestHost<>(new HttpIn.Config("/in", "POST", "accepted", null)) {
            @Override
            public NodeMemory memory() {
              return memory;
            }

            @Override
            public MemoryLease reserveToEmitNewMessageJson(CharSequence json) {
              return thenRefuse(super.reserveToEmitNewMessageJson(json));
            }

            @Override
            public MemoryLease reserveToEmitNewMessageJson(CharSequence json, Duration wait) {
              return thenRefuse(super.reserveToEmitNewMessageJson(json, wait));
            }

            private MemoryLease thenRefuse(MemoryLease given) {
              memory.refuse = true;
              return given;
            }
          };
      new HttpIn().start(host);
      var reply = new TestHost.Reply();
      host.httpHandler.handle(request(LONG_TEXT, "application/json", withLength), reply);
      assertThat(memory.asked).as("the value, then the rest").hasSize(2);
      assertThat(reply.answer.status()).isEqualTo(503);
      assertThat(memory.open).as("still reserved").isEmpty();
      assertThat(host.emitted).isEmpty();
    }
  }

  /** One wait for both: what a long text needs beside its value waits only for what is left. */
  @Test
  void httpInWaitsForWhatALongTextNeedsOnlyWhatIsLeftOfItsWait() {
    Duration first = Duration.ofMillis(50);
    var memory = new Recording();
    var waits = new CopyOnWriteArrayList<Duration>();
    var host =
        new TestHost<>(new HttpIn.Config("/in", "POST", "accepted", null)) {
          @Override
          public NodeMemory memory() {
            return memory;
          }

          @Override
          public MemoryLease reserveToEmitNewMessageJson(CharSequence json, Duration wait) {
            waits.add(wait);
            long began = System.nanoTime(); // the room comes only after a while
            while (System.nanoTime() - began < first.toNanos()) Thread.onSpinWait();
            MemoryLease given = memory.reserveToEmitJson(json, wait);
            return new MemoryLease() {
              @Override
              public long bytes() {
                return given.bytes();
              }

              @Override
              public void grow(long more) {
                given.grow(more);
              }

              @Override
              public void grow(long more, Duration wait) {
                waits.add(wait);
                given.grow(more, wait);
              }

              @Override
              public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
                return given.attachment(name, type, b);
              }

              @Override
              public void close() {
                given.close();
              }
            };
          }
        };
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request(LONG_TEXT, "application/json", true), reply);
    assertThat(reply.answer.status()).isEqualTo(202);
    assertThat(waits).hasSize(2);
    assertThat(waits.get(0)).isEqualTo(WorkWait.asked);
    assertThat(waits.get(1)).isLessThanOrEqualTo(WorkWait.asked.minus(first));
  }

  @Test
  void httpInAsksWithoutWaitingForABodySentWithoutALength() {
    var memory = new Recording();
    var host = httpIn(memory);
    host.httpHandler.handle(request(RECORDS, null, false), new TestHost.Reply());
    assertThat(memory.asked).containsExactly(new Recording.Ask(Json.treeEstimate(RECORDS), false));
  }

  @Test
  void httpInAsksNothingForASmallBodyOrOneNotReadAsJson() {
    var memory = new Recording();
    var host = httpIn(memory);
    host.httpHandler.handle(request("{\"k\":[1]}", "application/json", true), new TestHost.Reply());
    String csv = "a,b\n".repeat(30_000);
    host.httpHandler.handle(request(csv, "text/csv", true), new TestHost.Reply());
    assertThat(memory.asked).isEmpty();
    assertThat(host.emitted).hasSize(2);
  }

  @Test
  void httpInWithNoRoomForTheValueAnswers503AndSendsNothingIn() {
    var memory = new Recording();
    memory.refuse = true;
    var host = httpIn(memory);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request(RECORDS, "application/json", true), reply);
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(host.emitted).isEmpty();
    assertThat(host.held).isEmpty();
    // the node log has the server's words and what the sender can do
    assertThat(host.logLines)
        .anyMatch(l -> l.contains("no room for") && l.endsWith("A smaller request body asks for less."));
    // a body sent without a Content-Length: asked without waiting, refused with its own hint (a
    // node of its own: the busy line is written once in ten seconds)
    var chunkedHost = httpIn(memory);
    var chunked = new TestHost.Reply();
    chunkedHost.httpHandler.handle(request(RECORDS, null, false), chunked);
    assertThat(memory.asked).last().isEqualTo(new Recording.Ask(Json.treeEstimate(RECORDS), false));
    assertThat(chunked.answer.status()).isEqualTo(503);
    assertThat(chunkedHost.logLines)
        .anyMatch(
            l ->
                l.contains("no room for")
                    && l.endsWith("Send the body with a Content-Length to be told before it is sent."));
    assertThat(chunkedHost.emitted).isEmpty();
  }

  @Test
  void httpStreamInAsksForAWholeBodysValueAsHttpInDoes() {
    var memory = new Recording();
    var host =
        new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null)) {
          @Override
          public NodeMemory memory() {
            return memory;
          }
        };
    var node = new HttpStreamIn();
    node.start(host);
    host.httpHandler.handle(request(RECORDS, "application/json", true), new TestHost.Reply());
    assertThat(memory.asked).containsExactly(new Recording.Ask(Json.treeEstimate(RECORDS), true));
    assertThat(memory.open).isEmpty();
    memory.refuse = true;
    var refused = new TestHost.Reply();
    host.httpHandler.handle(request(RECORDS, "application/json", true), refused);
    assertThat(refused.answer.status()).isEqualTo(503);
    assertThat(host.held).hasSize(1);
    node.stop(host);
  }

  /** The WebSocket In nodes a test started, stopped after it (connect mode keeps a timer). */
  private final List<Runnable> stops = new CopyOnWriteArrayList<>();

  @org.junit.jupiter.api.AfterEach
  void stopNodes() {
    stops.forEach(Runnable::run);
  }

  TestHost<WebSocketIn.Config> webSocketIn(WebSocketIn.Config c, Recording memory) {
    var host =
        new TestHost<>(c) {
          @Override
          public NodeMemory memory() {
            return memory;
          }
        };
    host.clock =
        java.time.Clock.fixed(
            java.time.Instant.parse("2026-12-05T12:34:56Z"), java.time.ZoneOffset.UTC);
    var node = new WebSocketIn();
    node.start(host);
    stops.add(() -> node.stop(host));
    return host;
  }

  static WebSocketIn.Config listen(String textAs, String whenBusy) {
    return new WebSocketIn.Config(
        "listen", "chat", null, null, null, textAs, null, null, null, whenBusy);
  }

  @Test
  void webSocketInAsksForTheValueOfAMessageReadAsJsonWithoutWaiting() {
    for (String textAs : new String[] {null, "auto", "json"}) {
      var memory = new Recording();
      var host = webSocketIn(listen(textAs, null), memory);
      var client = new WebSocketBusyTest.Client();
      host.wsHandler.text(client, RECORDS);
      assertThat(memory.asked)
          .as("Text as " + textAs)
          .containsExactly(new Recording.Ask(Json.treeEstimate(RECORDS), false));
      assertThat(memory.open).isEmpty();
      assertThat(host.emitted).hasSize(1);
      assertThat(client.closes).isZero();
    }
  }

  /**
   * A message with whitespace before or after it that {@link String#strip} takes and JSON does not
   * is read as JSON once stripped, so it is counted as the value too: not as the 64 bytes the count
   * of the text as it came gave up at.
   */
  @Test
  void webSocketInCountsAMessageReadOnceStrippedAsItsValue() {
    for (String textAs : new String[] {null, "json"}) {
      for (String around : JsonEstimateOdditiesTest.STRIPPED_ONLY) {
        var memory = new Recording();
        var host = webSocketIn(listen(textAs, null), memory);
        host.wsHandler.text(new WebSocketBusyTest.Client(), around + RECORDS + around);
        assertThat(memory.asked)
            .as("Text as " + textAs + ", U+%04X around it", (int) around.charAt(0))
            .containsExactly(new Recording.Ask(Json.treeEstimate(RECORDS), false));
        assertThat(host.emitted).hasSize(1);
      }
    }
  }

  @Test
  void webSocketInAsksNothingForAMessageNotReadAsJsonOrSmall() {
    var memory = new Recording();
    var asText = webSocketIn(listen("text", null), memory);
    asText.wsHandler.text(new WebSocketBusyTest.Client(), RECORDS);
    var auto = webSocketIn(listen(null, null), memory);
    auto.wsHandler.text(new WebSocketBusyTest.Client(), "x".repeat(100_000));
    auto.wsHandler.text(new WebSocketBusyTest.Client(), "{\"n\":1}");
    assertThat(memory.asked).isEmpty();
    assertThat(asText.emitted).hasSize(1);
    assertThat(auto.emitted).hasSize(2);
  }

  @Test
  void webSocketInWithNoRoomClosesWith1013ByDefault() {
    var memory = new Recording();
    memory.refuse = true;
    var host = webSocketIn(listen(null, null), memory);
    var client = new WebSocketBusyTest.Client();
    host.wsHandler.text(client, RECORDS);
    assertThat(host.emitted).isEmpty();
    assertThat(client.closeCode).isEqualTo(1013);
    assertThat(client.closeReason).isEqualTo(WebSocketIn.BUSY_CLOSE_REASON);
    assertThat(host.logLines)
        .anyMatch(
            l -> l.startsWith("warn: ") && l.contains("no room for") && l.endsWith(WebSocketIn.TREE_HINT));
  }

  @Test
  void webSocketInWithNoRoomRepliesInReplyModeAndTakesTheNextMessage() {
    var memory = new Recording();
    memory.refuse = true;
    var host = webSocketIn(listen(null, "reply"), memory);
    var client = new WebSocketBusyTest.Client();
    host.wsHandler.text(client, RECORDS);
    assertThat(client.sent).containsExactly(FlowBusy.text());
    assertThat(client.closes).isZero();
    assertThat(host.emitted).isEmpty();
    memory.refuse = false;
    host.wsHandler.text(client, RECORDS);
    assertThat(host.emitted).hasSize(1);
  }

  @Test
  void webSocketInConnectModeWithNoRoomRaisesTheBusyAlarm() {
    var memory = new Recording();
    memory.refuse = true;
    var host = webSocketIn(WebSocketBusyTest.connect(), memory);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    host.wsHandler.opened(conn);
    host.wsHandler.text(conn, RECORDS);
    assertThat(host.emitted).isEmpty();
    assertThat(host.alarm)
        .isEqualTo("the flow has no room: 1 message from the other end dropped since 12:34 UTC");
  }

  /**
   * One long text: the shared rule also counts what the parser holds while it reads it (its pieces
   * and the builder it joins them in), so HTTP In, HTTP Stream In, WebSocket In and MQTT In all
   * ask for it.
   */
  @org.junit.jupiter.api.Test
  void aLongTextAlsoAsksForWhatTheParserHoldsWhileItReadsIt() {
    String text = "{\"d\":\"" + "x".repeat(300_000) + "\"}";
    Json.Estimate e = Json.estimate(text);
    assertThat(Json.treeNeed(text)).isEqualTo(e.tree() + Json.parseTransient(e));
    assertThat(Json.parseTransient(e)).isEqualTo(3 * e.longestText());
  }
}
