// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A JSON body that can never fit this server is not told "try again later": HTTP In and HTTP Stream
 * In answer 413 without {@code Retry-After}, WebSocket In closes with 1009 and words that say it can never fit. One that fits when
 * other nodes let go of working memory keeps 503 with {@code Retry-After: 5} and close 1013. The
 * split is {@link Refusal#never}; the real server's words are pinned by {@code RefusalPhraseTest},
 * and 16 MB at 512 MB by {@code TriggerJsonSmallHeapTest}.
 */
class JsonNeverStatusTest {

  /** Working memory that refuses every ask in the words it is given. */
  static NodeMemory refusing(String words) {
    return new NodeMemory() {
      @Override
      public MemoryLease reserve(long bytes) {
        throw new Overloaded(words);
      }

      @Override
      public MemoryLease reserve(long bytes, Duration wait) {
        throw new Overloaded(words);
      }
    };
  }

  /** The words the engine uses for an ask it can never give (see RefusalPhraseTest). */
  static final String EVER_WORDS =
      "A node can ever give one node 400 MB at most, this asks for 700 MB.";

  static final String NOT_NOW_WORDS = "other nodes hold the working memory now";

  private final List<Runnable> stops = new CopyOnWriteArrayList<>();

  @AfterEach
  void stopNodes() {
    stops.forEach(Runnable::run);
  }

  /** One POST of this JSON text to HTTP In ({@code http-in}) or HTTP Stream In, answered. */
  static TestHost.Reply post(String node, NodeMemory memory, String text) {
    var reply = new TestHost.Reply();
    var request = TriggerJsonValueReserveTest.request(text, "application/json", true);
    if (node.equals("http-in")) {
      var host =
          new TestHost<>(new HttpIn.Config("/in", "POST", "accepted", null)) {
            @Override
            public NodeMemory memory() {
              return memory;
            }
          };
      new HttpIn().start(host);
      host.httpHandler.handle(request, reply);
      assertThat(host.emitted).isEmpty();
    } else {
      var host =
          new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null)) {
            @Override
            public NodeMemory memory() {
              return memory;
            }
          };
      var stream = new HttpStreamIn();
      stream.start(host);
      host.httpHandler.handle(request, reply);
      stream.stop(host);
    }
    return reply;
  }

  private static TestHost.Reply httpIn(NodeMemory memory) {
    return post("http-in", memory, TriggerJsonValueReserveTest.RECORDS);
  }

  private static TestHost.Reply httpStreamIn(NodeMemory memory) {
    return post("http-stream-in", memory, TriggerJsonValueReserveTest.RECORDS);
  }

  /** The client of one message sent to WebSocket In (listen mode, closes when busy). */
  static WebSocketBusyTest.Client message(NodeMemory memory, String text) {
    var host =
        new TestHost<>(TriggerJsonValueReserveTest.listen(null, null)) {
          @Override
          public NodeMemory memory() {
            return memory;
          }
        };
    var node = new WebSocketIn();
    node.start(host);
    var client = new WebSocketBusyTest.Client();
    host.wsHandler.text(client, text);
    node.stop(host);
    assertThat(host.emitted).isEmpty();
    return client;
  }

  private WebSocketBusyTest.Client webSocketIn(NodeMemory memory) {
    return message(memory, TriggerJsonValueReserveTest.RECORDS);
  }

  private static void assertNever(TestHost.Reply reply) {
    assertThat(reply.answer.status()).isEqualTo(413);
    assertThat(reply.answer.headers()).doesNotContainKey("Retry-After");
    assertThat(new String(reply.answer.body(), java.nio.charset.StandardCharsets.UTF_8))
        .contains(Refusal.CODE)
        .as("names no limit: it may be the working memory or the inboxes")
        .contains("\"This body can never fit this server. Send a smaller body.\"");
  }

  private static void assertNotNow(TestHost.Reply reply) {
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(reply.answer.headers()).containsEntry("Retry-After", "5");
  }

  @Test
  void httpInAnswers413ForABodyThatCanNeverFitAnd503ForOneThatFitsLater() {
    assertNever(httpIn(refusing(EVER_WORDS)));
    assertNotNow(httpIn(refusing(NOT_NOW_WORDS)));
  }

  /**
   * The inboxes after the node could never take the message, while the parse has no room just now:
   * said as never, or a sender that tries again is refused again, for good.
   */
  @Test
  void webSocketInSaysNeverForAMessageNoInboxCanTakeThoughTheParseIsRefusedForNow() {
    var asked = new java.util.concurrent.atomic.AtomicInteger();
    var host =
        new TestHost<>(TriggerJsonValueReserveTest.listen(null, null)) {
          @Override
          public NodeMemory memory() {
            return refusing(NOT_NOW_WORDS);
          }

          @Override
          public MemoryLease reserveToEmitNewMessageJson(CharSequence json) {
            asked.incrementAndGet();
            throw new Overloaded("too large for all the inboxes", "too large", "send less", true);
          }
        };
    var node = new WebSocketIn();
    node.start(host);
    var client = new WebSocketBusyTest.Client();
    host.wsHandler.text(client, TriggerJsonValueReserveTest.RECORDS);
    node.stop(host);
    assertThat(host.emitted).isEmpty();
    assertThat(client.closeReason).isEqualTo(Refusal.CLOSE_REASON);
    assertThat(client.closeCode).isEqualTo(1009);
    assertThat(asked).hasValue(1);
  }

  /** As for WebSocket In: the inboxes' never is said, whatever working memory is free. */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"true, 413", "false, 503"})
  void httpInAnswersByWhatTheInboxesCouldTakeWhileTheParseHasNoRoom(boolean never, int status) {
    for (boolean withLength : new boolean[] {true, false}) {
      var host =
          new TestHost<>(new HttpIn.Config("/in", "POST", "accepted", null)) {
            @Override
            public NodeMemory memory() {
              return refusing(NOT_NOW_WORDS);
            }

            @Override
            public MemoryLease reserveToEmitNewMessageJson(CharSequence json) {
              if (never)
                throw new Overloaded(
                    "too large for all the inboxes", "too large", "send less", true);
              return memory().reserve(1);
            }

            @Override
            public MemoryLease reserveToEmitNewMessageJson(CharSequence json, Duration wait) {
              return reserveToEmitNewMessageJson(json);
            }
          };
      new HttpIn().start(host);
      var reply = new TestHost.Reply();
      host.httpHandler.handle(
          TriggerJsonValueReserveTest.request(
              TriggerJsonValueReserveTest.RECORDS, "application/json", withLength),
          reply);
      assertThat(reply.answer.status()).as("with a length: " + withLength).isEqualTo(status);
      assertThat(host.emitted).isEmpty();
    }
  }

  /**
   * The node log's line for a never, word for word: the inboxes' says what to do itself; to the
   * working memory's is added what the sender can do about it.
   */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
    "true, true, ''",
    "true, false, ''",
    "false, true, ' A smaller request body asks for less.'",
    "false, false, ' Send the body with a Content-Length to be told before it is sent.'"
  })
  void theNodeLogAddsAHintToTheWorkingMemorysNeverAndNoneToTheInboxes(
      boolean inboxes, boolean withLength, String added) {
    String words =
        inboxes
            ? "h: a message of 259 MB is larger than all the inboxes may hold. Send a smaller one"
            : "h asked for 700 MB, more than this server can ever give one node.";
    var host =
        new TestHost<>(new HttpIn.Config("/in", "POST", "accepted", null)) {
          @Override
          public MemoryLease reserveToEmitNewMessageJson(CharSequence json) {
            throw new Overloaded(words, words, "", true);
          }

          @Override
          public MemoryLease reserveToEmitNewMessageJson(CharSequence json, Duration wait) {
            throw new Overloaded(words, words, "", true);
          }
        };
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(
        TriggerJsonValueReserveTest.request(
            TriggerJsonValueReserveTest.RECORDS, "application/json", withLength),
        reply);
    assertNever(reply);
    assertThat(host.logLines).containsExactly("warn: " + FlowBusy.NEVER_LINE + words + added);
  }

  @Test
  void httpStreamInAnswers413ForABodyThatCanNeverFitAnd503ForOneThatFitsLater() {
    assertNever(httpStreamIn(refusing(EVER_WORDS)));
    assertNotNow(httpStreamIn(refusing(NOT_NOW_WORDS)));
  }

  @Test
  void webSocketInSaysInWordsThatAMessageCanNeverFitAndTheOtherBusyWordsForOneThatFitsLater() {
    var never = webSocketIn(refusing(EVER_WORDS));
    assertThat(never.closeCode).isEqualTo(1009);
    assertThat(never.closeReason).isEqualTo(Refusal.CLOSE_REASON);
    assertThat(Refusal.CLOSE_REASON.getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
        .as("a close reason is at most 123 bytes")
        .isLessThanOrEqualTo(123);
    var later = webSocketIn(refusing(NOT_NOW_WORDS));
    assertThat(later.closeCode).isEqualTo(1013);
    assertThat(later.closeReason).isEqualTo(WebSocketIn.BUSY_CLOSE_REASON);
  }

  @Test
  void webSocketInInReplyModeClosesAMessageThatCanNeverFitWithoutTheBusyFrame() {
    var host =
        new TestHost<>(TriggerJsonValueReserveTest.listen(null, "reply")) {
          @Override
          public NodeMemory memory() {
            return refusing(EVER_WORDS);
          }
        };
    var node = new WebSocketIn();
    node.start(host);
    stops.add(() -> node.stop(host));
    var client = new WebSocketBusyTest.Client();
    host.wsHandler.text(client, TriggerJsonValueReserveTest.RECORDS);
    assertThat(client.closeCode).isEqualTo(1009);
    assertThat(client.closeReason).isEqualTo(Refusal.CLOSE_REASON);
    assertThat(client.sent).isEmpty();
    // not now: the busy frame, the connection stays
    var later =
        new TestHost<>(TriggerJsonValueReserveTest.listen(null, "reply")) {
          @Override
          public NodeMemory memory() {
            return refusing(NOT_NOW_WORDS);
          }
        };
    var other = new WebSocketIn();
    other.start(later);
    stops.add(() -> other.stop(later));
    var c2 = new WebSocketBusyTest.Client();
    later.wsHandler.text(c2, TriggerJsonValueReserveTest.RECORDS);
    assertThat(c2.sent).containsExactly(FlowBusy.text());
    assertThat(c2.closes).isZero();
  }

  @Test
  void webSocketInNeverFitsGoesToTheNodeLogWithTheServersWords() {
    var host =
        new TestHost<>(TriggerJsonValueReserveTest.listen(null, null)) {
          @Override
          public NodeMemory memory() {
            return refusing(EVER_WORDS);
          }
        };
    var node = new WebSocketIn();
    node.start(host);
    stops.add(() -> node.stop(host));
    host.wsHandler.text(new WebSocketBusyTest.Client(), TriggerJsonValueReserveTest.RECORDS);
    assertThat(host.logLines)
        .anyMatch(l -> l.startsWith("warn: ") && l.contains(EVER_WORDS));
  }

  @Test
  void webSocketInConnectModeDropsAMessageThatCanNeverFitAndRaisesTheBusyAlarm() {
    var host =
        new TestHost<>(WebSocketBusyTest.connect()) {
          @Override
          public NodeMemory memory() {
            return refusing(EVER_WORDS);
          }
        };
    host.clock =
        java.time.Clock.fixed(
            java.time.Instant.parse("2026-12-05T12:34:56Z"), java.time.ZoneOffset.UTC);
    var node = new WebSocketIn();
    node.start(host);
    stops.add(() -> node.stop(host));
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    host.wsHandler.opened(conn);
    host.wsHandler.text(conn, TriggerJsonValueReserveTest.RECORDS);
    assertThat(host.emitted).isEmpty();
    assertThat(host.alarm)
        .isEqualTo("the flow has no room: 1 message from the other end dropped since 12:34 UTC");
    assertThat(host.logLines).anyMatch(l -> l.contains(EVER_WORDS));
  }

  @Test
  void aValueLargerThanTheWholeHeapIsNeverWhateverTheWords() {
    assertThat(Refusal.never(new Overloaded(NOT_NOW_WORDS), Runtime.getRuntime().maxMemory() + 1))
        .isTrue();
    assertThat(Refusal.never(new Overloaded(NOT_NOW_WORDS), 1)).isFalse();
    assertThat(Refusal.never(new Overloaded(null), 1)).isFalse();
  }
}
