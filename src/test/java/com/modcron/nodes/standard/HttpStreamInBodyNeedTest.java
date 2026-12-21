package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.BodyNeed;
import com.modcron.node.HttpSource;
import org.junit.jupiter.api.Test;

/**
 * HTTP Stream In with 'Body as' other than stream reads the body whole and parses a JSON one as
 * HTTP In does: it tells the listener the same need before the body is read (its parse, for a JSON
 * body of 64 KB or more), so the parse is counted as HTTP In's is.
 */
class HttpStreamInBodyNeedTest {

  static BodyNeed registered(String bodyAs) {
    BodyNeed[] need = new BodyNeed[1];
    boolean[] listened = new boolean[1];
    var host =
        new TestHost<>(
            new HttpStreamIn.Config("/in", "POST", null, 30, null, null, bodyAs, null)) {
          @Override
          public HttpSource http(String listener) {
            return new HttpSource() {
              @Override
              public com.modcron.node.Registration listen(
                  String method, String path, com.modcron.node.HttpHandler handler) {
                return listen(method, path, handler, null, null);
              }

              @Override
              public com.modcron.node.Registration listen(
                  String method,
                  String path,
                  com.modcron.node.HttpHandler handler,
                  BodyNeed bodyNeed,
                  com.modcron.node.HeadCheck check) {
                listened[0] = true;
                need[0] = bodyNeed;
                return () -> {};
              }

              @Override
              public com.modcron.node.Registration listenStreamingBody(
                  String method,
                  String path,
                  com.modcron.node.StreamingHttpHandler handler,
                  com.modcron.node.HeadCheck check) {
                return () -> {};
              }
            };
          }
        };
    new HttpStreamIn().start(host);
    assertThat(listened[0]).as("listened for whole bodies").isTrue();
    return need[0];
  }

  @Test
  void aWholeBodyTellsTheListenerHttpInsNeed() {
    for (String bodyAs : new String[] {null, "message"}) {
      BodyNeed need = registered(bodyAs);
      assertThat(need).as(String.valueOf(bodyAs)).isNotNull();
      long mb = 1L << 20;
      assertThat(need.bytes("application/json", mb)).isEqualTo(HttpIn.bodyNeed("application/json", mb));
      assertThat(need.bytes("application/json", mb)).isPositive();
      assertThat(need.bytes(null, mb)).isEqualTo(HttpIn.bodyNeed(null, mb));
      assertThat(need.bytes("text/csv", mb)).isZero();
      assertThat(need.bytes("application/json", 1000)).isZero();
    }
  }

  /** Working memory that refuses every ask, counting them and the asks that would wait. */
  static final class Refusing implements com.modcron.node.NodeMemory {
    final java.util.List<Long> asked = new java.util.ArrayList<>();
    final java.util.List<java.time.Duration> waited = new java.util.ArrayList<>();

    @Override
    public com.modcron.node.MemoryLease reserve(long bytes) {
      asked.add(bytes);
      throw new com.modcron.node.Overloaded("no room for " + bytes + " bytes now");
    }

    @Override
    public com.modcron.node.MemoryLease reserve(long bytes, java.time.Duration wait) {
      waited.add(wait);
      return reserve(bytes);
    }
  }

  static com.modcron.node.HttpRequest request(String body, boolean withLength) {
    java.util.Map<String, java.util.List<String>> headers =
        withLength
            ? java.util.Map.of("content-length", java.util.List.of(String.valueOf(body.length())))
            : java.util.Map.of();
    return new com.modcron.node.HttpRequest(
        "POST", "/in", java.util.Map.of(), headers, "application/json",
        body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  /**
   * The handler parses a JSON body of 64 KB or more only with HTTP In's reserve: with no room, the
   * caller is answered 503 (try again later) and nothing goes into the flow, as HTTP In does.
   */
  @Test
  void aLargeJsonBodyIsParsedOnlyWithHttpInsReserve() {
    var memory = new Refusing();
    var host =
        new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            return memory;
          }
        };
    var node = new HttpStreamIn();
    node.start(host);
    String body = "[" + "{\"i\":1},".repeat(20_000) + "{\"i\":0}]";
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request(body, true), reply);
    assertThat(memory.asked).as("HTTP In's reserve").containsExactly(Json.treeEstimate(body));
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(host.emitted).isEmpty();
    assertThat(host.held).isEmpty();

    var small = new TestHost.Reply();
    host.httpHandler.handle(request("{\"k\":1}", true), small);
    assertThat(memory.asked).as("a small body asks for nothing").hasSize(1);
    node.stop(host);
  }

  /**
   * A body sent without a Content-Length could not be told before it was read: its parse's memory
   * is asked for without waiting, as HTTP In asks, so the request never holds the listener's room
   * while it waits; with no room the caller is answered 503 at once.
   */
  @Test
  void aChunkedJsonBodyAsksWithoutWaitingAndIsAnswered503AtOnce() {
    var memory = new Refusing();
    var host =
        new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            return memory;
          }
        };
    var node = new HttpStreamIn();
    node.start(host);
    String body = "[" + "{\"i\":1},".repeat(20_000) + "{\"i\":0}]";
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request(body, false), reply);
    assertThat(memory.asked).containsExactly(Json.treeEstimate(body));
    assertThat(memory.waited).as("asked without waiting").isEmpty();
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(host.emitted).isEmpty();
    node.stop(host);
  }

  /**
   * With 'Body as' a whole body, a request the flow can no longer answer is told 503 with
   * Retry-After and our own words, whatever the reason: the reason may hold sizes, a setting or
   * text of a sender, and stays in the node log.
   */
  @Test
  void aWholeBodyRequestRefusedForAnyReasonIsAnswered503InOurOwnWordsWithNoneOfTheReason() {
    var host =
        new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null));
    var node = new HttpStreamIn();
    node.start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{\"k\":1}", true), reply);
    String why =
        "the flow's stream could not be made: 12.0 MiB of the 16.0 MiB the connections may hold"
            + " (setting modcron.connections.memory), file /srv/data/up.bin";
    var answered = host.held.getFirst().caller().gone(why);
    assertThat(answered.status()).isEqualTo(503);
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(reply.answer.headers()).containsEntry("Retry-After", "5");
    String text = new String(reply.answer.body(), java.nio.charset.StandardCharsets.UTF_8);
    assertThat(text).isEqualTo("The server has no room for this request now; try again later.");
    assertThat(host.logLines).anyMatch(l -> l.contains("modcron.connections.memory"));
    node.stop(host);
  }
}
