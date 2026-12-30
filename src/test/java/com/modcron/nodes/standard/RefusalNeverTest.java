// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpRequest;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A server whose Node API says "never" through {@code Overloaded.never()} is believed even when its
 * words lack the phrase the older servers used; a server that has no such method is read as before.
 */
class RefusalNeverTest {

  /** The new engine's refusal of a message too large for all inboxes: "never", and new words. */
  public static class TooLargeForAnyInbox extends Overloaded {
    TooLargeForAnyInbox() {
      super("The message is more than all the inboxes may hold. It can never be taken: send a smaller one");
    }

    public boolean never() {
      return true;
    }
  }

  /** A refusal of a server that has no {@code never()}: only its words and the heap tell. */
  static class NoNeverMethod extends RuntimeException {}

  private static final String PLAIN = "the inbox of a node is full for now";

  @Test
  void theEnginesNeverIsBelievedWithoutThePhrase() {
    var e = new TooLargeForAnyInbox();
    assertThat(e.getMessage()).doesNotContain(Refusal.EVER);
    assertThat(Refusal.never(e, 1)).isTrue();
    assertThat(Refusal.never(new Overloaded(PLAIN), 1)).isFalse();
  }

  @Test
  void aServerWithoutNeverIsReadByThePhraseAndTheHeap() {
    var old = Refusal.reader(NoNeverMethod.class);
    assertThat(old.test(new TooLargeForAnyInbox())).isFalse(); // not an instance: not known
    assertThat(Refusal.never(new TooLargeForAnyInbox(), 1, old)).isFalse(); // words lack the phrase
    assertThat(Refusal.never(new Overloaded("more than " + Refusal.EVER), 1, old)).isTrue();
    assertThat(Refusal.never(new Overloaded(PLAIN), Long.MAX_VALUE, old)).isTrue();
    assertThat(Refusal.never(new Overloaded(PLAIN), 1, old)).isFalse();
  }

  @Test
  void aNeverThatFailsIsNotKnown() {
    var throwing =
        Refusal.reader(Throws.class);
    assertThat(throwing.test(new Throws())).isFalse();
  }

  /** Its {@code never()} fails. */
  public static class Throws extends Overloaded {
    Throws() {
      super(PLAIN);
    }

    public boolean never() {
      throw new IllegalStateException("no");
    }
  }

  @Test
  void httpInAnswers413WithItsOwnWordsAndTheEnginesWordsOnlyInTheLog() {
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    host.emitRefusal = new TooLargeForAnyInbox();
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(
        new HttpRequest("POST", "/r", Map.of(), Map.of(), "text/plain", "x".getBytes()), reply);
    assertNever(reply.answer);
    assertThat(host.logLines).singleElement().asString().contains("send a smaller one");
  }

  @Test
  void httpInStillAnswers503ForAnOrdinaryRefusal() {
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    host.emitRefusal = new Overloaded(PLAIN);
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(
        new HttpRequest("POST", "/r", Map.of(), Map.of(), "text/plain", "x".getBytes()), reply);
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(reply.answer.headers()).containsEntry("Retry-After", "5");
  }

  @Test
  void webSocketInClosesWith1009AndTheNeverWords() {
    var h = WebSocketBusyTest.busyHost(WebSocketBusyTest.listen("reply"));
    h.emitRefusal = new TooLargeForAnyInbox();
    new WebSocketIn().start(h);
    var client = new WebSocketBusyTest.Client();
    h.wsHandler.text(client, "plain text");
    assertThat(client.closeCode).isEqualTo(1009);
    assertThat(client.closeReason).isEqualTo(Refusal.CLOSE_REASON);
    assertThat(client.sent).isEmpty();
  }

  @Test
  void mqttInSaysACanNeverBeTakenMessageIsNotJustBusy() {
    var h = MqttBusyTest.host();
    h.emitRefusal = new TooLargeForAnyInbox();
    new MqttIn().receive(h, null, MqttBusyTest.msg());
    assertThat(h.alarm)
        .isEqualTo("See the node log for what to change: 1 message on plant/# can never be taken and was dropped since 12:34 UTC");
  }

  static void assertNever(com.modcron.node.HttpReply answer) {
    assertThat(answer.status()).isEqualTo(413);
    assertThat(answer.headers()).doesNotContainKey("Retry-After");
    String body = new String(answer.body(), StandardCharsets.UTF_8);
    assertThat(body).contains("\"code\":\"can-never-fit\"").doesNotContain("inbox", "smaller one");
  }

  /** HTTP Stream In with 'Body as' set to 'stream': the opening emit is refused. */
  private static TestHost.Reply streamedBody(RuntimeException refusal) {
    var host =
        new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, "stream", null));
    host.emitRefusal = refusal;
    var node = new HttpStreamIn();
    node.start(host);
    var reply = new TestHost.Reply();
    host.streamingHandler.handle(
        new HttpRequest("POST", "/in", Map.of(), Map.of(), "text/plain", new byte[0]),
        new java.io.ByteArrayInputStream("x".getBytes()),
        reply);
    node.stop(host);
    assertThat(host.held).isEmpty();
    return reply;
  }

  @Test
  void httpStreamInWithAStreamedBodyAnswers413ForANeverAnd503ForAnOrdinaryRefusal() {
    assertNever(streamedBody(new TooLargeForAnyInbox()).answer);
    var busy = streamedBody(new Overloaded(PLAIN)).answer;
    assertThat(busy.status()).isEqualTo(503);
    assertThat(busy.headers()).containsEntry("Retry-After", "5");
  }
}
