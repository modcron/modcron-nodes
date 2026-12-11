// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Configs;
import com.modcron.node.HeldCaller;
import com.modcron.node.HeldCaller.Answered;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.PendingReply;
import com.modcron.node.Problem;
import com.modcron.node.Severity;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** HTTP In with Reply "connector": the request is held for the engine, which calls the caller. */
class HttpInReplyConnectorTest {

  static HttpRequest request(String body) {
    return new HttpRequest(
        "POST",
        "/orders",
        Map.of(),
        Map.of(),
        "application/json",
        body.getBytes(StandardCharsets.UTF_8));
  }

  static TestHost<HttpIn.Config> started(String reply, Integer seconds) {
    var host = new TestHost<>(new HttpIn.Config("/orders", "POST", reply, seconds));
    new HttpIn().start(host);
    return host;
  }

  static String text(HttpReply r) {
    return new String(r.body(), StandardCharsets.UTF_8);
  }

  // ---- saved nodes keep their behaviour (a round trip as rc1 saved it)

  @Test
  void aSavedNodeWithNoReplyModeBehavesAsBefore() throws Exception {
    // as saved by rc1: no "reply" and no "waitSeconds" in the config
    var config = Configs.build(HttpIn.Config.class, Map.of("path", "/orders"));
    assertThat(config.reply()).isEqualTo("accepted");
    var host = new TestHost<>(config);
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{\"k\":1}"), reply);
    assertThat(reply.answer.status()).isEqualTo(202);
    assertThat(text(reply.answer)).isEqualTo("{\"accepted\":true}");
    assertThat(host.emitted).hasSize(1);
    assertThat(host.held).isEmpty();
    assertThat(((TestMessage) host.emitted.getFirst()[1]).replyHandle()).isNull();
    assertThat(new HttpIn().validate(config, TestHost.draft(false, false, Set.of()))).isEmpty();
  }

  @Test
  void aSavedWaitNodeStillWaitsForAnHttpResponse() throws Exception {
    var config =
        Configs.build(
            HttpIn.Config.class, Map.of("path", "/orders", "reply", "wait", "waitSeconds", 30));
    var host = new TestHost<>(config);
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    assertThat(reply.answer).isNull();
    assertThat(host.held).isEmpty(); // the node's own timer, as before
    Message sent = (Message) host.emitted.getFirst()[1];
    var response = new HttpResponse();
    response.onMessage(sent, new TestHost<>(new HttpResponse.Config(200, null, "ok")));
    assertThat(reply.answer.status()).isEqualTo(200);
  }

  @Test
  void onlyNewNodesAreGivenTheConnector() throws Exception {
    var reply =
        HttpIn.Config.class.getRecordComponents()[2].getAnnotation(com.modcron.node.Field.class);
    assertThat(reply.defaultValue()).isEqualTo("\"accepted\"");
    assertThat(reply.newNodeValue()).isEqualTo("\"connector\"");
    assertThat(reply.options()).containsExactly("accepted", "wait", "connector");
  }

  // ---- the connector

  @Test
  void connectorHoldsTheRequestForTheEngineWithTheWaitTimeAndNoTimerOfItsOwn() {
    var host = started("connector", 12);
    int queued = HttpIn.queuedTimeouts();
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{\"k\":1}"), reply);
    assertThat(reply.answer).isNull(); // held: nothing is written yet
    assertThat(host.emitted).isEmpty();
    assertThat(host.held).hasSize(1);
    var held = host.held.getFirst();
    assertThat(held.output()).isEqualTo("out");
    assertThat(held.deadline()).isEqualTo(Duration.ofSeconds(12));
    assertThat(held.request().payload().get("body").get("k").asInt()).isEqualTo(1);
    assertThat(HttpIn.queuedTimeouts()).isEqualTo(queued); // no 504 task of the node's own
  }

  @Test
  void connectorWaitsThirtySecondsWithoutAWaitTime() {
    var host = started("connector", null);
    host.httpHandler.handle(request("{}"), new TestHost.Reply());
    assertThat(host.held.getFirst().deadline()).isEqualTo(Duration.ofSeconds(30));
  }

  @Test
  void theHeldMessageKeepsTheReplyHandleSoAnHttpResponseStillWorks() throws Exception {
    var host = started("connector", 30);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    Message sent = host.held.getFirst().request();
    new HttpResponse().onMessage(sent, new TestHost<>(new HttpResponse.Config(201, null, "made")));
    assertThat(reply.answer.status()).isEqualTo(201);
    // the reply connector then finds the caller answered
    assertThat(host.held.getFirst().caller().answer(sent)).isEqualTo(Answered.earlier());
  }

  @Test
  void answerMapsThePayloadAsHttpResponseDoes() throws Exception {
    var host = started("connector", 30);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    Message flow = TestMessage.of("{\"a\":[1,2],\"name\":\"Ada\"}");
    Answered answered = host.held.getFirst().caller().answer(flow);
    assertThat(reply.answer.status()).isEqualTo(200);
    assertThat(text(reply.answer)).isEqualTo("{\"a\":[1,2],\"name\":\"Ada\"}");
    assertThat(reply.answer.headers()).containsEntry("Content-Type", "application/json");
    assertThat(answered).isEqualTo(new Answered(200, text(reply.answer).length()));

    // the same mapping, from one helper, for both nodes: HTTP Response at its defaults
    for (String payload :
        List.of(
            "{\"a\":1}", "\"plain text\"", "\"  [1]\"", "\"\"", "null", "12", "[true]", "\"é€\"")) {
      Message m = TestMessage.of(payload);
      var viaResponse = new TestHost.Reply();
      new HttpResponse()
          .onMessage(
              m.withReplyHandle(viaResponse),
              new TestHost<>(new HttpResponse.Config(null, null, null)));
      assertThat(HttpReplies.fromPayload(m).reply()).as(payload).isEqualTo(viaResponse.answer);
    }
  }

  @Test
  void aPlainTextPayloadIsAnsweredAsPlainText() throws Exception {
    var host = started("connector", 30);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    Answered a = host.held.getFirst().caller().answer(TestMessage.of("\"hello é\""));
    assertThat(text(reply.answer)).isEqualTo("hello é");
    assertThat(reply.answer.headers().get("Content-Type")).startsWith("text/plain");
    assertThat(a.bytes()).isEqualTo("hello é".getBytes(StandardCharsets.UTF_8).length);
  }

  @Test
  void aTimeoutAnswers504InWords() {
    var host = started("connector", 1);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    Answered a = host.held.getFirst().caller().timedOut();
    assertThat(reply.answer.status()).isEqualTo(504);
    assertThat(text(reply.answer)).isEqualTo("No answer from the flow in time.");
    assertThat(a.status()).isEqualTo(504);
    assertThat(a.answeredEarlier()).isFalse();
  }

  @Test
  void aCallerThatIsGoneAnswers503InWords() {
    var host = started("connector", 30);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    Answered a = host.held.getFirst().caller().gone("the node was removed");
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(text(reply.answer)).startsWith("The flow can no longer answer this request");
    assertThat(text(reply.answer)).doesNotContain("removed"); // the endpoint may be public
    assertThat(a.status()).isEqualTo(503);
    assertThat(host.logLines).anyMatch(l -> l.contains("the node was removed"));
  }

  @Test
  void aTimeoutOrAGoneAfterAnHttpResponseAnsweredIsAnsweredEarlier() {
    var host = started("connector", 30);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    reply.send(HttpReply.text(200, "first"));
    HeldCaller caller = host.held.getFirst().caller();
    assertThat(caller.timedOut()).isEqualTo(Answered.earlier());
    assertThat(caller.gone("stopping")).isEqualTo(Answered.earlier());
    assertThat(text(reply.answer)).isEqualTo("first");
  }

  @Test
  void theFirstAnswerWinsWhicheverComesFirst() throws Exception {
    // the connector first: an HTTP Response after it is refused in words
    var host = started("connector", 30);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    Message sent = host.held.getFirst().request();
    host.held.getFirst().caller().answer(TestMessage.of("{\"from\":\"connector\"}"));
    assertThatThrownBy(() ->
            new HttpResponse()
                .onMessage(sent, new TestHost<>(new HttpResponse.Config(200, null, "late"))))
        .isInstanceOf(NodeError.class);
    assertThat(text(reply.answer)).contains("connector");

    // an HTTP Response first: the connector reports the earlier answer and writes nothing
    var other = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), other);
    var held = host.held.get(1);
    new HttpResponse()
        .onMessage(held.request(), new TestHost<>(new HttpResponse.Config(202, null, "resp")));
    assertThat(held.caller().answer(TestMessage.of("{\"from\":\"connector\"}")))
        .isEqualTo(Answered.earlier());
    assertThat(other.answer.status()).isEqualTo(202);
    assertThat(text(other.answer)).isEqualTo("resp");
  }

  @Test
  void aRefusedOrDisabledEmitIsAnsweredAsInOtherModes() {
    var host = started("connector", 30);
    host.disabled = true;
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(host.held).isEmpty();

    var busy = started("connector", 30);
    busy.emitRefusal = new com.modcron.node.Overloaded("the inbox of 'x' is closed");
    var r2 = new TestHost.Reply();
    busy.httpHandler.handle(request("{}"), r2);
    assertThat(r2.answer.status()).isEqualTo(503);
    assertThat(r2.answer.headers()).containsEntry("Retry-After", "5");
  }

  // ---- the answer settings

  static HttpIn.Config answering(String status, Map<String, String> headers, String body) {
    return new HttpIn.Config("/orders", "POST", "connector", 30, null, status, headers, body);
  }

  @Test
  void theAnswerStatusHeadersAndBodyComeFromTheReplyMessage() throws Exception {
    var host =
        new TestHost<>(
            answering(
                "{{payload.status}}",
                Map.of("X-Name", "{{payload.name}}"),
                "{\"hello\":\"{{payload.name}}\"}"));
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    Answered a =
        host.held.getFirst().caller().answer(TestMessage.of("{\"status\":404,\"name\":\"Ada\"}"));
    assertThat(reply.answer.status()).isEqualTo(404);
    assertThat(reply.answer.headers())
        .containsEntry("X-Name", "Ada")
        .containsEntry("Content-Type", "application/json");
    assertThat(text(reply.answer)).isEqualTo("{\"hello\":\"Ada\"}");
    assertThat(a.status()).isEqualTo(404);
  }

  @Test
  void theAnswerSettingsMapAsHttpResponseDoesWithTheSameSettings() throws Exception {
    var in = TestMessage.of("{\"s\":\"201\",\"t\":\"hi\"}");
    var viaResponse = new TestHost.Reply();
    new HttpResponse()
        .onMessage(
            in.withReplyHandle(viaResponse),
            new TestHost<>(
                new HttpResponse.Config(201, Map.of("X-T", "{{payload.t}}"), "{{payload.t}}!")));
    var host =
        new TestHost<>(
            answering("{{payload.s}}", Map.of("X-T", "{{payload.t}}"), "{{payload.t}}!"));
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    host.held.getFirst().caller().answer(in);
    assertThat(reply.answer).isEqualTo(viaResponse.answer);
  }

  @Test
  void aStatusThatIsNotANumberAnswers500InWordsAndRefusesTheReply() {
    for (String payload :
        List.of("{\"status\":\"soon\"}", "{\"status\":99}", "{\"status\":700}", "{}")) {
      var host = new TestHost<>(answering("{{payload.status}}", null, null));
      new HttpIn().start(host);
      var reply = new TestHost.Reply();
      host.httpHandler.handle(request("{}"), reply);
      assertThatThrownBy(() -> host.held.getFirst().caller().answer(TestMessage.of(payload)))
          .as(payload)
          .isInstanceOf(NodeError.class)
          .hasMessageContaining("not a number from 200 to 599");
      assertThat(reply.answer.status()).as(payload).isEqualTo(500);
      assertThat(text(reply.answer)).as(payload).isEqualTo(HttpIn.NOT_ANSWERABLE);
    }
  }

  @Test
  void aBadTemplateInTheBodyAnswers500AndRefusesTheReply() {
    var host = new TestHost<>(answering(null, null, "{{payload."));
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    assertThatThrownBy(() -> host.held.getFirst().caller().answer(TestMessage.of("{}")))
        .isInstanceOf(NodeError.class);
    assertThat(reply.answer.status()).isEqualTo(500);
  }

  @Test
  void theAnswerSettingsAreCheckedInTheDraft() {
    var draft = TestHost.draft(false, false, Set.of(), List.of(), true);
    var node = new HttpIn();
    assertThat(
            node.validate(
                answering("{{payload.status}}", Map.of("A", "{{payload.a}}"), "{{payload.b}}"),
                draft))
        .isEmpty();
    assertThat(node.validate(answering("404", null, null), draft)).isEmpty();
    assertThat(node.validate(answering("99", null, null), draft))
        .extracting(Problem::field)
        .containsExactly("answerStatus");
    assertThat(node.validate(answering("ok", null, null), draft)).hasSize(1);
    assertThat(node.validate(answering("{{payload.", null, null), draft))
        .anyMatch(p -> "answerStatus".equals(p.field()));
    assertThat(node.validate(answering(null, null, "{{}}"), draft))
        .anyMatch(p -> "answerBody".equals(p.field()) && p.severity() == Severity.ERROR);
  }

  @Test
  void aSavedNodeWithoutAnswerSettingsAnswersWith200AndThePayload() throws Exception {
    var config =
        Configs.build(HttpIn.Config.class, Map.of("path", "/orders", "reply", "connector"));
    var host = new TestHost<>(config);
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}"), reply);
    host.held.getFirst().caller().answer(TestMessage.of("{\"a\":1}"));
    assertThat(reply.answer.status()).isEqualTo(200);
    assertThat(text(reply.answer)).isEqualTo("{\"a\":1}");
  }

  @Test
  void wiringTheReplyConnectorWhileReplyIsNotConnectorWarns() {
    for (String mode : new String[] {"accepted", "wait", null}) {
      var problems = check(mode, 30, true, true);
      assertThat(problems)
          .extracting(Problem::message)
          .contains(
              "Messages wired to the reply connector are not used: Reply is "
                  + (mode == null ? "accepted" : mode)
                  + ".");
    }
    assertThat(check("accepted", null, false, false)).isEmpty();
    assertThat(check("connector", 30, false, true)).isEmpty();
  }

  // ---- a slow client

  /**
   * The listener's side of a request: the answer is handed over (a future completes) and its own
   * thread writes it to the client, which here never reads.
   */
  static final class SlowClient implements PendingReply {
    final CompletableFuture<HttpReply> answer = new CompletableFuture<>();
    final Object neverReads = new Object();
    volatile boolean writing;

    SlowClient() {
      Thread.ofVirtual()
          .start(() -> {
            try {
              answer.get();
              writing = true;
              synchronized (neverReads) {
                neverReads.wait(); // the client's window stays closed
              }
            } catch (Exception e) {
              // test ends
            }
          });
    }

    @Override
    public boolean send(HttpReply r) {
      return answer.complete(r);
    }

    @Override
    public boolean isOpen() {
      return !answer.isDone();
    }
  }

  @Test
  void aSlowClientDoesNotBlockTheAnswer() throws Exception {
    var host = started("connector", 30);
    var clients = new SlowClient[20];
    for (int i = 0; i < clients.length; i++) {
      clients[i] = new SlowClient();
      host.httpHandler.handle(request("{}"), clients[i]);
    }
    String big = "x".repeat(2 << 20);
    Message reply = TestMessage.of("\"" + big + "\"");
    long start = System.nanoTime();
    for (int i = 0; i < clients.length; i++) {
      Answered a = host.held.get(i).caller().answer(reply);
      assertThat(a.status()).isEqualTo(200);
      assertThat(a.bytes()).isEqualTo(big.length());
    }
    long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    assertThat(ms).as("20 answers of 2 MiB to clients that never read").isLessThan(2_000);
    for (SlowClient c : clients) {
      assertThat(c.answer).isCompleted();
    }
  }

  // ---- the draft check

  List<Problem> check(
      String reply, Integer seconds, boolean responseDownstream, boolean connected) {
    return new HttpIn()
        .validate(
            new HttpIn.Config("/a", "POST", reply, seconds),
            TestHost.draft(false, responseDownstream, Set.of(), List.of(), connected));
  }

  @Test
  void connectorWithNothingWiredWarnsThatCallersGet504() {
    var problems = check("connector", 20, false, false);
    assertThat(problems).hasSize(1);
    assertThat(problems.getFirst().severity()).isEqualTo(Severity.WARNING);
    assertThat(problems.getFirst().message())
        .startsWith("Nobody answers: callers get 504 after 20 s");
    assertThat(check("connector", null, false, false).getFirst().message())
        .startsWith("Nobody answers: callers get 504 after 30 s");
  }

  @Test
  void bothWiredWarnsThatTheFirstAnswerWins() {
    var problems = check("connector", 30, true, true);
    assertThat(problems).hasSize(1);
    assertThat(problems.getFirst().severity()).isEqualTo(Severity.WARNING);
    assertThat(problems.getFirst().message())
        .startsWith(
            "This request is answered by the reply connector and by an HTTP Response downstream;"
                + " the first answer wins");
  }

  @Test
  void oneAnswererIsNotWarnedAbout() {
    assertThat(check("connector", 30, false, true)).isEmpty();
    assertThat(check("connector", 30, true, false)).isEmpty();
  }

  @Test
  void otherModesAreCheckedAsBefore() {
    assertThat(check("accepted", null, false, false)).isEmpty();
    assertThat(check(null, null, true, false)).isEmpty();
    assertThat(check("wait", 30, false, false))
        .extracting(Problem::message)
        .containsExactly(
            "Reply is 'wait' but no HTTP Response node is downstream; senders will get 504.");
    assertThat(check("wait", 30, true, false)).isEmpty();
    assertThat(check("nonsense", null, false, false))
        .extracting(Problem::severity)
        .containsExactly(Severity.ERROR);
  }

  @Test
  void aLongWaitIsWarnedAboutInConnectorMode() {
    assertThat(check("connector", 3600, true, false))
        .anyMatch(p -> "waitSeconds".equals(p.field()) && p.message().contains("above 30 seconds"));
  }
}
