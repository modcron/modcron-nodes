// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.node.ScheduledRun;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class HttpInAndScheduleTest {

  HttpRequest request(String body, String type) {
    return new HttpRequest(
        "POST",
        "/orders",
        Map.of("a", "1"),
        Map.of(
            "x-one", List.of("1", "2"),
            "x-once", List.of("a, b"),
            "set-cookie", List.of("c=1; Expires=Wed, 09 Jun 2027 10:18:14 GMT", "d=2; Expires=Thu, 10 Jun 2027 10:18:14 GMT")),
        type,
        body.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void httpInRegistersAndAcceptsAtOnce() {
    var host = new TestHost<>(new HttpIn.Config("orders", "POST", "accepted", null));
    HttpIn node = new HttpIn();
    node.start(host);
    assertThat(host.listenMethod).isEqualTo("POST");
    assertThat(host.listenPath).isEqualTo("/orders");
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{\"k\":[1]}", "application/json"), reply);
    assertThat(host.emitted).hasSize(1);
    Message m = (Message) host.emitted.getFirst()[1];
    assertThat(m.payload().get("method").asString()).isEqualTo("POST");
    assertThat(m.payload().get("query").get("a").asString()).isEqualTo("1");
    var headers = m.payload().get("headers");
    // every header is text, repeats joined; Set-Cookie is always a list of whole values
    assertThat(headers.get("x-one").asString()).isEqualTo("1, 2");
    assertThat(headers.get("x-once").asString()).isEqualTo("a, b");
    assertThat(headers.get("set-cookie").isArray()).isTrue();
    assertThat(headers.get("set-cookie").size()).isEqualTo(2);
    assertThat(headers.get("set-cookie").get(1).asString())
        .isEqualTo("d=2; Expires=Thu, 10 Jun 2027 10:18:14 GMT");
    assertThat(m.payload().get("body").get("k").get(0).asInt()).isEqualTo(1);
    assertThat(reply.answer.status()).isEqualTo(202);
    node.stop(host);
    assertThat(host.registrationClosed).isTrue();
  }

  @Test
  void httpInKeepsTextBodiesAndAnyMethod() {
    var host = new TestHost<>(new HttpIn.Config("/x", "ANY", null, null));
    new HttpIn().start(host);
    assertThat(host.listenMethod).isEqualTo("*");
    host.httpHandler.handle(request("not json", "text/plain"), new TestHost.Reply());
    assertThat(((Message) host.emitted.getFirst()[1]).payload().get("body").asString())
        .isEqualTo("not json");
  }

  @Test
  void httpInWaitHoldsTheRequestOpenForTheFlow() {
    var host = new TestHost<>(new HttpIn.Config("/w", "POST", "wait", 30));
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}", "application/json"), reply);
    assertThat(reply.answer).isNull();
    Message m = (Message) host.emitted.getFirst()[1];
    var handle = ((TestMessage) m).replyHandle();
    assertThat(handle.isOpen()).isTrue();
    assertThat(handle.send(HttpReply.text(200, "ok"))).isTrue();
    assertThat(reply.answer).isNotNull();
  }

  @Test
  void anAnsweredWaitLeavesNoTimeoutTaskQueued() {
    var host = new TestHost<>(new HttpIn.Config("/w", "POST", "wait", 30));
    new HttpIn().start(host);
    int before = HttpIn.queuedTimeouts();
    for (int i = 0; i < 50; i++) {
      var reply = new TestHost.Reply();
      host.httpHandler.handle(request("{}", "application/json"), reply);
    }
    assertThat(HttpIn.queuedTimeouts()).isEqualTo(before + 50);
    for (Object[] e : host.emitted) {
      ((TestMessage) e[1]).replyHandle().send(HttpReply.text(200, "ok"));
    }
    assertThat(HttpIn.queuedTimeouts()).isEqualTo(before);
  }

  @Test
  void aTimedOutOrRefusedWaitAlsoLeavesNothingQueued() {
    var host = new TestHost<>(new HttpIn.Config("/w", "POST", "wait", 30));
    host.disabled = true;
    new HttpIn().start(host);
    int before = HttpIn.queuedTimeouts();
    host.httpHandler.handle(request("{}", "application/json"), new TestHost.Reply());
    assertThat(HttpIn.queuedTimeouts()).isEqualTo(before);
  }

  @Test
  void httpInDisabledAnswersUnavailable() {
    var host = new TestHost<>(new HttpIn.Config("/d", "POST", "accepted", null));
    host.disabled = true;
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{}", "application/json"), reply);
    assertThat(reply.answer.status()).isEqualTo(503);
  }

  @Test
  void httpInValidates() {
    var node = new HttpIn();
    assertThat(
            node.validate(
                new HttpIn.Config("", null, null, null), TestHost.draft(false, false, Set.of())))
        .hasSize(1);
    var p =
        node.validate(
            new HttpIn.Config("/a", "POST", "wait", 30), TestHost.draft(false, false, Set.of()));
    assertThat(p).extracting(Problem::severity).containsExactly(com.modcron.node.Severity.WARNING);
    assertThat(
            node.validate(
                new HttpIn.Config("/a", "POST", "wait", 30), TestHost.draft(false, true, Set.of())))
        .isEmpty();
  }

  @Test
  void httpInRefusesAPathAnotherNodeUses() {
    var node = new HttpIn();
    var others =
        List.of(
            TestMessage.JSON.readTree("{\"path\":\"orders\",\"method\":\"POST\"}"),
            TestMessage.JSON.readTree("{\"path\":\"/any\",\"method\":\"ANY\"}"));
    var draft = TestHost.draft(false, false, Set.of(), others);
    assertThat(node.validate(new HttpIn.Config("/orders", "POST", null, null), draft)).hasSize(1);
    assertThat(node.validate(new HttpIn.Config("/orders", null, null, null), draft)).hasSize(1);
    assertThat(node.validate(new HttpIn.Config("/orders", "GET", null, null), draft)).isEmpty();
    assertThat(node.validate(new HttpIn.Config("/any", "GET", null, null), draft)).hasSize(1);
    assertThat(node.validate(new HttpIn.Config("/other", "POST", null, null), draft)).isEmpty();
  }

  @Test
  void scheduleIntervalEmitsWithTimes() {
    var host = new TestHost<>(new Schedule.Config("interval", 30, null, null, null));
    var node = new Schedule();
    node.start(host);
    assertThat(host.every).hasSeconds(30);
    Instant at = Instant.parse("2026-12-02T10:00:00Z");
    host.tick.accept(new ScheduledRun(at, at.plusMillis(12)));
    Message m = (Message) host.emitted.getFirst()[1];
    assertThat(m.payload().get("scheduledAt").asString()).isEqualTo("2026-12-02T10:00:00Z");
    assertThat(m.payload().get("startedAt").asString()).isEqualTo("2026-12-02T10:00:00.012Z");
    node.stop(host);
    assertThat(host.registrationClosed).isTrue();
  }

  @Test
  void scheduleCronUsesTheZone() {
    var host =
        new TestHost<>(new Schedule.Config("cron", null, "0 9 * * 1-5", "Europe/London", null));
    new Schedule().start(host);
    assertThat(host.cronExpression).isEqualTo("0 9 * * 1-5");
    assertThat(host.cronZone.getId()).isEqualTo("Europe/London");
  }

  @Test
  void disabledScheduleSkipsRuns() {
    var host = new TestHost<>(new Schedule.Config("interval", 1, null, null, null));
    host.disabled = true;
    new Schedule().start(host);
    host.tick.accept(new ScheduledRun(Instant.now(), Instant.now()));
    assertThat(host.emitted).isEmpty();
  }

  @Test
  void scheduleChecksEachCronField() {
    var node = new Schedule();
    for (String ok :
        List.of(
            "0 9 * * MON-FRI",
            "*/15 * * * *",
            "0 0 12 1 JAN *",
            "0 0 L * *",
            "0 0 * * 5#2",
            "@daily",
            "1,2,3 * * * *")) {
      assertThat(node.validate(new Schedule.Config("cron", null, ok, null, null), null))
          .as(ok)
          .isEmpty();
    }
    for (String bad :
        List.of(
            "61 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * * 13 *",
            "* * * * 8",
            "a b c d e",
            "*/0 * * * *",
            "1-2-3 * * * *",
            "* * * FOO *")) {
      assertThat(node.validate(new Schedule.Config("cron", null, bad, null, null), null))
          .as(bad)
          .hasSize(1);
    }
  }

  @Test
  void scheduleValidates() {
    var node = new Schedule();
    assertThat(node.validate(new Schedule.Config("cron", null, "* *", "Mars/Base", null), null))
        .hasSize(2);
    assertThat(node.validate(new Schedule.Config("interval", 0, null, null, null), null))
        .hasSize(1);
    assertThat(node.validate(new Schedule.Config("cron", null, "*/5 * * * * *", "UTC", null), null))
        .isEmpty();
  }

  @Test
  void httpInCanUseAnExtraListener() {
    var host =
        new TestHost<>(new HttpIn.Config("/webhooks/orders", "POST", "accepted", null, "Public"));
    new HttpIn().start(host);
    assertThat(host.httpListenerName).isEqualTo("Public"); // names are matched exactly
    assertThat(host.listenPath).isEqualTo("/webhooks/orders");

    var standard = new TestHost<>(new HttpIn.Config("/orders", "POST", "accepted", null));
    new HttpIn().start(standard);
    assertThat(standard.httpListenerName).isEqualTo("default");

    // The same path on two listeners is fine (an unknown listener is the engine's draft check).
    var node = new HttpIn();
    var other =
        com.modcron.nodes.standard.TestHost.draft(
            false,
            false,
            Set.of(),
            List.of(
                TestMessage.JSON.readTree(
                    "{\"path\":\"/orders\",\"method\":\"POST\",\"listener\":\"public\"}")));
    assertThat(node.validate(new HttpIn.Config("/orders", "POST", null, null), other)).isEmpty();
  }

  @Test
  void stoppingHttpInDoesNotAnswerAWaitingRequestTheFlowMayStillAnswer() throws Exception {
    var host = new TestHost<>(new HttpIn.Config("/w", "POST", "wait", 1));
    var node = new HttpIn();
    node.start(host);
    var answered = new TestHost.Reply();
    var unanswered = new TestHost.Reply();
    host.httpHandler.handle(request("{}", "application/json"), answered);
    host.httpHandler.handle(request("{}", "application/json"), unanswered);
    var handle = ((TestMessage) host.emitted.getFirst()[1]).replyHandle();

    node.stop(host); // a reset or a deploy
    assertThat(answered.answer).isNull();
    assertThat(unanswered.answer).isNull();

    // The message is in the flow, and its HTTP Response still answers the caller.
    assertThat(handle.send(HttpReply.text(200, "done"))).isTrue();
    assertThat(answered.answer.status()).isEqualTo(200);

    // Nobody answers the other one: it gets its 504 at the deadline, not before.
    long end = System.currentTimeMillis() + 5000;
    while (unanswered.answer == null && System.currentTimeMillis() < end) {
      Thread.sleep(25);
    }
    assertThat(unanswered.answer).isNotNull();
    assertThat(unanswered.answer.status()).isEqualTo(504);
    assertThat(answered.answer.status()).isEqualTo(200);
  }

  @Test
  void aLateRequestAfterTheStopIsRefusedAtOnce() {
    var host = new TestHost<>(new HttpIn.Config("/w", "POST", "wait", 30));
    var node = new HttpIn();
    node.start(host);
    node.stop(host);
    var late = new TestHost.Reply();
    host.httpHandler.handle(request("{}", "application/json"), late);
    assertThat(late.answer.status()).isEqualTo(503);
  }

  @Test
  void aWaitLongerThanTheListenersOwnWaitGetsAWarning() {
    var draft = TestHost.draft(false, true, Set.of());
    var long_ = new HttpIn().validate(new HttpIn.Config("/a", "POST", "wait", 3600), draft);
    assertThat(long_)
        .anyMatch(p -> p.field().equals("waitSeconds") && p.message().contains("above 30 seconds"));
    var fine = new HttpIn().validate(new HttpIn.Config("/a", "POST", "wait", 30), draft);
    assertThat(fine).noneMatch(p -> p.field().equals("waitSeconds"));
    var accepted = new HttpIn().validate(new HttpIn.Config("/a", "POST", "accepted", 3600), draft);
    assertThat(accepted).noneMatch(p -> p.field().equals("waitSeconds"));
  }

  @Test
  void theThreadThatKeepsADeadlineEndsWithinASecondOfTheRequestBeingGone() throws Exception {
    var reply = new TestHost.Reply();
    long anHourAway = System.nanoTime() + java.util.concurrent.TimeUnit.HOURS.toNanos(1);
    Thread keeper = Thread.ofVirtual().start(HttpIn.deadline(reply, anHourAway));
    Thread.sleep(200);
    assertThat(keeper.isAlive()).isTrue();
    reply.answer = HttpReply.text(200, "answered elsewhere"); // the request is no longer open
    keeper.join(3000);
    assertThat(keeper.isAlive()).isFalse();
    assertThat(reply.answer.status()).isEqualTo(200);

    // An open request is answered 504 at its deadline.
    var late = new TestHost.Reply();
    Thread.ofVirtual().start(HttpIn.deadline(late, System.nanoTime() + 300_000_000L)).join(3000);
    assertThat(late.answer.status()).isEqualTo(504);
  }

  @Test
  void theListenerIsToldWhatALargeJsonBodyWillNeedBeforeItIsRead() {
    long large = 2L << 20;
    assertThat(HttpIn.bodyNeed("application/json", large))
        .isEqualTo(com.modcron.node.MemoryEstimate.jsonText(large));
    assertThat(HttpIn.bodyNeed(null, large))
        .isEqualTo(com.modcron.node.MemoryEstimate.jsonText(large));
    assertThat(HttpIn.bodyNeed("text/csv", large)).isZero();
    assertThat(HttpIn.bodyNeed("application/json", 1000)).isZero();
  }

  /** Only a body read as JSON reserves working memory for its tree (a CSV or XML upload none). */
  @Test
  void onlyABodyReadAsJsonReservesForItsTree() {
    assertThat(HttpIn.parsesAsJson(request("{}", "application/json"), "{}")).isTrue();
    assertThat(HttpIn.parsesAsJson(request("{}", "application/vnd.x+json"), "{}")).isTrue();
    assertThat(HttpIn.parsesAsJson(request("{}", null), "{}")).isTrue();
    assertThat(HttpIn.parsesAsJson(request("a,b", "text/csv"), "a,b")).isFalse();
    assertThat(HttpIn.parsesAsJson(request("<a/>", "application/xml"), "<a/>")).isFalse();
    assertThat(HttpIn.parsesAsJson(request("", "application/json"), "")).isFalse();
  }

  /** A small body takes no lease at all: the commonest path pays nothing for the reserve rule. */
  @Test
  void aSmallBodyAsksForNoWorkingMemory() {
    var host =
        new TestHost<>(new HttpIn.Config("/s", "POST", "accepted", null)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            return new com.modcron.node.NodeMemory() {
              @Override
              public com.modcron.node.MemoryLease reserve(long bytes) {
                throw new com.modcron.node.Overloaded("asked for " + bytes);
              }

              @Override
              public com.modcron.node.MemoryLease reserve(long bytes, java.time.Duration wait) {
                throw new com.modcron.node.Overloaded("asked for " + bytes);
              }
            };
          }
        };
    HttpIn node = new HttpIn();
    node.start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(request("{\"k\":[1]}", "application/json"), reply);
    assertThat(reply.answer.status()).isEqualTo(202);
    assertThat(host.emitted).hasSize(1);
  }
}
