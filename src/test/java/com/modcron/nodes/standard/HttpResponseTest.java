// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import com.modcron.node.Problem;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class HttpResponseTest {
  final HttpResponse node = new HttpResponse();

  @Test
  void answersWithTemplatedStatusHeadersAndBody() throws Exception {
    var reply = new TestHost.Reply();
    var msg = TestMessage.of("{\"name\":\"Ada\"}").withReplyHandle(reply);
    var config =
        new HttpResponse.Config(
            201, Map.of("X-Name", "{{payload.name}}"), "{\"hello\":\"{{payload.name}}\"}");
    var out = node.onMessage(msg, new TestHost<>(config));
    assertThat(out.emissions().getFirst().output()).isEqualTo("out");
    assertThat(reply.answer.status()).isEqualTo(201);
    assertThat(reply.answer.headers())
        .containsEntry("X-Name", "Ada")
        .containsEntry("Content-Type", "application/json");
    assertThat(new String(reply.answer.body(), StandardCharsets.UTF_8))
        .isEqualTo("{\"hello\":\"Ada\"}");
  }

  @Test
  void defaultsToThePayloadAsJson() throws Exception {
    var reply = new TestHost.Reply();
    var msg = TestMessage.of("{\"a\":1}").withReplyHandle(reply);
    node.onMessage(msg, new TestHost<>(new HttpResponse.Config(null, null, null)));
    assertThat(reply.answer.status()).isEqualTo(200);
    assertThat(new String(reply.answer.body(), StandardCharsets.UTF_8)).isEqualTo("{\"a\":1}");
  }

  @Test
  void textBodyGetsPlainContentType() throws Exception {
    var reply = new TestHost.Reply();
    node.onMessage(
        TestMessage.of("{}").withReplyHandle(reply),
        new TestHost<>(new HttpResponse.Config(200, null, "ok")));
    assertThat(reply.answer.headers().get("Content-Type")).startsWith("text/plain");
  }

  @Test
  void noRequestOrSecondAnswerIsAnError() {
    var config = new HttpResponse.Config(200, null, "ok");
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(config)))
        .isInstanceOf(NodeError.class);
    var reply = new TestHost.Reply();
    reply.send(com.modcron.node.HttpReply.status(200));
    assertThatThrownBy(
            () ->
                node.onMessage(TestMessage.of("{}").withReplyHandle(reply), new TestHost<>(config)))
        .isInstanceOf(NodeError.class);
  }

  @Test
  void validates() {
    var good = new HttpResponse.Config(200, null, "{{payload.x}}");
    assertThat(node.validate(good, TestHost.draft(true, false, Set.of()))).isEmpty();
    var p =
        node.validate(
            new HttpResponse.Config(99, Map.of("A", "{{bad path}}"), "{{nope}}"),
            TestHost.draft(false, false, Set.of()));
    assertThat(p)
        .extracting(Problem::field)
        .containsExactlyInAnyOrder("status", "headers", "body", null);
  }

  private int statusFor(String json, String statusPath, Integer fixed) throws Exception {
    var reply = new TestHost.Reply();
    var msg = TestMessage.of(json).withReplyHandle(reply);
    var config = new HttpResponse.Config(fixed, null, "ok", statusPath);
    node.onMessage(msg, new TestHost<>(config));
    return reply.answer.status();
  }

  private void assertStatusRefused(String json, String statusPath, String message) {
    var reply = new TestHost.Reply();
    var msg = TestMessage.of(json).withReplyHandle(reply);
    var config = new HttpResponse.Config(200, null, "ok", statusPath);
    assertThatThrownBy(() -> node.onMessage(msg, new TestHost<>(config)))
        .isInstanceOf(NodeError.class)
        .hasMessage(message);
    assertThat(reply.answer).isNull();
  }

  @Test
  void statusPathTakesANumber() throws Exception {
    assertThat(statusFor("{\"status\":404}", "payload.status", 200)).isEqualTo(404);
  }

  @Test
  void statusPathTakesNumericText() throws Exception {
    assertThat(statusFor("{\"status\":\" 503 \"}", "payload.status", 200)).isEqualTo(503);
  }

  @Test
  void statusPathMissingIsAnError() {
    assertStatusRefused(
        "{}",
        "payload.status",
        "The status at payload.status is missing, not a number from 200 to 599");
    assertStatusRefused(
        "{\"status\":null}",
        "payload.status",
        "The status at payload.status is null, not a number from 200 to 599");
  }

  @Test
  void statusPathOutOfRangeIsAnError() {
    assertStatusRefused(
        "{\"status\":600}",
        "payload.status",
        "The status at payload.status is 600, not a number from 200 to 599");
    assertStatusRefused(
        "{\"status\":\"99\"}",
        "payload.status",
        "The status at payload.status is \"99\", not a number from 200 to 599");
  }

  @Test
  void statusPathTextThatIsNotANumberIsAnError() {
    assertStatusRefused(
        "{\"status\":\"abc\"}",
        "payload.status",
        "The status at payload.status is \"abc\", not a number from 200 to 599");
    assertStatusRefused(
        "{\"status\":200.5}",
        "payload.status",
        "The status at payload.status is 200.5, not a number from 200 to 599");
  }

  @Test
  void withoutAStatusPathTheFixedStatusIsUsed() throws Exception {
    assertThat(statusFor("{\"status\":404}", null, 201)).isEqualTo(201);
    assertThat(statusFor("{\"status\":404}", "", null)).isEqualTo(200);
  }

  @Test
  void validatesTheStatusPath() {
    var draft = TestHost.draft(true, false, Set.of());
    assertThat(node.validate(new HttpResponse.Config(200, null, "ok", "payload.status"), draft))
        .isEmpty();
    assertThat(node.validate(new HttpResponse.Config(200, null, "ok", "nope.status"), draft))
        .extracting(Problem::field)
        .containsExactly("statusPath");
  }

  @Test
  void longValuesAreCutInTheErrorText() {
    String json = "{\"status\":\"" + "x".repeat(300) + "\"}";
    assertStatusRefused(
        json,
        "payload.status",
        "The status at payload.status is \"" + "x".repeat(99) + "…, not a number from 200 to 599");
  }

  @Test
  void aStatus101FromTheStatusPathGoesToTheErrorOutputAndNothingIsAnswered() {
    // ?s=101 gave a bare "HTTP/1.1 101" as the final answer
    assertStatusRefused(
        "{\"s\":\"101\"}",
        "payload.s",
        "The status at payload.s is \"101\", not a number from 200 to 599");
    assertStatusRefused(
        "{\"s\":199}", "payload.s", "The status at payload.s is 199, not a number from 200 to 599");
  }

  @Test
  void statusPathTakes200And599() throws Exception {
    assertThat(statusFor("{\"s\":200}", "payload.s", 201)).isEqualTo(200);
    assertThat(statusFor("{\"s\":\"599\"}", "payload.s", 201)).isEqualTo(599);
  }

  @Test
  void aConfiguredStatusOutside200To599IsRefused() throws Exception {
    var draft = TestHost.draft(true, false, Set.of());
    for (int status : new int[] {100, 101, 199, 600}) {
      assertThat(node.validate(new HttpResponse.Config(status, null, "ok"), draft))
          .extracting(Problem::field)
          .containsExactly("status");
    }
    for (int status : new int[] {200, 599}) {
      assertThat(node.validate(new HttpResponse.Config(status, null, "ok"), draft)).isEmpty();
      assertThat(statusFor("{}", null, status)).isEqualTo(status);
    }
  }

  @Test
  void aConfiguredStatusThatSkippedTheCheckIsNotSentEither() {
    var reply = new TestHost.Reply();
    var msg = TestMessage.of("{}").withReplyHandle(reply);
    assertThatThrownBy(
            () -> node.onMessage(msg, new TestHost<>(new HttpResponse.Config(101, null, "ok"))))
        .isInstanceOf(NodeError.class)
        .hasMessage("The status 101 is not a number from 200 to 599");
    assertThat(reply.answer).isNull();
  }
}
