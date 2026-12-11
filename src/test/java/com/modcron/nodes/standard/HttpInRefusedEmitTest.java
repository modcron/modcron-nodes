// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpRequest;
import com.modcron.node.Overloaded;
import com.modcron.node.TriggerDisabled;
import java.util.Map;
import java.util.function.Supplier;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** When the engine refuses an emit, the caller is answered 503 and never 202. */
class HttpInRefusedEmitTest {

  private static final Map<String, Supplier<RuntimeException>> REFUSALS =
      Map.of(
          "TriggerDisabled", () -> new TriggerDisabled("disabled"),
          "Overloaded", () -> new Overloaded("the inbox is closed for want of memory"));

  @ParameterizedTest(name = "{0} in {1} mode")
  @CsvSource({
    "TriggerDisabled, accepted",
    "TriggerDisabled, wait",
    "Overloaded, accepted",
    "Overloaded, wait"
  })
  void aRefusedEmitAnswers503(String refusal, String replyMode) {
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", replyMode, 30));
    host.emitRefusal = REFUSALS.get(refusal).get();
    new HttpIn().start(host);
    int queued = HttpIn.queuedTimeouts();
    var reply = new TestHost.Reply();

    host.httpHandler.handle(
        new HttpRequest("POST", "/r", Map.of(), Map.of(), "application/json", "{}".getBytes()),
        reply);

    assertThat(reply.answer).isNotNull();
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(host.emitted).isEmpty();
    assertThat(HttpIn.queuedTimeouts()).isEqualTo(queued); // no 504 task left behind
    String body = new String(reply.answer.body(), java.nio.charset.StandardCharsets.UTF_8);
    if (refusal.equals("Overloaded")) {
      // backed up: a distinct answer the caller can act on, without our node names in it
      assertThat(reply.answer.headers()).containsEntry("Retry-After", "5");
      assertThat(body).contains("\"code\":\"flow-busy\"").doesNotContain("inbox");
      assertThat(host.logLines)
          .singleElement()
          .asString()
          .startsWith("warn: ")
          .contains("the inbox is closed for want of memory");
    } else {
      // stopped or disabled: as before
      assertThat(body).isEqualTo("Unavailable.");
      assertThat(reply.answer.headers()).doesNotContainKey("Retry-After");
    }
  }

  @org.junit.jupiter.api.Test
  void aFloodOfBusyRefusalsLogsOneLineInTenSecondsWithACount() {
    long[] now = {0};
    var busy = new FlowBusy(() -> now[0]);
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    for (int i = 0; i < 50; i++) {
      busy.note(host.log(), new Overloaded("the inbox of gate is closed"));
      now[0] += java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(100); // 5 s in all
    }
    assertThat(host.logLines).hasSize(1);
    now[0] = FlowBusy.LOG_EVERY_NANOS + 1;
    busy.note(host.log(), new Overloaded("the inbox of gate is closed"));
    assertThat(host.logLines).hasSize(2);
    assertThat(host.logLines.get(1)).contains("(49 more refused since the last line)");
  }
}
