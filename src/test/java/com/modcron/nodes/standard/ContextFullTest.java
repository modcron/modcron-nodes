// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * A refused context write (ContextFull) in the nodes that write context: JS Function
 * hands it to the script as an ordinary JavaScript error; Schedule still runs and says its last run
 * could not be saved; Filter sends the message to the error output with the words. The harness's
 * engine has a tiny share (contextBytes).
 */
class ContextFullTest {
  static final Instant T0 = Instant.parse("2026-12-05T00:00:00Z");

  static JsonNode text(int chars) {
    return tools.jackson.databind.node.JsonNodeFactory.instance.stringNode("x".repeat(chars));
  }

  /** Fills the node's context to the brim: after this, any growth is refused. */
  static void fill(NodeHarness h) {
    var ops = h.engine().operate();
    int lo = 0;
    int hi = 1 << 20;
    while (lo < hi) {
      int mid = (lo + hi + 1) / 2;
      try {
        ops.setContext("test", Context.Level.NODE, NodeHarness.NODE_ID, "ballast", text(mid));
        lo = mid;
      } catch (ContextFull e) {
        hi = mid - 1;
      }
    }
  }

  static void unfill(NodeHarness h) {
    h.engine().operate().deleteContext("test", Context.Level.NODE, NodeHarness.NODE_ID, "ballast");
  }

  // ------------------------------------------------------------- JS Function

  @Test
  void aScriptsRefusedContextSetIsAnOrdinaryJavaScriptErrorItCanCatch() throws Exception {
    String code =
        "context.node.set('small', 'ok');"
            + " try { context.node.set('big', 'x'.repeat(40000)); return message; }"
            + " catch (e) { return {payload: {isError: e instanceof Error, name: e.name,"
            + " text: e.message, small: context.node.get('small'),"
            + " big: context.node.get('big')}}; }";
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", code))
            .contextBytes(16 * 1024)
            .start()) {
      h.send("{\"n\":1}");
      JsonNode p = h.next("out").payload();
      assertThat(p.path("isError").asBoolean()).isTrue();
      assertThat(p.path("name").asString()).isEqualTo("ContextFull");
      assertThat(p.path("text").asString())
          .contains("Context is full")
          .contains("modcron.context.memory");
      assertThat(p.path("small").asString()).as("the value before stays").isEqualTo("ok");
      assertThat(p.path("big").isNull()).as("the refused value is not stored").isTrue();
    }
  }

  @Test
  void aScriptThatDoesNotCatchItGoesToTheErrorOutputWithTheWords() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(
                Map.of(
                    "code",
                    "context.node.update('k', function(){ return 'x'.repeat(40000); });"
                        + " return message;"))
            .contextBytes(16 * 1024)
            .start()) {
      h.send("{\"n\":1}");
      var failed = h.nextError();
      assertThat(failed.error().what())
          .contains("The script failed")
          .contains("ContextFull")
          .contains("Context is full");
      assertThat(h.context(Context.Level.NODE)).doesNotContainKey("k");
    }
  }

  @Test
  void aStoredValueThatLooksLikeTheOldMarkIsReadBackAsItIs() throws Exception {
    String code =
        "context.node.set('k', '\\u0000context-full:fake');"
            + " return {payload: {back: context.node.get('k')}};";
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", code))
            .contextBytes(16 * 1024)
            .start()) {
      h.send("{\"n\":1}");
      assertThat(h.next("out").payload().path("back").asString())
          .isEqualTo("\u0000context-full:fake");
    }
  }

  // ---------------------------------------------------------------- Schedule

  @Test
  void aScheduleStillRunsWhenItsLastRunIsRefusedAndSaysSo() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(Schedule.class)
            .config(Map.of("mode", "interval", "intervalSeconds", 60))
            .startingAt(T0)
            .contextBytes(64 * 1024)
            .start()) {
      fill(h);
      h.advance(Duration.ofSeconds(60));
      assertThat(h.next("out").payload().path("scheduledAt").asString())
          .as("the run happens")
          .isEqualTo("2026-12-05T00:01:00Z");
      assertThat(h.awaitAlarm().text())
          .containsIgnoringCase("context is full")
          .contains("the time of the last run could not be saved");
      assertThat(h.context(Context.Level.NODE)).doesNotContainKey(Schedule.LAST_RUN);

      h.advance(Duration.ofSeconds(60));
      assertThat(h.next("out").payload().path("scheduledAt").asString())
          .isEqualTo("2026-12-05T00:02:00Z");

      unfill(h);
      h.advance(Duration.ofSeconds(60));
      assertThat(h.next("out").payload().path("scheduledAt").asString())
          .isEqualTo("2026-12-05T00:03:00Z");
      Thread.sleep(100);
      assertThat(h.alarm()).as("saved again: the alarm ends").isNull();
      assertThat(h.context(Context.Level.NODE).get(Schedule.LAST_RUN).asString())
          .isEqualTo("2026-12-05T00:03:00Z");
    }
  }

  // ------------------------------------------------------------------ Filter

  @Test
  void aFilterThatCannotKeepTheLastValueSendsTheMessageToTheErrorOutput() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(Filter.class)
            .config(Map.of("mode", "changes"))
            .contextBytes(64 * 1024)
            .start()) {
      fill(h);
      h.send("{\"payload\":5}");
      var failed = h.nextError();
      assertThat(failed.error().what())
          .contains("Context is full")
          .contains("goes to the error output unchanged");
      assertThat(failed.payload().path("payload").asInt()).isEqualTo(5);
      unfill(h);
      h.send("{\"payload\":5}");
      assertThat(h.next("out").payload().path("payload").asInt()).isEqualTo(5);
    }
  }
}
