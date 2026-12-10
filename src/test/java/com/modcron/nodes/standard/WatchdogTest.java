// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Watchdog through the real engine: fed, silent, repeat, both starts, pause, reset, simulate. */
class WatchdogTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** The longest any wait for a result may take before the test fails. */
  static final Duration SOON = Duration.ofSeconds(10);

  /** How long the test watches for something that must not happen. */
  static final Duration QUIET = Duration.ofMillis(500);

  static final Duration N = Duration.ofSeconds(30);

  static NodeHarness watchdog(Map<String, ?> config) {
    return NodeHarness.of(Watchdog.class).config(config).startingAt(Instant.parse("2026-12-10T12:00:00Z")).start();
  }

  static JsonNode json(String text) {
    return JSON.readTree(text);
  }

  /** Sends one message and waits until it has passed (so its wake is asked for). */
  static Message feed(NodeHarness h, String payload, Set<String> tags, Integer priority) {
    h.send(json(payload), tags, priority);
    return h.next("out", SOON);
  }

  @Test
  void aMessagePassesUnchangedAndASilenceSendsOnceWithTheLastMessage() {
    try (NodeHarness h = watchdog(Map.of("seconds", 30))) {
      Instant fedAt = h.now();
      Message out = feed(h, "{\"beat\":1}", Set.of("heart"), 7);
      assertThat(out.payload()).isEqualTo(json("{\"beat\":1}"));
      assertThat(out.tags()).containsExactly("heart");
      assertThat(out.priority()).isEqualTo(7);

      h.advance(N.minusSeconds(1));
      h.expectNothing(QUIET);
      h.advance(Duration.ofSeconds(1));
      Message silent = h.next("silent", SOON);
      JsonNode w = silent.payload().get("watchdog");
      assertThat(w.get("silentSeconds").asDouble()).isEqualTo(N.toMillis() / 1000.0);
      assertThat(w.get("count").asInt()).isEqualTo(1);
      assertThat(w.get("lastSeenAt").asString()).isEqualTo(fedAt.toString());
      assertThat(w.get("lastKept").asBoolean()).isTrue();
      assertThat(silent.payload().get("last")).isEqualTo(out.payload());
      assertThat(silent.tags()).containsExactlyInAnyOrder("heart", Watchdog.TAG);
      assertThat(silent.priority()).isEqualTo(7);
      // a new message of its own, naming the last one seen as its source
      assertThat(silent.id()).isNotEqualTo(out.id());
      assertThat(silent.traceId()).isNotEqualTo(out.traceId());
      assertThat(silent.sources()).singleElement().satisfies(s -> assertThat(s.traceId()).isEqualTo(out.traceId()));
      // once per silence without Repeat
      assertThat(h.pendingWake()).isEmpty();
      h.advance(N.multipliedBy(3));
      h.expectNothing(QUIET);
      assertThat(h.received("silent")).hasSize(1);
      assertThat(h.received("error")).isEmpty();
    }
  }

  @Test
  void eachMessageCountsTheSilenceAgain() {
    try (NodeHarness h = watchdog(Map.of("seconds", 30))) {
      for (int i = 0; i < 5; i++) {
        h.advance(Duration.ofSeconds(20));
        feed(h, "{\"beat\":" + i + "}", Set.of(), null);
      }
      h.expectNothing(QUIET);
      assertThat(h.received("silent")).isEmpty();
      h.advance(N);
      Message silent = h.next("silent", SOON);
      assertThat(silent.payload().get("last")).isEqualTo(json("{\"beat\":4}"));
      assertThat(silent.payload().at("/watchdog/silentSeconds").asDouble()).isEqualTo(30.0);
    }
  }

  @Test
  void fromStartASilenceBeforeAnyMessageSendsAPlainMessage() {
    try (NodeHarness h = watchdog(Map.of("seconds", 2.5))) {
      Instant started = h.now();
      assertWakeAbout(h, Duration.ofMillis(2500));
      h.wake();
      Message silent = h.next("silent", SOON);
      // silent since the start: as long as the clock was moved on to the wake
      double silentSeconds = Duration.between(started, h.now()).toMillis() / 1000.0;
      assertThat(silent.payload())
          .isEqualTo(json("{\"watchdog\":{\"silentSeconds\":" + silentSeconds + ",\"count\":1}}"));
      assertThat(silent.tags()).containsExactly(Watchdog.TAG);
      assertThat(silent.sources()).isEmpty();
      assertThat(silent.attachments()).isEmpty();
    }
  }

  @Test
  void afterFirstMessageNothingIsCountedUntilAMessageComes() {
    try (NodeHarness h = watchdog(Map.of("seconds", 30, "start", "after-first-message"))) {
      assertThat(h.pendingWake()).isEmpty();
      h.advance(N.multipliedBy(10));
      h.expectNothing(QUIET);
      feed(h, "1", Set.of(), null);
      assertWakeAbout(h, N);
      h.advance(N);
      assertThat(h.next("silent", SOON).payload().get("last")).isEqualTo(json("1"));
    }
  }

  @Test
  void repeatSendsEverySecondsUntilFedAndCountsTheSilences() {
    try (NodeHarness h = watchdog(Map.of("seconds", 30, "repeat", true))) {
      feed(h, "\"a\"", Set.of(), null);
      for (int i = 1; i <= 3; i++) {
        h.advance(N);
        JsonNode w = h.next("silent", SOON).payload().get("watchdog");
        assertThat(w.get("count").asInt()).isEqualTo(i);
        assertThat(w.get("silentSeconds").asDouble()).isEqualTo(N.multipliedBy(i).toMillis() / 1000.0);
        // the next wake is asked for once this one is sent
        awaitWake(h);
      }
      feed(h, "\"b\"", Set.of(), null);
      h.advance(N);
      Message silent = h.next("silent", SOON);
      assertThat(silent.payload().at("/watchdog/count").asInt()).isEqualTo(1);
      assertThat(silent.payload().get("last")).isEqualTo(json("\"b\""));
    }
  }

  /**
   * The harness's wait clock also runs with real time, so a pending wake reads a few milliseconds
   * short of what was asked: it is checked to within {@link #SLACK}.
   */
  static final Duration SLACK = Duration.ofSeconds(1);

  /** The pending wake is {@code d} away, to within {@link #SLACK}. */
  static void assertWakeAbout(NodeHarness h, Duration d) {
    assertThat(h.pendingWake())
        .hasValueSatisfying(w -> assertThat(w).isLessThanOrEqualTo(d).isGreaterThan(d.minus(SLACK)));
  }

  /** Waits until a wake of about N is pending again (the one asked for in onWake), failing after SOON. */
  static void awaitWake(NodeHarness h) {
    long end = System.nanoTime() + SOON.toNanos();
    while (!h.pendingWake().map(w -> w.compareTo(N.minus(SLACK)) > 0).orElse(false)) {
      if (System.nanoTime() > end) throw new AssertionError("No wake of about " + N + " pending: " + h.pendingWake());
      Thread.onSpinWait();
    }
  }

  @Test
  void theLastMessagesAttachmentsAreCarriedWithoutACopy() {
    try (NodeHarness h = watchdog(Map.of("seconds", 1))) {
      Message m = h.message("{\"photo\":true}").withAttachment("a.bin", "application/octet-stream", new byte[] {1, 2, 3});
      h.send(m);
      Message out = h.next("out", SOON);
      h.advance(Duration.ofSeconds(1));
      Message silent = h.next("silent", SOON);
      assertThat(silent.attachments()).containsOnlyKeys("a.bin");
      assertThat(silent.attachments().get("a.bin")).isSameAs(out.attachments().get("a.bin"));
      assertThat(silent.attachments().get("a.bin").copyBytes()).containsExactly(1, 2, 3);
    }
  }

  @Test
  void pausedTheClockStopsAndTheTimeLeftCarriesOnAfterResume() {
    try (NodeHarness h = watchdog(Map.of("seconds", 30))) {
      feed(h, "1", Set.of(), null);
      h.advance(Duration.ofSeconds(10));
      h.perform("pause");
      h.advance(N.multipliedBy(5));
      h.expectNothing(QUIET);
      h.perform("resume");
      h.advance(Duration.ofSeconds(18));
      h.expectNothing(QUIET);
      h.advance(Duration.ofSeconds(2));
      Message silent = h.next("silent", SOON);
      // the silence is real time since the last message, paused time included
      assertThat(silent.payload().at("/watchdog/silentSeconds").asDouble())
          .isEqualTo(N.plus(N.multipliedBy(5)).toMillis() / 1000.0);
    }
  }

  @Test
  void aResetForgetsTheLastMessageAndCountsFromTheStartAgain() {
    try (NodeHarness h = watchdog(Map.of("seconds", 30))) {
      feed(h, "1", Set.of("x"), null);
      h.perform("reset");
      h.wake();
      Message silent = h.next("silent", SOON);
      assertThat(silent.payload().has("last")).isFalse();
      assertThat(silent.tags()).containsExactly(Watchdog.TAG);
    }
    try (NodeHarness h = watchdog(Map.of("seconds", 30, "start", "after-first-message"))) {
      feed(h, "1", Set.of(), null);
      h.perform("reset");
      assertThat(h.pendingWake()).isEmpty();
    }
  }

  @Test
  void aSimulationPassesTheMessageAndNeverWakes() throws Exception {
    SimulationResult r = NodeTester.run(Watchdog.class, "{\"seconds\":0.1,\"repeat\":true}", "{\"a\":1}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).singleElement().satisfies(o -> assertThat(o.output()).isEqualTo("out"));
    assertThat(r.logLines()).anySatisfy(l -> assertThat(l.text()).containsIgnoringCase("wake"));
  }

  @Test
  void secondsAndStartAreCheckedInWords() {
    Watchdog w = new Watchdog();
    assertThat(w.validate(new Watchdog.Config(null, null, null), null)).isEmpty();
    assertThat(w.validate(new Watchdog.Config(0.1, true, "after-first-message"), null)).isEmpty();
    assertThat(w.validate(new Watchdog.Config(Watchdog.MAX_SECONDS, false, "from-start"), null)).isEmpty();
    List<Problem> tooShort = w.validate(new Watchdog.Config(0.05, null, null), null);
    assertThat(tooShort).singleElement().satisfies(p -> {
      assertThat(p.field()).isEqualTo("seconds");
      assertThat(p.message()).contains("at least 0.1");
    });
    assertThat(w.validate(new Watchdog.Config(Watchdog.MAX_SECONDS + 1, null, null), null))
        .singleElement().satisfies(p -> assertThat(p.message()).contains("at most"));
    assertThat(w.validate(new Watchdog.Config(Double.NaN, null, null), null)).hasSize(1);
    assertThat(w.validate(new Watchdog.Config(1.0, null, null, Watchdog.MAX_KEEP_KIB), null)).isEmpty();
    assertThat(w.validate(new Watchdog.Config(1.0, null, null, 0.0), null)).isEmpty();
    assertThat(w.validate(new Watchdog.Config(1.0, null, null, Watchdog.MAX_KEEP_KIB + 1), null))
        .singleElement()
        .satisfies(p -> {
          assertThat(p.field()).isEqualTo("keepKiB");
          assertThat(p.message()).contains("at most 1024 KiB").contains("not counted");
        });
    assertThat(w.validate(new Watchdog.Config(1.0, null, null, -1.0), null)).hasSize(1);
    assertThat(w.validate(new Watchdog.Config(1.0, null, "sometimes"), null))
        .singleElement().satisfies(p -> assertThat(p.field()).isEqualTo("start"));
  }

  @Test
  void aMessageOverKeepIsPassedOnButNotKeptAndTheSilenceSaysSo() {
    try (NodeHarness h = watchdog(Map.of("seconds", 30, "keepKiB", 1))) {
      Instant fedAt = h.now();
      String big = "\"" + "x".repeat(1024) + "\"";
      Message out = feed(h, big, Set.of("heart"), 3);
      assertThat(out.payload()).isEqualTo(json(big)); // passed on whole
      assertThat(Watchdog.heldAtMost(out, 1024)).isGreaterThan(1024);
      h.advance(N);
      Message silent = h.next("silent", SOON);
      assertThat(silent.payload())
          .isEqualTo(
              json(
                  "{\"watchdog\":{\"silentSeconds\":30.0,\"lastSeenAt\":\""
                      + fedAt
                      + "\",\"count\":1,\"lastKept\":false}}"));
      assertThat(silent.tags()).containsExactlyInAnyOrder("heart", Watchdog.TAG);
      assertThat(silent.priority()).isEqualTo(3);
      assertThat(silent.sources()).isEmpty();
      assertThat(silent.attachments()).isEmpty();
      // a message that fits is kept again
      feed(h, "{\"beat\":2}", Set.of(), null);
      h.advance(N);
      Message again = h.next("silent", SOON);
      assertThat(again.payload().at("/watchdog/lastKept").asBoolean()).isTrue();
      assertThat(again.payload().get("last")).isEqualTo(json("{\"beat\":2}"));
    }
  }

  @Test
  void keepZeroKeepsNoMessage() {
    try (NodeHarness h = watchdog(Map.of("seconds", 1, "keepKiB", 0))) {
      feed(h, "1", Set.of(), null);
      h.advance(Duration.ofSeconds(1));
      Message silent = h.next("silent", SOON);
      assertThat(silent.payload().has("last")).isFalse();
      assertThat(silent.payload().at("/watchdog/lastKept").asBoolean(true)).isFalse();
    }
  }

  @Test
  void whatAMessageHoldsCountsItsPayloadAndAttachmentsOnceEach() {
    try (NodeHarness h = watchdog(Map.of("seconds", 30))) {
      int chars = 1000;
      Message m = h.message("\"" + "x".repeat(chars) + "\"").withAttachment("a", "application/octet-stream", new byte[500]);
      long all = Long.MAX_VALUE;
      // the payload text and the attachment, by the estimate's own figures; a history that shares
      // them adds nothing
      assertThat(Watchdog.heldAtMost(m, all)).isEqualTo(MemoryEstimate.text(chars) + MemoryEstimate.bytes(500));
      h.send(m);
      Message out = h.next("out", SOON);
      assertThat(Watchdog.heldAtMost(out, all)).isEqualTo(MemoryEstimate.text(chars) + MemoryEstimate.bytes(500));
      // the count stops past the limit: a large array is not walked to its end
      assertThat(Watchdog.heldAtMost(h.message("[" + "1,".repeat(100_000) + "1]"), 1024)).isGreaterThan(1024);
    }
  }
}
