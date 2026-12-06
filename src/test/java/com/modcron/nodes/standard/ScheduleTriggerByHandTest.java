// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.Conflict;
import com.modcron.engine.Invalid;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Schedule, triggered by hand: one run now, exactly as a run, with both times now. */
class ScheduleTriggerByHandTest {
  static final Instant START = Instant.parse("2026-03-01T08:00:00Z");

  @Test
  void aTriggerByHandEmitsWhatARunEmitsWithBothTimesNow() {
    try (NodeHarness h =
        NodeHarness.of(Schedule.class)
            .config(Map.of("mode", "interval", "intervalSeconds", 3600))
            .startingAt(START)
            .start()) {
      h.advance(Duration.ofMinutes(5));
      var made = h.trigger();
      assertThat(made).hasSize(1);
      Message m = h.next("out");
      String now = START.plus(Duration.ofMinutes(5)).toString();
      assertThat(m.payload().propertyNames()).containsExactly("scheduledAt", "startedAt");
      assertThat(m.payload().get("scheduledAt").asString()).isEqualTo(now);
      assertThat(m.payload().get("startedAt").asString()).isEqualTo(now);
      assertThat(m.traceId()).isEqualTo(made.getFirst().traceId());

      // And a run that falls due is the same shape.
      h.advance(Duration.ofHours(1));
      Message run = h.next("out");
      assertThat(run.payload().propertyNames()).containsExactly("scheduledAt", "startedAt");
    }
  }

  @Test
  void aCronScheduleCanBeTriggeredByHandWithTagsAndPriority() {
    try (NodeHarness h =
        NodeHarness.of(Schedule.class)
            .config(Map.of("mode", "cron", "cron", "0 9 * * 1-5", "timeZone", "Europe/London"))
            .startingAt(START)
            .start()) {
      h.trigger(null, Set.of("by-hand"), 1);
      Message m = h.next("out");
      assertThat(m.tags()).containsExactly("by-hand");
      assertThat(m.priority()).isEqualTo(1);
      assertThat(m.payload().get("startedAt").asString()).isEqualTo(START.toString());
    }
  }

  @Test
  void itTakesNoPayloadAndNothingWhenDisabled() {
    try (NodeHarness h = NodeHarness.of(Schedule.class).startingAt(START).start()) {
      assertThatThrownBy(() -> h.trigger("{\"x\": 1}"))
          .isInstanceOf(Invalid.class)
          .hasMessage("This trigger takes no payload");
      h.disable();
      assertThatThrownBy(h::trigger).isInstanceOf(Conflict.class).hasMessageContaining("disabled");
      h.expectNothing(Duration.ofMillis(50));
      assertThat(h.report().crashes()).isZero();
    }
  }

  @Test
  void theCatalogueSaysItCanBeTriggeredByHand() {
    try (NodeHarness h = NodeHarness.of(Schedule.class).start()) {
      var info =
          h.engine().monitor().nodeTypes().stream()
              .filter(t -> t.id().equals("schedule"))
              .findFirst()
              .orElseThrow();
      assertThat(info.triggerable()).isTrue();
      assertThat(info.description()).contains("Can be triggered by hand: runs one run now");
    }
  }
}
