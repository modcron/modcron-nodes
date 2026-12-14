// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** An interval Schedule can run once at once when it starts (a deploy that changes it, a server start), instead of one interval later. */
class ScheduleRunAtStartTest {
  static final Instant T0 = Instant.parse("2027-03-01T10:00:00Z");

  private static NodeHarness start(Map<String, Object> config) {
    return NodeHarness.of(Schedule.class).config(config).startingAt(T0).start();
  }

  @Test
  void aTimerOfTenMinutesWithTheBoxTickedRunsOnceAtStartAndThenEveryInterval() {
    try (NodeHarness h = start(Map.of("mode", "interval", "intervalSeconds", 600, "runAtStart", true))) {
      h.advance(Duration.ofSeconds(1));
      assertThat(ScheduleTimeTest.scheduled(h, 1)).containsExactly("2027-03-01T10:00:00Z");
      h.advance(Duration.ofSeconds(600));
      assertThat(ScheduleTimeTest.scheduled(h, 2)).containsExactly("2027-03-01T10:00:00Z", "2027-03-01T10:10:00Z");
    }
  }

  @Test
  void withoutTheBoxTheFirstRunIsOneIntervalAfterTheStartAsBefore() {
    try (NodeHarness h = start(Map.of("mode", "interval", "intervalSeconds", 600))) {
      h.advance(Duration.ofSeconds(599));
      assertThat(ScheduleTimeTest.scheduledSoFar(h)).isEmpty(); // waits, then none came
      h.advance(Duration.ofSeconds(2));
      assertThat(ScheduleTimeTest.scheduled(h, 1)).containsExactly("2027-03-01T10:10:00Z");
    }
  }

  @Test
  void aServerStartRunsItOnceAtOnceAndTheNextIsOneIntervalAfterThat() {
    try (NodeHarness h = start(Map.of("mode", "interval", "intervalSeconds", 600, "runAtStart", true))) {
      h.advance(Duration.ofSeconds(1));
      assertThat(ScheduleTimeTest.scheduled(h, 1)).hasSize(1);
      h.advance(Duration.ofSeconds(300)); // 5 minutes in: a server start now
      h.restart();
      h.advance(Duration.ofSeconds(1));
      var runs = ScheduleTimeTest.scheduled(h, 2);
      assertThat(runs).hasSize(2);
      assertThat(runs.get(1)).isEqualTo("2027-03-01T10:05:01Z");
    }
  }

  @Test
  void withoutTheBoxARestartDoesNotRunItAtOnce() {
    try (NodeHarness h = start(Map.of("mode", "interval", "intervalSeconds", 600))) {
      h.advance(Duration.ofSeconds(300));
      h.restart();
      h.advance(Duration.ofSeconds(60));
      assertThat(ScheduleTimeTest.scheduledSoFar(h)).isEmpty(); // 10:06: not due before 10:10
    }
  }

  @Test
  void tickingTheBoxOnASavedScheduleRunsItAtTheNextDeployAndTheLastRunNoLongerHoldsItBack() {
    try (NodeHarness h = start(Map.of("mode", "interval", "intervalSeconds", 600))) {
      h.advance(Duration.ofSeconds(601));
      assertThat(ScheduleTimeTest.scheduled(h, 1)).hasSize(1);
      assertThat(h.context(Context.Level.NODE).get(Schedule.LAST_RUN_SCHEDULE).asString()).isEqualTo("every 600s");
    }
    var withBox = new Schedule.Config("interval", 600, true, null, null, null, null, null, null, null);
    assertThat(Schedule.scheduleOf(withBox)).isNotEqualTo("every 600s");
  }

  @Test
  void theOtherModesIgnoreTheBox() {
    try (NodeHarness h =
        NodeHarness.of(Schedule.class)
            .config(Map.of("mode", "cron", "cron", "0 12 * * *", "runAtStart", true))
            .startingAt(T0)
            .start()) {
      h.advance(Duration.ofSeconds(5));
      assertThat(ScheduleTimeTest.scheduledSoFar(h)).isEmpty();
    }
  }
}
