// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Schedule and time: daylight saving, clock steps, restarts and triggers by
 * hand, on the engine's own scheduler under the harness's clock.
 */
class ScheduleTimeTest {

  static NodeHarness cron(String expression, String start, Map<String, Object> more) {
    var config = new java.util.HashMap<String, Object>(Map.of("mode", "cron", "cron", expression));
    config.putAll(more);
    return NodeHarness.of(Schedule.class)
        .config(config)
        .timeZone("Europe/London")
        .startingAt(Instant.parse(start))
        .start();
  }

  static NodeHarness every(int seconds, String start) {
    return NodeHarness.of(Schedule.class)
        .config(Map.of("mode", "interval", "intervalSeconds", seconds))
        .startingAt(Instant.parse(start))
        .start();
  }

  /**
   * The scheduledAt of everything emitted so far, once there are at least {@code count} (messages
   * reach the harness's output on threads of their own), after a short look for any more.
   */
  static List<String> scheduled(NodeHarness h, int count) {
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (h.received("out").size() < count && System.nanoTime() < end) {
      sleep(10);
    }
    sleep(100);
    return h.received("out").stream().map(m -> m.payload().get("scheduledAt").asString()).toList();
  }

  /**
   * The scheduledAt of everything emitted so far, after one second: for a check that nothing (more)
   * came. The clock is the harness's, moved by the test, so a run that is due fires as the clock
   * passes it and reaches the output within a fraction of a second; waiting the full ten seconds of
   * {@link #scheduled} for a run that is not due only made such a check take ten seconds.
   */
  static List<String> scheduledSoFar(NodeHarness h) {
    sleep(1000);
    return h.received("out").stream().map(m -> m.payload().get("scheduledAt").asString()).toList();
  }

  static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  @Test
  void inLondonOneThirtyRunsJustAfterTheJumpInMarchAndOnceInOctober() {
    // No time zone on the node: the server's (Europe/London here) applies.
    try (NodeHarness h = cron("0 30 1 * * *", "2027-03-27T12:00:00Z", Map.of())) {
      h.advance(Duration.ofDays(2));
      assertThat(scheduled(h, 2))
          .containsExactly("2027-03-28T01:00:00Z", "2027-03-29T00:30:00Z"); // 02:00 BST, 01:30 BST
    }
    try (NodeHarness h = cron("30 1 * * *", "2027-10-30T12:00:00Z", Map.of())) {
      h.advance(Duration.ofDays(2));
      assertThat(scheduled(h, 2))
          .containsExactly("2027-10-31T00:30:00Z", "2027-11-01T01:30:00Z"); // 01:30 BST, 01:30 GMT
    }
  }

  @Test
  void aZoneOnTheNodeWinsOverTheServers() {
    try (NodeHarness h = cron("0 9 * * *", "2027-06-01T00:00:00Z", Map.of("timeZone", "UTC"))) {
      h.advance(Duration.ofDays(1));
      assertThat(scheduled(h, 1)).containsExactly("2027-06-01T09:00:00Z");
    }
  }

  @Test
  void aClockSteppedBackDoesNotRunTheSameTimeTwice() {
    try (NodeHarness h = cron("0 9 * * *", "2027-06-01T07:58:00Z", Map.of())) { // 08:58 BST
      h.advance(Duration.ofMinutes(3));
      assertThat(scheduled(h, 1)).containsExactly("2027-06-01T08:00:00Z");
      h.stepClock(Duration.ofMinutes(-10));
      h.advance(Duration.ofMinutes(30));
      assertThat(scheduled(h, 1)).hasSize(1);
      // And across a restart with the clock still behind.
      h.stepClock(Duration.ofMinutes(-30));
      h.restart();
      h.advance(Duration.ofMinutes(45));
      assertThat(scheduled(h, 1)).hasSize(1);
    }
  }

  @Test
  void aClockSteppedForwardRunsWithinAMinute() {
    try (NodeHarness h = cron("0 9 * * *", "2027-06-01T06:00:00Z", Map.of())) { // 07:00 BST
      h.advance(Duration.ofMinutes(1));
      h.stepClock(Duration.ofMinutes(125)); // 09:06 BST
      h.advance(Duration.ofMinutes(1));
      Message m = h.next("out");
      assertThat(m.payload().get("scheduledAt").asString()).isEqualTo("2027-06-01T08:00:00Z");
      assertThat(Instant.parse(m.payload().get("startedAt").asString()))
          .isBefore(Instant.parse("2027-06-01T08:08:00Z"));
      h.advance(Duration.ofHours(3));
      assertThat(scheduled(h, 1)).hasSize(1);
    }
  }

  @Test
  void anIntervalCountsFromTheLastRunAcrossRestarts() {
    try (NodeHarness h = every(600, "2027-06-01T10:00:00Z")) {
      h.advance(Duration.ofMinutes(10));
      assertThat(scheduled(h, 1)).containsExactly("2027-06-01T10:10:00Z");
      // Restarted (a deploy, say) every 4 minutes: the interval still runs every 10.
      for (int i = 0; i < 5; i++) {
        h.advance(Duration.ofMinutes(4));
        h.restart();
      }
      h.advance(Duration.ofMinutes(1)); // 10:31
      assertThat(scheduled(h, 3))
          .containsExactly("2027-06-01T10:10:00Z", "2027-06-01T10:20:00Z", "2027-06-01T10:30:00Z");
      assertThat(h.context(Context.Level.NODE).get("lastRun").asString())
          .isEqualTo("2027-06-01T10:30:00Z");
    }
  }

  @Test
  void anIntervalOverdueAfterARestartRunsAtOnce() {
    try (NodeHarness h = every(600, "2027-06-01T10:00:00Z")) {
      h.advance(Duration.ofMinutes(10));
      h.stepClock(Duration.ofHours(1)); // as if the server had been down for an hour
      h.restart();
      h.advance(Duration.ZERO);
      assertThat(scheduled(h, 2)).containsExactly("2027-06-01T10:10:00Z", "2027-06-01T10:20:00Z");
    }
  }

  @Test
  void aMissedCalendarRunIsSkippedUnlessAskedFor() {
    for (boolean runMissed : new boolean[] {false, true}) {
      try (NodeHarness h =
          cron("0 9 * * *", "2027-06-01T07:59:00Z", Map.of("runMissed", runMissed))) {
        h.advance(Duration.ofMinutes(2));
        h.stepClock(Duration.ofDays(2)); // down for two days
        h.restart();
        h.advance(Duration.ZERO);
        if (runMissed) {
          assertThat(scheduled(h, 2))
              .containsExactly("2027-06-01T08:00:00Z", "2027-06-03T08:00:00Z");
        } else {
          assertThat(scheduled(h, 1)).containsExactly("2027-06-01T08:00:00Z");
        }
      }
    }
  }

  @Test
  void aTriggerByHandDoesNotMoveTheSchedule() {
    try (NodeHarness h = every(600, "2027-06-01T10:00:00Z")) {
      h.advance(Duration.ofMinutes(5));
      h.trigger();
      assertThat(h.context(Context.Level.NODE)).doesNotContainKey("lastRun");
      h.advance(Duration.ofMinutes(5));
      assertThat(scheduled(h, 2)).containsExactly("2027-06-01T10:05:00Z", "2027-06-01T10:10:00Z");
      h.trigger();
      h.restart();
      h.advance(Duration.ofMinutes(10));
      assertThat(scheduled(h, 4)).hasSize(4).last().isEqualTo("2027-06-01T10:20:00Z");
    }
    try (NodeHarness h = cron("0 9 * * *", "2027-06-01T07:00:00Z", Map.of())) {
      h.trigger();
      h.advance(Duration.ofHours(2));
      assertThat(scheduled(h, 2)).containsExactly("2027-06-01T07:00:00Z", "2027-06-01T08:00:00Z");
    }
  }

  /**
   * The draft check asks the scheduler: an expression that can never run is refused, with the
   * scheduler's words; what the engine accepts passes, Sunday ranges included.
   */
  @Test
  void aCronThatCanNeverRunIsRefusedByTheDraftCheck() {
    for (String never : List.of("0 0 30 2 *", "0 0 1 * 1#2", "0 0 31 4 *")) {
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () -> cron(never, "2027-01-01T00:00:00Z", Map.of()).close())
          .as(never)
          .hasMessageContaining("never runs");
    }
    try (NodeHarness h = cron("0 9 * * FRI-SUN", "2027-01-01T00:00:00Z", Map.of())) {
      h.advance(Duration.ofHours(10));
      assertThat(scheduled(h, 1)).containsExactly("2027-01-01T09:00:00Z");
    }
  }

  /**
   * validate is Cron.check, the scheduler's own parser: a never-running expression is refused with
   * its words, also with no draft at hand; Sunday ranges pass.
   */
  @Test
  void validateIsTheSchedulersOwnCheck() {
    var node = new Schedule();
    assertThat(node.validate(new Schedule.Config("cron", null, "0 0 30 2 *", null, null), null))
        .extracting(com.modcron.node.Problem::message)
        .singleElement()
        .asString()
        .contains("never runs");
    for (String ok : List.of("0 0 * * SAT-SUN", "0 0 * * FRI-SUN", "0 0 * * MON-SUN")) {
      assertThat(node.validate(new Schedule.Config("cron", null, ok, null, null), null))
          .as(ok)
          .isEmpty();
    }
  }

  /**
   * A deploy that changes the schedule forgets the old schedule's last run:
   * 09:00 becoming 08:00 at 10:00, with "run a missed run" on, runs nothing at once. A config
   * change that keeps the schedule (the missed-run switch alone) keeps it.
   */
  @Test
  void aChangedScheduleStartsAfreshFromTheDeploy() throws Exception {
    String lastRun = "2027-01-04T09:00:00Z";
    var nine = new Schedule.Config("cron", null, "0 9 * * *", "", true);
    var host = new TestHost<>(nine);
    host.context(Context.Level.NODE)
        .set(Schedule.LAST_RUN, host.json().stringNode(lastRun)); // before the rule: no schedule
    new Schedule().start(host);
    assertThat(host.lastRun).isEqualTo(Instant.parse(lastRun)); // kept

    var eight = new TestHost<>(new Schedule.Config("cron", null, "0 8 * * *", "", true));
    eight.contexts.putAll(host.contexts);
    new Schedule().start(eight);
    assertThat(eight.lastRun).isNull(); // the old schedule's 09:00 is forgotten
    assertThat(eight.runMissed).isTrue();
    assertThat(eight.contexts.get(Context.Level.NODE)).doesNotContainKey(Schedule.LAST_RUN);
    assertThat(eight.contexts.get(Context.Level.NODE).get(Schedule.LAST_RUN_SCHEDULE).asString())
        .isEqualTo("cron 0 8 * * * in the server's time zone");

    // The same schedule again (only the missed-run switch differs, spaces too): last run kept.
    eight.contexts.get(Context.Level.NODE).put(Schedule.LAST_RUN, host.json().stringNode(lastRun));
    var again = new TestHost<>(new Schedule.Config("cron", null, " 0  8 * * * ", "", false));
    again.contexts.putAll(eight.contexts);
    new Schedule().start(again);
    assertThat(again.lastRun).isEqualTo(Instant.parse(lastRun));

    // Another time zone, the interval, or the mode: afresh each time.
    for (Schedule.Config changed :
        List.of(
            new Schedule.Config("cron", null, "0 8 * * *", "Europe/London", true),
            new Schedule.Config("interval", 60, null, null, null),
            new Schedule.Config("interval", 30, null, null, null))) {
      var before = again.contexts.get(Context.Level.NODE);
      before.put(Schedule.LAST_RUN, host.json().stringNode(lastRun));
      var h = new TestHost<>(changed);
      h.contexts.putAll(again.contexts);
      new Schedule().start(h);
      assertThat(h.lastRun).as(changed.toString()).isNull();
      again = h;
    }
  }

  /** On the harness: a restart that keeps the schedule keeps its last run and its schedule. */
  @Test
  void aRestartWithTheSameScheduleKeepsTheLastRun() {
    try (NodeHarness h = cron("0 9 * * *", "2027-01-04T08:00:00Z", Map.of("runMissed", true))) {
      h.advance(Duration.ofHours(1));
      assertThat(scheduled(h, 1)).containsExactly("2027-01-04T09:00:00Z");
      h.restart();
      assertThat(h.context(Context.Level.NODE).get(Schedule.LAST_RUN).asString())
          .isEqualTo("2027-01-04T09:00:00Z");
      assertThat(h.context(Context.Level.NODE).get(Schedule.LAST_RUN_SCHEDULE).asString())
          .isEqualTo("cron 0 9 * * * in the server's time zone");
      h.advance(Duration.ofHours(1));
      assertThat(scheduled(h, 1)).containsExactly("2027-01-04T09:00:00Z"); // not again
    }
  }

  /**
   * Never twice for the same scheduled time, unless the clock itself was corrected by more than
   * three hours: then the times in between happen again, and the event clock-corrected (with its
   * node log line) says so once, naming them.
   */
  @Test
  void aClockCorrectedByMoreThanThreeHoursIsSaidOnce() {
    try (NodeHarness h = cron("0 * * * *", "2027-06-02T09:59:30Z", Map.of())) {
      h.advance(Duration.ofMinutes(1)); // 11:00 BST runs, the clock 4 hours ahead
      assertThat(scheduled(h, 1)).containsExactly("2027-06-02T10:00:00Z");
      h.stepClock(Duration.ofHours(-4));
      h.advance(Duration.ofHours(4).plusMinutes(1));
      assertThat(scheduled(h, 5))
          .containsExactly(
              "2027-06-02T10:00:00Z",
              "2027-06-02T07:00:00Z",
              "2027-06-02T08:00:00Z",
              "2027-06-02T09:00:00Z",
              "2027-06-02T10:00:00Z"); // 08:00 to 11:00 BST again
      List<String> told = h.log().stream().filter(l -> l.startsWith("clock-corrected")).toList();
      assertThat(told).hasSize(1);
      assertThat(told.getFirst())
          .contains("The clock went back 4 h")
          .contains(
              "runs between 2027-06-02 08:00 and 2027-06-02 11:00 will happen again. Times are in"
                  + " Europe/London.");
    }
  }

  /**
   * A scheduled time runs at most once and never quietly: a stop while a run's message is being
   * sent (noted before the emit, cleared after its last run is saved) is found by the next start,
   * which takes the run as run (it does not send it again) and says it may have run.
   */
  @Test
  void aRunCutShortByAStopIsNotRunAgainAndIsSaidToHaveMaybeRun() throws Exception {
    var config = new Schedule.Config("cron", null, "0 2 * * *", "UTC", true);
    var host = new TestHost<>(config);
    host.context(Context.Level.NODE)
        .set(Schedule.LAST_RUN_SCHEDULE, host.json().stringNode("cron 0 2 * * * in UTC"));
    host.context(Context.Level.NODE)
        .set(Schedule.LAST_RUN, host.json().stringNode("2027-01-03T02:00:00Z"));
    host.context(Context.Level.NODE)
        .set(Schedule.FIRING, host.json().stringNode("2027-01-04T02:00:00Z"));
    new Schedule().start(host);
    assertThat(host.lastRun).isEqualTo(Instant.parse("2027-01-04T02:00:00Z")); // taken as run
    assertThat(host.contexts.get(Context.Level.NODE)).doesNotContainKey(Schedule.FIRING);
    assertThat(host.alarms)
        .anyMatch(a -> a.startsWith("The 2027-01-04 02:00 run may have run: the server stopped"));
    assertThat(host.emitted).isEmpty();

    // the next run that goes out saves its time, leaves no note, and ends the alarm
    host.tick.accept(
        new com.modcron.node.ScheduledRun(
            Instant.parse("2027-01-05T02:00:00Z"), Instant.parse("2027-01-05T02:00:00Z")));
    assertThat(host.emitted).hasSize(1);
    assertThat(host.contexts.get(Context.Level.NODE).get(Schedule.LAST_RUN).asString())
        .isEqualTo("2027-01-05T02:00:00Z");
    assertThat(host.contexts.get(Context.Level.NODE)).doesNotContainKey(Schedule.FIRING);
    assertThat(host.alarmsCleared.get()).isPositive();
  }

  /**
   * A stop while a run waits for room (every try refused) leaves no note: the run certainly did not
   * go out, so the next start neither takes it as run nor says "may have run"; with missed runs on,
   * the start is given the last run before it, so the engine runs it as missed.
   */
  @Test
  void aStopWhileARunWaitsForRoomLeavesItUnrunForTheNextStart() throws Exception {
    var config = new Schedule.Config("cron", null, "0 2 * * *", "UTC", true);
    var host = new TestHost<>(config);
    host.context(Context.Level.NODE)
        .set(Schedule.LAST_RUN_SCHEDULE, host.json().stringNode("cron 0 2 * * * in UTC"));
    host.context(Context.Level.NODE)
        .set(Schedule.LAST_RUN, host.json().stringNode("2027-01-03T02:00:00Z"));
    new Schedule().start(host);
    host.emitRefusal = new com.modcron.node.Overloaded("the inbox of 'g' is closed");
    var tick = host.tick;
    Thread waiting =
        Thread.ofVirtual()
            .start(
                () ->
                    tick.accept(
                        new com.modcron.node.ScheduledRun(
                            Instant.parse("2027-01-04T02:00:00Z"),
                            Instant.parse("2027-01-04T02:00:00Z"))));
    Thread.sleep(300); // it waits for room (half a minute until a period is seen)
    waiting.interrupt(); // the server stops
    waiting.join(5_000);
    assertThat(waiting.isAlive()).isFalse();
    assertThat(host.contexts.get(Context.Level.NODE)).doesNotContainKey(Schedule.FIRING);

    var after = new TestHost<>(config);
    after.contexts.putAll(host.contexts);
    new Schedule().start(after);
    assertThat(after.lastRun).isEqualTo(Instant.parse("2027-01-03T02:00:00Z")); // 01-04 still due
    assertThat(after.runMissed).isTrue();
    assertThat(after.alarms).noneMatch(a -> a.contains("may have run"));
  }
}
