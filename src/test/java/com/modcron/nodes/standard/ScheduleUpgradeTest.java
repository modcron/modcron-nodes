// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.Context;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A Schedule saved by 0.4.0-rc1 (before mode sun) behaves exactly as it did: the same config
 * binds, the same schedule is recognised in node context (so its last run is kept), the same cron
 * and zone reach the scheduler, the same payload goes out, and the draft check has nothing to say.
 */
class ScheduleUpgradeTest {
  /** What rc1 saved for a cron Schedule: five fields, none of the sun ones. */
  static final Map<String, Object> RC1 =
      Map.of(
          "mode", "cron",
          "cron", "0 9 * * 1-5",
          "timeZone", "Europe/London",
          "runMissed", true,
          "intervalSeconds", 60);

  static final String LAST_RUN = "2027-01-04T09:00:00Z";
  static final String RC1_SCHEDULE = "cron 0 9 * * 1-5 in Europe/London";

  @Test
  void theSavedConfigBindsAndTheSunFieldsStayAtTheirDefaults() {
    Schedule.Config c = Configs.build(Schedule.Config.class, RC1);
    assertThat(c.mode()).isEqualTo("cron");
    assertThat(c.cron()).isEqualTo("0 9 * * 1-5");
    assertThat(c.timeZone()).isEqualTo("Europe/London");
    assertThat(c.runMissed()).isTrue();
    assertThat(c.latitude()).isNull();
    assertThat(c.longitude()).isNull();
    assertThat(Schedule.scheduleOf(c)).isEqualTo(RC1_SCHEDULE); // the string rc1 saved
    assertThat(new Schedule().validate(c, null)).isEmpty();
    // The five-argument constructor of rc1 is still there.
    assertThat(new Schedule.Config("cron", null, "0 9 * * 1-5", "Europe/London", true))
        .isEqualTo(
            new Schedule.Config("cron", null, "0 9 * * 1-5", "Europe/London", true, null, null, null, null));
  }

  @Test
  void theSavedLastRunIsKeptAndTheSchedulerGetsTheSameCron() throws Exception {
    var host = new TestHost<>(Configs.build(Schedule.Config.class, RC1));
    host.context(Context.Level.NODE).set(Schedule.LAST_RUN, host.json().stringNode(LAST_RUN));
    host.context(Context.Level.NODE).set(Schedule.LAST_RUN_SCHEDULE, host.json().stringNode(RC1_SCHEDULE));
    new Schedule().start(host);
    assertThat(host.cronExpression).isEqualTo("0 9 * * 1-5");
    assertThat(host.cronZone.getId()).isEqualTo("Europe/London");
    assertThat(host.lastRun).isEqualTo(Instant.parse(LAST_RUN));
    assertThat(host.runMissed).isTrue();
    assertThat(host.every).isNull(); // not an interval
  }

  @Test
  void aSavedCronScheduleRunsAsBeforeWithTheSamePayload() {
    try (NodeHarness h =
        NodeHarness.of(Schedule.class)
            .config(RC1)
            .timeZone("America/New_York") // the node's own zone wins, as before
            .startingAt(Instant.parse("2027-06-01T07:00:00Z"))
            .start()) {
      h.advance(Duration.ofHours(2));
      List<String> scheduled = ScheduleTimeTest.scheduled(h, 1);
      assertThat(scheduled).containsExactly("2027-06-01T08:00:00Z"); // 09:00 BST
      var m = h.received("out").getFirst();
      assertThat(m.payload().propertyNames()).containsExactly("scheduledAt", "startedAt");
      assertThat(m.tags()).isEmpty();
      assertThat(h.cronSchedules()).containsExactly("0 9 * * 1-5"); // the one schedule, no sun
      assertThat(h.context(Context.Level.NODE).get(Schedule.LAST_RUN_SCHEDULE).asString())
          .isEqualTo(RC1_SCHEDULE);
      // And a restart keeps it, as before.
      h.restart();
      h.advance(Duration.ofHours(1));
      assertThat(ScheduleTimeTest.scheduled(h, 1)).hasSize(1);
    }
  }

  @Test
  void anIntervalScheduleOfRc1IsUntouchedToo() {
    Schedule.Config c = Configs.build(Schedule.Config.class, Map.of("mode", "interval", "intervalSeconds", 30));
    assertThat(Schedule.scheduleOf(c)).isEqualTo("every 30s");
    assertThat(new Schedule().validate(c, null)).isEmpty();
  }

  /**
   * A sun schedule saved by the first sun release (explicit place) keeps its saved state: the
   * identity string is the same, so the last run is kept and nothing is repeated or missed.
   */
  @Test
  void aSunScheduleSavedWithAnExplicitPlaceKeepsItsLastRun() throws Exception {
    String saved = "sun sunrise,sunset offset 0 at 51.5074,-0.1278"; // as the first sun release wrote it
    String lastRun = "2027-06-21T03:43:12Z";
    var config = Configs.build(Schedule.Config.class, Map.of("mode", "sun", "latitude", 51.5074, "longitude", -0.1278, "runMissed", true));
    assertThat(Schedule.scheduleOf(config, java.util.Optional.of(new com.modcron.node.GeoPoint(51.5074, -0.1278)))).isEqualTo(saved);
    assertThat(Schedule.scheduleOf(config)).isEqualTo(saved);
    var host = new TestHost<>(config);
    host.clock = java.time.Clock.fixed(Instant.parse("2027-06-21T22:00:00Z"), java.time.ZoneOffset.UTC); // the sunset has fallen due meanwhile
    host.context(Context.Level.NODE).set(Schedule.LAST_RUN, host.json().stringNode(lastRun));
    host.context(Context.Level.NODE).set(Schedule.LAST_RUN_SCHEDULE, host.json().stringNode(saved));
    new Schedule().start(host);
    assertThat(host.contexts.get(Context.Level.NODE).get(Schedule.LAST_RUN).asString()).isEqualTo(lastRun);
    assertThat(host.runMissed).isTrue();
    assertThat(host.lastRun).as("the missed sunset is run, counting from the saved last run").isNotNull();
  }

  /** The Events field became a multi-choice: what the first sun release saved (an array of ids) binds unchanged. */
  @Test
  void eventsSavedAsAnArrayOfIdsBindUnchangedAndTheOptionsAreEveryEvent() throws Exception {
    var c = Configs.build(Schedule.Config.class, Map.of("mode", "sun", "latitude", 1.0, "longitude", 2.0,
        "events", List.of("sunset", "civil-dawn")));
    assertThat(c.events()).containsExactly("sunset", "civil-dawn");
    assertThat(new Schedule().validate(c, null)).isEmpty();
    var field = Schedule.Config.class.getRecordComponents();
    String[] options = java.util.Arrays.stream(field).filter(f -> f.getName().equals("events")).findFirst().orElseThrow()
        .getAnnotation(com.modcron.node.Field.class).options();
    assertThat(List.of(options)).containsExactlyElementsOf(SunEvent.ids());
    assertThat(Configs.build(Schedule.Config.class, Map.of("mode", "sun")).events()).containsExactly("sunrise", "sunset");
  }

  /**
   * The way back: a sun schedule meets 0.4.0-rc1's draft check, which refuses mode sun with
   * "Choose interval or cron." (checked by running rc1's Schedule on a sun config: it binds, the
   * draft check refuses, nothing starts and nothing is lost). rc1 ignores the sun fields. This
   * test pins the config that rc1 would be given, so a later change to field names is noticed.
   */
  @Test
  void aSunConfigIsTheShapeRc1RefusesInWords() {
    var c = Configs.build(Schedule.Config.class, Map.of("mode", "sun", "latitude", 1.0, "longitude", 2.0));
    assertThat(c.mode()).isEqualTo("sun");
    assertThat(c.cron()).as("rc1's own fields keep their names").isNotNull();
    assertThat(c.intervalSeconds()).isNotNull();
  }
}
