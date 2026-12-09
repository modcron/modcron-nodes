// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Schedule in mode sun, on the engine's own scheduler under the harness's fixed clock. */
class ScheduleSunTest {
  static final Map<String, Object> LONDON =
      Map.of("mode", "sun", "latitude", 51.5074, "longitude", -0.1278);

  static NodeHarness sun(Map<String, Object> config, String start) {
    var all = new HashMap<String, Object>(LONDON);
    all.putAll(config);
    return NodeHarness.of(Schedule.class)
        .config(all)
        .timeZone("Europe/London")
        .startingAt(Instant.parse(start))
        .start();
  }

  static List<Message> got(NodeHarness h, int count) {
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (h.received("out").size() < count && System.nanoTime() < end) {
      ScheduleTimeTest.sleep(10);
    }
    ScheduleTimeTest.sleep(100);
    return h.received("out");
  }

  static String at(Message m) {
    return m.payload().get("at").asString();
  }

  @Test
  void sunriseAndSunsetByDefaultWithTheEventAndItsTimes() {
    try (NodeHarness h = sun(Map.of(), "2027-06-20T23:00:00Z")) {
      h.advance(Duration.ofDays(1));
      List<Message> out = got(h, 2);
      assertThat(out).hasSize(2);
      Message rise = out.get(0);
      Message set = out.get(1);
      assertThat(rise.tags()).containsExactly("sunrise");
      assertThat(set.tags()).containsExactly("sunset");
      assertThat(rise.payload().propertyNames())
          .containsExactly("event", "at", "scheduledFor", "offsetMinutes", "latitude", "longitude");
      assertThat(rise.payload().get("event").asString()).isEqualTo("sunrise");
      assertThat(rise.payload().has("manual")).isFalse();
      // NOAA's table for London on 21 June 2027: sunrise 04:43 BST, sunset 21:21 BST
      assertThat(at(rise)).startsWith("2027-06-21T04:4").endsWith("+01:00");
      assertThat(at(set)).startsWith("2027-06-21T21:2").endsWith("+01:00");
      assertThat(rise.payload().get("scheduledFor").asString()).isEqualTo(at(rise)); // offset 0
      assertThat(rise.payload().get("offsetMinutes").asInt()).isZero();
      assertThat(rise.payload().get("latitude").asDouble()).isEqualTo(51.5074);
      assertThat(rise.payload().get("longitude").asDouble()).isEqualTo(-0.1278);
      assertThat(at(rise)).matches("\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d\\+01:00"); // seconds too
    }
  }

  @Test
  void anOffsetMovesTheRunAndKeepsTheSunEventInScheduledFor() {
    try (NodeHarness h = sun(Map.of("events", List.of("sunset"), "offsetMinutes", -30), "2027-06-21T12:00:00Z")) {
      h.advance(Duration.ofHours(12));
      Message m = got(h, 1).getFirst();
      assertThat(m.payload().get("offsetMinutes").asInt()).isEqualTo(-30);
      Instant exact = java.time.OffsetDateTime.parse(at(m)).toInstant();
      Instant sunset = java.time.OffsetDateTime.parse(m.payload().get("scheduledFor").asString()).toInstant();
      assertThat(Duration.between(exact, sunset)).isEqualTo(Duration.ofMinutes(30));
      assertThat(m.tags()).containsExactly("sunset");
    }
  }

  @Test
  void anOffsetThatCrossesMidnightRunsOnTheNextDayAndOnlyOnce() {
    // Sunset in London on 21 June is 21:21 BST; three hours later is 00:21 on the 22nd.
    try (NodeHarness h = sun(Map.of("events", List.of("sunset"), "offsetMinutes", 180), "2027-06-21T12:00:00Z")) {
      h.advance(Duration.ofHours(40));
      List<Message> out = got(h, 2);
      assertThat(out).hasSize(2);
      assertThat(at(out.get(0))).startsWith("2027-06-22T00:2");
      assertThat(out.get(0).payload().get("scheduledFor").asString()).startsWith("2027-06-21T21:2");
      assertThat(at(out.get(1))).startsWith("2027-06-23T00:2");
    }
    // And the other way: sunrise 04:43 BST, 5 hours before is 23:43 on the day before.
    try (NodeHarness h = sun(Map.of("events", List.of("sunrise"), "offsetMinutes", -300), "2027-06-20T12:00:00Z")) {
      h.advance(Duration.ofHours(40));
      List<Message> out = got(h, 2);
      assertThat(out).hasSize(2);
      assertThat(at(out.get(0))).startsWith("2027-06-20T23:4");
      assertThat(out.get(0).payload().get("scheduledFor").asString()).startsWith("2027-06-21T04:4");
      assertThat(at(out.get(1))).startsWith("2027-06-21T23:4");
    }
  }

  @Test
  void londonsClockChangesAreFollowedInTheTimesWritten() {
    // The clocks go forward at 01:00 UTC on 28 March 2027 and back on 31 October.
    try (NodeHarness h = sun(Map.of("events", List.of("sunrise")), "2027-03-26T12:00:00Z")) {
      h.advance(Duration.ofDays(3));
      List<Message> out = got(h, 3);
      assertThat(out).hasSize(3);
      assertThat(at(out.get(0))).startsWith("2027-03-27T05:").endsWith("Z"); // GMT: ISO writes a zero offset as Z
      assertThat(at(out.get(1))).startsWith("2027-03-28T06:").endsWith("+01:00"); // BST: an hour later by the clock
      assertThat(at(out.get(2))).startsWith("2027-03-29T06:").endsWith("+01:00");
      // The sun itself did not jump: each is about 2 minutes earlier in UTC than the day before.
      var utc = out.stream().map(m -> java.time.OffsetDateTime.parse(at(m)).toInstant()).toList();
      assertThat(Duration.between(utc.get(0), utc.get(1)).toMinutes()).isBetween(1420L, 1440L);
    }
    try (NodeHarness h = sun(Map.of("events", List.of("sunset")), "2027-10-29T12:00:00Z")) {
      h.advance(Duration.ofDays(3));
      List<Message> out = got(h, 3);
      assertThat(out).hasSize(3);
      assertThat(at(out.get(0))).startsWith("2027-10-29T17:").endsWith("+01:00");
      assertThat(at(out.get(2))).startsWith("2027-10-31T16:").endsWith("Z"); // GMT: ISO writes a zero offset as Z again
    }
  }

  @Test
  void theNodesTimeZoneOnlyChangesHowTimesAreWritten() {
    Instant first;
    try (NodeHarness h = sun(Map.of("events", List.of("solar-noon")), "2027-06-21T00:00:00Z")) {
      h.advance(Duration.ofDays(1));
      first = java.time.OffsetDateTime.parse(at(got(h, 1).getFirst())).toInstant();
    }
    try (NodeHarness h = sun(Map.of("events", List.of("solar-noon"), "timeZone", "Asia/Tokyo"), "2027-06-21T00:00:00Z")) {
      h.advance(Duration.ofDays(1));
      Message m = got(h, 1).getFirst();
      assertThat(at(m)).endsWith("+09:00");
      assertThat(java.time.OffsetDateTime.parse(at(m)).toInstant()).isEqualTo(first);
    }
  }

  @Test
  void aDayWithNoEventIsSkippedWithOneLineInWords() {
    // Tromsø: the sun has set for the last time on 18 May 2027 or so, and stays up on 21 June.
    var tromso = Map.<String, Object>of("latitude", 69.6492, "longitude", 18.9553, "timeZone", "Europe/Oslo");
    try (NodeHarness h = sun(tromso, "2027-06-20T12:00:00Z")) {
      h.advance(Duration.ofDays(3));
      ScheduleTimeTest.sleep(300);
      assertThat(h.received("out")).isEmpty(); // nothing to run on, and no error
      assertThat(h.received("error")).isEmpty();
      List<String> log = h.log();
      long june21 = log.stream().filter(l -> l.contains("on 21 June")).count();
      assertThat(june21).isEqualTo(1);
      assertThat(log)
          .anyMatch(l -> l.contains("No sunrise or sunset at 69.6°N on 21 June: the sun stays up"))
          .anyMatch(l -> l.contains("No sunrise or sunset at 69.6°N on 22 June"))
          .anyMatch(l -> l.contains("on 23 June"));
    }
    var polarNight = Map.<String, Object>of("latitude", 69.6492, "longitude", 18.9553, "events", List.of("sunset", "civil-dusk"));
    try (NodeHarness h = sun(polarNight, "2027-12-20T12:00:00Z")) {
      h.advance(Duration.ofDays(2));
      List<Message> out = got(h, 2);
      assertThat(out).extracting(m -> m.tags().iterator().next()).containsOnly("civil-dusk");
      assertThat(h.log()).anyMatch(l -> l.contains("No sunset at 69.6°N on 21 December: the sun stays down"));
    }
  }

  @Test
  void aSummerWithNoAstronomicalDuskSaysSoAndTheOtherEventsStillRun() {
    try (NodeHarness h = sun(Map.of("events", List.of("sunset", "astronomical-dusk")), "2027-06-21T12:00:00Z")) {
      h.advance(Duration.ofDays(1));
      List<Message> out = got(h, 1);
      assertThat(out.getFirst().tags()).containsExactly("sunset");
      assertThat(h.log())
          .anyMatch(l -> l.contains("No astronomical dusk at 51.5°N on 21 June: the sun never gets as low as 18° below the horizon"));
    }
  }

  @Test
  void theNextRunsAreLoggedAtStartWithTheDaysWithoutAnEvent() {
    try (NodeHarness h = sun(Map.of(), "2027-06-21T00:00:00Z")) {
      assertThat(h.log()).anyMatch(l -> l.contains("Next runs: sunrise Mon 21 Jun 04:4") && l.contains("sunset Mon 21 Jun 21:2"));
      assertThat(h.log()).anyMatch(l -> l.contains("Every chosen event happens on each of the next 30 days."));
    }
    var tromso = Map.<String, Object>of("latitude", 69.6492, "longitude", 18.9553);
    try (NodeHarness h = sun(tromso, "2027-06-10T00:00:00Z")) {
      assertThat(h.log()).anyMatch(l -> l.contains("No event on ") && l.contains(" of the next 30 days"));
    }
  }

  @Test
  void aRestartNeverRepeatsARunAndAMissedOneRunsOnlyWhenAsked() {
    for (boolean runMissed : new boolean[] {false, true}) {
      try (NodeHarness h = sun(Map.of("runMissed", runMissed), "2027-06-21T00:00:00Z")) {
        h.advance(Duration.ofHours(6)); // sunrise ran
        assertThat(got(h, 1)).hasSize(1);
        h.restart();
        h.advance(Duration.ofHours(1));
        assertThat(got(h, 1)).as("not again after a restart").hasSize(1);
        // down for two days: the sunsets of the 21st and 22nd and the sunrise of the 22nd fell due
        h.stepClock(Duration.ofDays(2));
        h.restart();
        h.advance(Duration.ZERO);
        ScheduleTimeTest.sleep(300);
        if (runMissed) {
          List<Message> out = got(h, 2);
          assertThat(out).hasSize(2); // the latest missed run, once
          assertThat(at(out.get(1))).startsWith("2027-06-23T0"); // the latest missed run: the sunrise of the 23rd
        } else {
          assertThat(h.received("out")).hasSize(1);
        }
        h.advance(Duration.ofHours(24));
        assertThat(got(h, 1).size()).isGreaterThan(1);
      }
    }
  }

  @Test
  void theLastRunIsKeptAsTheInstantOfTheRun() {
    try (NodeHarness h = sun(Map.of(), "2027-06-21T00:00:00Z")) {
      h.advance(Duration.ofHours(6));
      Message m = got(h, 1).getFirst();
      assertThat(h.context(Context.Level.NODE).get(Schedule.LAST_RUN).asString())
          .isEqualTo(java.time.OffsetDateTime.parse(at(m)).toInstant().toString());
      assertThat(h.context(Context.Level.NODE).get(Schedule.LAST_RUN_SCHEDULE).asString())
          .isEqualTo("sun sunrise,sunset offset 0 at 51.5074,-0.1278");
    }
  }

  @Test
  void aChangedPlaceStartsAfreshAndAChangedTimeZoneDoesNot() {
    assertThat(Schedule.scheduleOf(configOf(Map.of("mode", "sun", "latitude", 1.0, "longitude", 2.0, "timeZone", "UTC"))))
        .isEqualTo(Schedule.scheduleOf(configOf(Map.of("mode", "sun", "latitude", 1.0, "longitude", 2.0, "timeZone", "Asia/Tokyo"))))
        .isNotEqualTo(Schedule.scheduleOf(configOf(Map.of("mode", "sun", "latitude", 1.0, "longitude", 3.0))))
        .isNotEqualTo(Schedule.scheduleOf(configOf(Map.of("mode", "sun", "latitude", 1.0, "longitude", 2.0, "offsetMinutes", 5))))
        .isNotEqualTo(Schedule.scheduleOf(configOf(Map.of("mode", "sun", "latitude", 1.0, "longitude", 2.0, "events", List.of("sunrise")))));
  }

  @Test
  void triggeredByHandSendsTheNextRunNowAndDoesNotMoveTheSchedule() {
    try (NodeHarness h = sun(Map.of("events", List.of("sunset")), "2027-06-21T12:00:00Z")) {
      h.trigger();
      Message m = h.next("out");
      assertThat(m.tags()).containsExactly("sunset");
      assertThat(at(m)).startsWith("2027-06-21T13:00:00+01:00");
      assertThat(m.payload().get("manual").asBoolean()).isTrue();
      assertThat(m.payload().get("scheduledFor").asString()).startsWith("2027-06-21T21:2");
      assertThat(h.context(Context.Level.NODE)).doesNotContainKey(Schedule.LAST_RUN);
      h.advance(Duration.ofHours(10));
      assertThat(got(h, 2)).hasSize(2);
    }
  }

  @Test
  void disablingStopsItAndEnablingGoesOnWithTheNextRun() {
    try (NodeHarness h = sun(Map.of("events", List.of("sunset")), "2027-06-21T12:00:00Z")) {
      h.disable();
      h.advance(Duration.ofHours(12));
      ScheduleTimeTest.sleep(200);
      assertThat(h.received("out")).isEmpty();
      h.enable();
      h.advance(Duration.ofHours(24));
      assertThat(got(h, 1)).hasSize(1);
    }
  }

  /**
   * An emit the flow refuses for want of memory (Overloaded, a kind of TriggerDisabled) waits for
   * room, then is a missed run said by the node's alarm: the next one is armed all the same, the
   * others of the same group still go, and the next run that starts ends the alarm.
   */
  @Test
  void aRunRefusedForWantOfMemoryIsAMissedRunAndTheNextGoes() {
    var host = new TestHost<>(configOf(Map.of("mode", "sun", "latitude", 51.5074, "longitude", -0.1278)));
    host.clock = java.time.Clock.fixed(Instant.parse("2027-06-21T00:00:00Z"), java.time.ZoneOffset.UTC);
    Schedule schedule = new Schedule();
    schedule.mostWait = java.time.Duration.ofMillis(100);
    schedule.start(host);
    String first = host.cronExpression; // the sunrise
    var tick = host.tick;
    host.emitRefusal = new com.modcron.node.Overloaded("the flow is full");
    tick.accept(new com.modcron.node.ScheduledRun(Instant.parse("2027-06-21T03:43:00Z"), Instant.parse("2027-06-21T03:43:00Z")));
    assertThat(host.emitted).isEmpty();
    assertThat(host.logLines).anyMatch(l -> l.contains("The 03:43 sunrise run did not start: the server was busy"));
    assertThat(host.alarms).anyMatch(l -> l.contains("run did not start"));
    assertThat(host.cronExpression).as("the next run is armed").isNotEqualTo(first);
    host.emitRefusal = null;
    host.tick.accept(new com.modcron.node.ScheduledRun(Instant.parse("2027-06-21T20:21:00Z"), Instant.parse("2027-06-21T20:21:00Z")));
    assertThat(host.emitted).hasSize(1);
    assertThat(host.alarmsCleared.get()).as("the run that started ends the alarm").isPositive();
  }

  // ---------------------------------------------------------------- the draft check

  static Schedule.Config configOf(Map<String, Object> values) {
    return Configs.build(Schedule.Config.class, values);
  }

  static List<String> problems(Map<String, Object> values) {
    return new Schedule().validate(configOf(values), null).stream().map(Problem::message).toList();
  }

  @Test
  void theDraftCheckSaysWhatIsWrongInWords() {
    assertThat(problems(LONDON)).isEmpty();
    assertThat(problems(Map.of("mode", "sun", "longitude", 1.0))).singleElement().asString().contains("Latitude is empty");
    assertThat(problems(Map.of("mode", "sun", "latitude", 1.0))).singleElement().asString().contains("Longitude is empty");
    assertThat(problems(Map.of("mode", "sun")))
        .containsExactly("Sun mode needs a place: set Latitude and Longitude, or the server's modcron.location.");
    assertThat(problems(Map.of("mode", "sun", "latitude", 91.0, "longitude", 0.0))).singleElement().asString().contains("-90");
    assertThat(problems(Map.of("mode", "sun", "latitude", 0.0, "longitude", 181.0))).singleElement().asString().contains("-180");
    assertThat(problems(Map.of("mode", "sun", "latitude", 78.2, "longitude", 15.6))).singleElement().asString().contains("72°");
    assertThat(problems(Map.of("mode", "sun", "latitude", 0.0, "longitude", 0.0, "events", List.of())))
        .singleElement().asString().contains("at least one event");
    assertThat(problems(Map.of("mode", "sun", "latitude", 0.0, "longitude", 0.0, "offsetMinutes", 2000)))
        .singleElement().asString().contains("-1440");
    assertThat(problems(Map.of("mode", "sun", "latitude", 0.0, "longitude", 0.0, "timeZone", "Mars/Base")))
        .singleElement().asString().contains("Unknown time zone");
  }

  static com.modcron.node.DraftView draftWithPlace(com.modcron.node.GeoPoint place) {
    return new com.modcron.node.DraftView() {
      public boolean reachableDownstream(String t) { return false; }
      public boolean reachableUpstream(String t) { return false; }
      public boolean secretExists(String n) { return false; }
      public boolean variableExists(String n) { return false; }
      public boolean outputWired(String o) { return false; }
      @Override
      public java.util.Optional<com.modcron.node.GeoPoint> location() {
        return java.util.Optional.ofNullable(place);
      }
    };
  }

  @Test
  void emptyFieldsMeanTheServersPlaceAndNeitherIsRefusedInWords() {
    var config = configOf(Map.of("mode", "sun"));
    var node = new Schedule();
    assertThat(node.validate(config, draftWithPlace(new com.modcron.node.GeoPoint(51.5072, -0.1276)))).isEmpty();
    assertThat(node.validate(config, draftWithPlace(null)))
        .extracting(Problem::message)
        .singleElement().asString().startsWith("Sun mode needs a place");
    // explicit fields need no server place
    assertThat(node.validate(configOf(LONDON), draftWithPlace(null))).isEmpty();
  }

  @Test
  void theServersPlaceIsUsedWhenTheFieldsAreEmptyAndExplicitFieldsWin() {
    try (NodeHarness h =
        NodeHarness.of(Schedule.class)
            .config(Map.of("mode", "sun", "events", List.of("sunset")))
            .location(51.5072, -0.1276)
            .timeZone("Europe/London")
            .startingAt(Instant.parse("2027-06-21T12:00:00Z"))
            .start()) {
      h.advance(Duration.ofHours(12));
      Message m = got(h, 1).getFirst();
      assertThat(m.payload().get("latitude").asDouble()).isEqualTo(51.5072);
      assertThat(m.payload().get("longitude").asDouble()).isEqualTo(-0.1276);
      assertThat(at(m)).startsWith("2027-06-21T21:2");
    }
    try (NodeHarness h =
        NodeHarness.of(Schedule.class)
            .config(Map.of("mode", "sun", "events", List.of("sunset"), "latitude", -33.8688, "longitude", 151.2093))
            .location(51.5072, -0.1276)
            .timeZone("Europe/London")
            .startingAt(Instant.parse("2027-06-21T12:00:00Z"))
            .start()) {
      h.advance(Duration.ofHours(24)); // Sydney's sunset of the 21st has gone
      assertThat(got(h, 1).getFirst().payload().get("latitude").asDouble()).isEqualTo(-33.8688);
    }
  }

  @Test
  void withNoPlaceAtStartItSaysSoInWordsAndRunsNothing() {
    var host = new TestHost<>(configOf(Map.of("mode", "sun")));
    new Schedule().start(host);
    assertThat(host.logLines).anyMatch(l -> l.contains("Sun mode needs a place"));
    assertThat(host.cronExpression).isNull();
  }

  @Test
  void aChangedServerPlaceStartsTheScheduleAfresh() {
    var c = configOf(Map.of("mode", "sun"));
    assertThat(Schedule.scheduleOf(c, java.util.Optional.of(new com.modcron.node.GeoPoint(1, 2))))
        .isNotEqualTo(Schedule.scheduleOf(c, java.util.Optional.of(new com.modcron.node.GeoPoint(1, 3))));
  }

  @Test
  void anUnknownEventIsRefusedOnceByTheServersOwnCheckOfAMultiChoice() {
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> sun(Map.of("events", List.of("sunnset")), "2027-06-21T00:00:00Z").close())
        .hasMessageContaining("sunnset");
  }

  @Test
  void anIdPastTheDraftCheckIsSkippedAndNoKnownEventIsSaidInWords() {
    var host = new TestHost<>(configOf(Map.of("mode", "sun", "latitude", 51.5, "longitude", 0.0, "events", List.of("sunnset", "sunset"))));
    new Schedule().start(host);
    assertThat(host.cronExpression).isNotNull(); // sunset still runs; no crash
    var none = new TestHost<>(configOf(Map.of("mode", "sun", "latitude", 51.5, "longitude", 0.0, "events", List.of("sunnset"))));
    new Schedule().start(none);
    assertThat(none.logLines).anyMatch(l -> l.contains("no event to run on"));
    assertThat(none.cronExpression).isNull();
  }

  @Test
  void theDefaultsAreSunriseAndSunsetWithNoOffset() {
    var c = configOf(Map.of("mode", "sun", "latitude", 1.0, "longitude", 2.0));
    assertThat(c.events()).containsExactly("sunrise", "sunset");
    assertThat(c.offsetMinutes()).isZero();
  }
}
