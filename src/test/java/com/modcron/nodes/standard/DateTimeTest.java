// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.node.Configs;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import org.junit.jupiter.api.Test;

/**
 * The Date/Time node with a fixed clock (2026-06-15 12:00:00 UTC), in the zones whose clock changes
 * the node's rules are about: Europe/London and America/New_York, in 2026.
 */
class DateTimeTest {
  static final Instant NOW = Instant.parse("2026-06-15T12:00:00Z");
  static final String LONDON = "Europe/London";
  static final String NEW_YORK = "America/New_York";

  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    // most tests read the result as the whole payload and leave the zone out
    m.put("resultAt", "payload");
    m.put("writeZone", false);
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  /** A test run of the node in an engine whose server time zone is {@code zone}. */
  static com.modcron.engine.SimulationResult testRun(String zone, String config, String payload) {
    var scheduler = com.modcron.engine.schedule.ClockScheduler.system(java.time.ZoneId.of(zone));
    try {
      return NodeTester.of(DateTime.class)
          .setUp(
              new NodeTester.SetUp() {
                @Override
                public void configure(com.modcron.engine.EngineBuilder builder) {
                  builder.scheduler(scheduler);
                }
              })
          .run(config, payload);
    } finally {
      scheduler.close();
    }
  }

  /** The server's time zone (modcron.time-zone) for harnesses made now; UTC unless a test says. */
  static final ThreadLocal<String> SERVER = ThreadLocal.withInitial(() -> "UTC");

  /** Runs the body with the server's time zone set to {@code zone}, for harnesses it makes. */
  static <T> T serverIn(String zone, Callable<T> body) throws Exception {
    String before = SERVER.get();
    SERVER.set(zone);
    try {
      return body.call();
    } finally {
      SERVER.set(before);
    }
  }

  static NodeHarness harness(Map<String, Object> config) {
    return NodeHarness.of(DateTime.class).config(config).startingAt(NOW).timeZone(SERVER.get()).start();
  }

  /** The text the node puts at payload (the default result path) for a payload value. */
  static String run(Map<String, Object> config, String payload) {
    try (NodeHarness h = harness(config)) {
      h.send(payload);
      return h.next("out").payload().asString();
    }
  }

  static String ofText(Map<String, Object> config, String text) {
    return run(config, "\"" + text + "\"");
  }

  static String error(Map<String, Object> config, String payload) {
    try (NodeHarness h = harness(config)) {
      h.send(payload);
      return h.nextError().error().what();
    }
  }

  // ------------------------------------------------------------- now

  @Test
  void nowIsTheClockOfTheNodeInTheServersZoneOrTheOneNamed() throws Exception {
    assertThat(serverIn(LONDON, () -> run(config(), "{}"))).isEqualTo("2026-06-15T13:00:00+01:00");
    assertThat(serverIn("UTC", () -> run(config(), "{}"))).isEqualTo("2026-06-15T12:00:00Z");
    assertThat(run(config("timeZone", NEW_YORK), "{}")).isEqualTo("2026-06-15T08:00:00-04:00");
    assertThat(run(config("timeZone", "+05:30"), "{}")).isEqualTo("2026-06-15T17:30:00+05:30");
    try (var h = harness(config("output", "epoch milliseconds"))) {
      h.send("{}");
      assertThat(h.next("out").payload().asLong()).isEqualTo(NOW.toEpochMilli());
    }
    try (var h = harness(config("output", "epoch seconds"))) {
      h.send("{}");
      assertThat(h.next("out").payload().asLong()).isEqualTo(NOW.getEpochSecond());
    }
  }

  @Test
  void theClockMovesOnWhenTheTestMovesIt() {
    try (var h = harness(config("timeZone", "UTC"))) {
      h.send("{}");
      assertThat(h.next("out").payload().asString()).isEqualTo("2026-06-15T12:00:00Z");
      h.advance(java.time.Duration.ofHours(36));
      h.send("{}");
      assertThat(h.next("out").payload().asString()).isEqualTo("2026-06-17T00:00:00Z");
    }
  }

  @Test
  void theResultGoesWhereResultAtSaysAndAnEmptyValueMeansNow() {
    try (var h = harness(config("operation", "format", "value", "", "format", "yyyy-MM-dd", "timeZone", "UTC", "resultAt", "payload.today"))) {
      h.send("{\"keep\": 1}");
      var p = h.next("out").payload();
      assertThat(p.get("today").asString()).isEqualTo("2026-06-15");
      assertThat(p.get("keep").asInt()).isEqualTo(1);
    }
  }

  // ------------------------------------------------------------- parse

  @Test
  void parseReadsIsoTextInEveryFormKeepingItsOwnOffsetWhenNoZoneIsNamed() throws Exception {
    Map<String, Object> parse = config("operation", "parse");
    assertThat(serverIn("UTC", () -> ofText(parse, "2026-06-15T14:30:00+02:00"))).isEqualTo("2026-06-15T14:30:00+02:00");
    assertThat(serverIn("UTC", () -> ofText(parse, "2026-06-15T14:30:00Z"))).isEqualTo("2026-06-15T14:30:00Z");
    assertThat(serverIn("UTC", () -> ofText(parse, "2026-06-15T14:30:00+01:00[Europe/London]"))).isEqualTo("2026-06-15T14:30:00+01:00");
    // no zone of its own: read in the server's
    assertThat(serverIn(LONDON, () -> ofText(parse, "2026-06-15T14:30:00"))).isEqualTo("2026-06-15T14:30:00+01:00");
    assertThat(serverIn(LONDON, () -> ofText(parse, "2026-06-15T14:30"))).isEqualTo("2026-06-15T14:30:00+01:00");
    assertThat(serverIn(LONDON, () -> ofText(parse, "2026-06-15 14:30:00"))).isEqualTo("2026-06-15T14:30:00+01:00");
    assertThat(serverIn(LONDON, () -> ofText(parse, "2026-01-15"))).isEqualTo("2026-01-15T00:00:00Z");
    assertThat(serverIn(LONDON, () -> ofText(parse, "2026-06-15T14:30:00.250"))).isEqualTo("2026-06-15T14:30:00.25+01:00");
  }

  @Test
  void aTimeZoneNamedInTheNodeReadsLocalTimesInItAndWritesOffsetValuesThere() throws Exception {
    Map<String, Object> ny = config("operation", "parse", "timeZone", NEW_YORK);
    assertThat(serverIn("UTC", () -> ofText(ny, "2026-06-15T14:30:00"))).isEqualTo("2026-06-15T14:30:00-04:00");
    assertThat(serverIn("UTC", () -> ofText(ny, "2026-06-15T14:30:00Z"))).isEqualTo("2026-06-15T10:30:00-04:00");
  }

  @Test
  void parseReadsEpochNumbersInTheUnitChosen() throws Exception {
    long ms = Instant.parse("2026-06-15T12:00:00.5Z").toEpochMilli();
    Map<String, Object> utc = config("operation", "parse", "timeZone", "UTC");
    assertThat(run(utc, String.valueOf(ms))).isEqualTo("2026-06-15T12:00:00.5Z");
    Map<String, Object> seconds = config("operation", "parse", "timeZone", "UTC", "epochUnit", "seconds");
    assertThat(run(seconds, String.valueOf(ms / 1000))).isEqualTo("2026-06-15T12:00:00Z");
    assertThat(run(seconds, NOW.getEpochSecond() + ".5")).isEqualTo("2026-06-15T12:00:00.5Z");
    // text that holds a number, when the Format says epoch
    Map<String, Object> text = config("operation", "parse", "timeZone", "UTC", "format", "epoch");
    assertThat(ofText(text, String.valueOf(ms))).isEqualTo("2026-06-15T12:00:00.5Z");
    assertThat(error(text, "\"soon\""))
        .isEqualTo("The value 'soon' is not a date and time in a number of epoch milliseconds.");
  }

  @Test
  void parseReadsAPatternWithItsLocale() {
    Map<String, Object> p = config("operation", "parse", "timeZone", LONDON, "format", "dd/MM/yyyy HH:mm");
    assertThat(ofText(p, "15/06/2026 14:30")).isEqualTo("2026-06-15T14:30:00+01:00");
    assertThat(ofText(p, "15/01/2026 14:30")).isEqualTo("2026-01-15T14:30:00Z");
    Map<String, Object> dateOnly = config("operation", "parse", "timeZone", LONDON, "format", "d/M/yyyy");
    assertThat(ofText(dateOnly, "5/6/2026")).isEqualTo("2026-06-05T00:00:00+01:00");
    Map<String, Object> french = config("operation", "parse", "timeZone", "UTC", "format", "d MMMM yyyy", "locale", "fr-FR");
    assertThat(ofText(french, "15 juin 2026")).isEqualTo("2026-06-15T00:00:00Z");
    Map<String, Object> english = config("operation", "parse", "timeZone", "UTC", "format", "EEE, d MMM yyyy HH:mm:ss Z");
    assertThat(ofText(english, "Mon, 15 Jun 2026 14:30:00 +0200")).isEqualTo("2026-06-15T12:30:00Z");
    Map<String, Object> iso = config("operation", "parse", "timeZone", "UTC", "format", "ISO_LOCAL_DATE");
    assertThat(ofText(iso, "2026-06-15")).isEqualTo("2026-06-15T00:00:00Z");
  }

  @Test
  void aDateThatDoesNotExistIsNotRoundedToOneThatDoes() {
    Map<String, Object> p = config("operation", "parse", "timeZone", "UTC", "format", "dd/MM/yyyy");
    assertThat(error(p, "\"31/02/2026\""))
        .isEqualTo(
            "The value '31/02/2026' is not a date and time in the format dd/MM/yyyy, such as"
                + " 15/06/2026.");
    assertThat(ofText(p, "29/02/2024")).isEqualTo("2024-02-29T00:00:00Z");
    assertThat(error(p, "\"29/02/2026\"")).contains("'29/02/2026' is not a date and time");
  }

  @Test
  void aValueThatCannotBeReadGoesToTheErrorOutputWithTheValueAndTheFormatExpected() {
    assertThat(error(config("operation", "parse"), "\"tomorrow\""))
        .isEqualTo(
            "The value 'tomorrow' is not a date and time in ISO-8601, such as"
                + " 2026-06-15T14:30:00+01:00, 2026-06-15T14:30:00 or 2026-06-15.");
    assertThat(error(config("operation", "parse", "format", "dd/MM/yyyy HH:mm"), "\"2026-06-15\""))
        .isEqualTo(
            "The value '2026-06-15' is not a date and time in the format dd/MM/yyyy HH:mm, such as"
                + " 15/06/2026 14:30.");
    assertThat(error(config("operation", "parse", "format", "HH:mm"), "\"14:30\""))
        .isEqualTo(
            "The value '14:30' is not a date and time in the format HH:mm, such as 14:30.");
    assertThat(error(config("operation", "parse"), "{}"))
        .isEqualTo("The value at payload is not text or a number (it is object).");
    assertThat(error(config("operation", "parse", "value", "payload.when"), "{}"))
        .isEqualTo("There is no value at payload.when in the message.");
    assertThat(error(config("operation", "parse", "value", "payload.when"), "{\"when\": null}"))
        .isEqualTo("There is no value at payload.when in the message.");
  }

  @Test
  void aLongOrOddValueIsCutAndEscapedInTheError() {
    String what = error(config("operation", "parse"), "\"" + "x".repeat(5000) + "\"");
    assertThat(what).startsWith("The value '" + "x".repeat(200) + "…' is not a date and time in").hasSizeLessThan(400);
    assertThat(error(config("operation", "parse"), "\"a\\nb\\u0001\"")).startsWith("The value 'a\\u000ab\\u0001' is not");
  }

  // ------------------------------------------------------------- format

  @Test
  void formatWritesAPatternInALocaleAndAZone() {
    Map<String, Object> p = config("operation", "format", "timeZone", LONDON, "format", "dd/MM/yyyy HH:mm");
    assertThat(ofText(p, "2026-06-15T12:00:00Z")).isEqualTo("15/06/2026 13:00");
    assertThat(ofText(config("operation", "format", "timeZone", NEW_YORK, "format", "EEEE d MMMM yyyy, HH:mm z"), "2026-06-15T12:00:00Z"))
        .isEqualTo("Monday 15 June 2026, 08:00 EDT");
    assertThat(ofText(config("operation", "format", "timeZone", "Europe/Berlin", "format", "EEEE, d. MMMM yyyy", "locale", "de-DE"), "2026-06-15T12:00:00Z"))
        .isEqualTo("Montag, 15. Juni 2026");
    assertThat(ofText(config("operation", "format", "timeZone", "UTC"), "2026-06-15T12:00:00Z"))
        .isEqualTo("2026-06-15T12:00:00Z");
  }

  @Test
  void formatWritesTheStylesInTheLocale() {
    String en = ofText(config("operation", "format", "timeZone", NEW_YORK, "format", "full"), "2026-06-15T12:00:00Z");
    assertThat(en).startsWith("Monday, June 15, 2026").contains("Eastern Daylight Time");
    String gb = ofText(config("operation", "format", "timeZone", LONDON, "format", "long", "locale", "en-GB"), "2026-06-15T12:00:00Z");
    assertThat(gb).startsWith("15 June 2026").contains("13:00:00").contains("BST");
    assertThat(ofText(config("operation", "format", "timeZone", "Europe/Paris", "format", "medium", "locale", "fr-FR"), "2026-06-15T12:00:00Z"))
        .startsWith("15 juin 2026");
    assertThat(ofText(config("operation", "format", "timeZone", "UTC", "format", "short", "locale", "de-DE"), "2026-06-15T12:00:00Z"))
        .startsWith("15.06.26");
  }

  @Test
  void formatWritesNumbersOfEpochToo() {
    assertThat(run(config("operation", "format", "timeZone", "UTC", "format", "yyyy-MM-dd HH:mm"), String.valueOf(NOW.toEpochMilli())))
        .isEqualTo("2026-06-15 12:00");
  }

  // ------------------------------------------------------------- add

  static String add(String zone, String from, long amount, String unit) {
    return ofText(config("operation", "add", "timeZone", zone, "amount", String.valueOf(amount), "unit", unit), from);
  }

  @Test
  void addEveryUnit() {
    String from = "2026-06-15T12:00:00Z";
    assertThat(add("UTC", from, 2, "years")).isEqualTo("2028-06-15T12:00:00Z");
    assertThat(add("UTC", from, 2, "months")).isEqualTo("2026-08-15T12:00:00Z");
    assertThat(add("UTC", from, 2, "weeks")).isEqualTo("2026-06-29T12:00:00Z");
    assertThat(add("UTC", from, 2, "days")).isEqualTo("2026-06-17T12:00:00Z");
    assertThat(add("UTC", from, 2, "hours")).isEqualTo("2026-06-15T14:00:00Z");
    assertThat(add("UTC", from, 2, "minutes")).isEqualTo("2026-06-15T12:02:00Z");
    assertThat(add("UTC", from, 2, "seconds")).isEqualTo("2026-06-15T12:00:02Z");
    // subtracting
    assertThat(add("UTC", from, -1, "years")).isEqualTo("2025-06-15T12:00:00Z");
    assertThat(add("UTC", from, -36, "hours")).isEqualTo("2026-06-14T00:00:00Z");
    assertThat(add("UTC", from, 0, "days")).isEqualTo(from);
  }

  @Test
  void addAtMonthEndsAndAcrossLeapYears() {
    assertThat(add("UTC", "2026-01-31T10:00:00Z", 1, "months")).isEqualTo("2026-02-28T10:00:00Z");
    assertThat(add("UTC", "2028-01-31T10:00:00Z", 1, "months")).isEqualTo("2028-02-29T10:00:00Z");
    assertThat(add("UTC", "2026-03-31T10:00:00Z", -1, "months")).isEqualTo("2026-02-28T10:00:00Z");
    assertThat(add("UTC", "2026-01-31T10:00:00Z", 13, "months")).isEqualTo("2027-02-28T10:00:00Z");
    assertThat(add("UTC", "2024-02-29T10:00:00Z", 1, "years")).isEqualTo("2025-02-28T10:00:00Z");
    assertThat(add("UTC", "2024-02-29T10:00:00Z", 4, "years")).isEqualTo("2028-02-29T10:00:00Z");
    assertThat(add("UTC", "2024-02-28T10:00:00Z", 1, "days")).isEqualTo("2024-02-29T10:00:00Z");
    assertThat(add("UTC", "2026-02-28T10:00:00Z", 1, "days")).isEqualTo("2026-03-01T10:00:00Z");
    assertThat(add("UTC", "2026-12-31T23:59:59Z", 1, "seconds")).isEqualTo("2027-01-01T00:00:00Z");
  }

  @Test
  void aCalendarDayAcrossAClockChangeIs23Or25HoursAndAnHourIsAnHour() {
    // London, spring forward on 29 March 2026 (01:00 UTC): the day is 23 hours long
    assertThat(add(LONDON, "2026-03-28T12:00:00Z", 1, "days")).isEqualTo("2026-03-29T12:00:00+01:00");
    assertThat(add(LONDON, "2026-03-28T12:00:00Z", 24, "hours")).isEqualTo("2026-03-29T13:00:00+01:00");
    // London, fall back on 25 October 2026 (01:00 UTC): the day is 25 hours long
    assertThat(add(LONDON, "2026-10-24T12:00:00+01:00", 1, "days")).isEqualTo("2026-10-25T12:00:00Z");
    assertThat(add(LONDON, "2026-10-24T12:00:00+01:00", 24, "hours")).isEqualTo("2026-10-25T11:00:00Z");
    assertThat(add(LONDON, "2026-10-24T12:00:00+01:00", 1, "weeks")).isEqualTo("2026-10-31T12:00:00Z");
    // New York: 8 March 2026 (07:00 UTC) and 1 November 2026 (06:00 UTC)
    assertThat(add(NEW_YORK, "2026-03-07T12:00:00-05:00", 1, "days")).isEqualTo("2026-03-08T12:00:00-04:00");
    assertThat(add(NEW_YORK, "2026-03-07T12:00:00-05:00", 24, "hours")).isEqualTo("2026-03-08T13:00:00-04:00");
    assertThat(add(NEW_YORK, "2026-10-31T12:00:00-04:00", 1, "days")).isEqualTo("2026-11-01T12:00:00-05:00");
    assertThat(add(NEW_YORK, "2026-10-31T12:00:00-04:00", 24, "hours")).isEqualTo("2026-11-01T11:00:00-05:00");
    assertThat(add(NEW_YORK, "2026-01-08T12:00:00-05:00", 2, "months")).isEqualTo("2026-03-08T12:00:00-04:00");
    // hours are exact across the change itself
    assertThat(add(LONDON, "2026-03-29T00:30:00Z", 1, "hours")).isEqualTo("2026-03-29T02:30:00+01:00");
    assertThat(add(NEW_YORK, "2026-11-01T00:30:00-04:00", 2, "hours")).isEqualTo("2026-11-01T01:30:00-05:00");
  }

  @Test
  void aDayAddedIntoTheHourThatDoesNotExistMovesToTheLaterValidTime() {
    assertThat(add(LONDON, "2026-03-28T01:30:00Z", 1, "days")).isEqualTo("2026-03-29T02:30:00+01:00");
    assertThat(add(NEW_YORK, "2026-03-07T02:30:00-05:00", 1, "days")).isEqualTo("2026-03-08T03:30:00-04:00");
  }

  @Test
  void aDayAddedIntoTheHourThatHappensTwiceTakesTheEarlierOffsetOrTheLaterBySetting() {
    Map<String, Object> earlier = config("operation", "add", "timeZone", LONDON, "amount", "1", "unit", "days");
    Map<String, Object> later = config("operation", "add", "timeZone", LONDON, "amount", "1", "unit", "days", "ambiguous", "later");
    assertThat(ofText(earlier, "2026-10-24T01:30:00+01:00")).isEqualTo("2026-10-25T01:30:00+01:00");
    assertThat(ofText(later, "2026-10-24T01:30:00+01:00")).isEqualTo("2026-10-25T01:30:00Z");
  }

  @Test
  void theAmountMayComeFromTheMessageAndAnOddOneIsRefusedInWords() {
    Map<String, Object> c = config("operation", "add", "timeZone", "UTC", "amount", "{{payload.days}}", "unit", "days", "value", "payload.date", "resultAt", "payload.next");
    try (var h = harness(c)) {
      h.send("{\"date\": \"2026-06-15T12:00:00Z\", \"days\": 3}");
      assertThat(h.next("out").payload().get("next").asString()).isEqualTo("2026-06-18T12:00:00Z");
      h.send("{\"date\": \"2026-06-15T12:00:00Z\", \"days\": \"-1\"}");
      assertThat(h.next("out").payload().get("next").asString()).isEqualTo("2026-06-14T12:00:00Z");
      h.send("{\"date\": \"2026-06-15T12:00:00Z\", \"days\": \"two\"}");
      assertThat(h.nextError().error().what())
          .isEqualTo("Amount 'two' is not a whole number (a negative number subtracts).");
      h.send("{\"date\": \"2026-06-15T12:00:00Z\", \"days\": 1.5}");
      assertThat(h.nextError().error().what())
          .isEqualTo("Amount '1.5' is not a whole number (a negative number subtracts).");
    }
  }

  @Test
  void aTimeThatDoesNotExistIsMovedWhenParsedAndAnOverlapTakesTheChosenOffset() {
    // London: 01:30 on 29 March 2026 does not exist; 01:30 on 25 October 2026 happens twice
    Map<String, Object> l = config("operation", "parse", "timeZone", LONDON);
    assertThat(ofText(l, "2026-03-29T01:30:00")).isEqualTo("2026-03-29T02:30:00+01:00");
    assertThat(ofText(l, "2026-03-29T00:59:59")).isEqualTo("2026-03-29T00:59:59Z");
    assertThat(ofText(l, "2026-03-29T02:00:00")).isEqualTo("2026-03-29T02:00:00+01:00");
    assertThat(ofText(l, "2026-10-25T01:30:00")).isEqualTo("2026-10-25T01:30:00+01:00");
    Map<String, Object> lLater = config("operation", "parse", "timeZone", LONDON, "ambiguous", "later");
    assertThat(ofText(lLater, "2026-10-25T01:30:00")).isEqualTo("2026-10-25T01:30:00Z");
    assertThat(ofText(lLater, "2026-03-29T01:30:00")).isEqualTo("2026-03-29T02:30:00+01:00");
    // New York: 02:30 on 8 March 2026 does not exist; 01:30 on 1 November 2026 happens twice
    Map<String, Object> n = config("operation", "parse", "timeZone", NEW_YORK);
    assertThat(ofText(n, "2026-03-08T02:30:00")).isEqualTo("2026-03-08T03:30:00-04:00");
    assertThat(ofText(n, "2026-11-01T01:30:00")).isEqualTo("2026-11-01T01:30:00-04:00");
    Map<String, Object> nLater = config("operation", "parse", "timeZone", NEW_YORK, "ambiguous", "later");
    assertThat(ofText(nLater, "2026-11-01T01:30:00")).isEqualTo("2026-11-01T01:30:00-05:00");
    // a pattern reads local times the same way
    Map<String, Object> pat = config("operation", "parse", "timeZone", LONDON, "format", "dd/MM/yyyy HH:mm");
    assertThat(ofText(pat, "29/03/2026 01:30")).isEqualTo("2026-03-29T02:30:00+01:00");
  }

  // ------------------------------------------------------------- difference

  static String difference(String zone, String from, String to, String unit) {
    Map<String, Object> c =
        config("operation", "difference", "timeZone", zone, "value", "payload.a", "other", "payload.b", "differenceIn", unit);
    try (var h = harness(c)) {
      h.send("{\"a\": \"" + from + "\", \"b\": \"" + to + "\"}");
      return h.next("out").payload().asString();
    }
  }

  @Test
  void differenceInEveryUnitAsWholeUnitsCutTowardsZero() {
    String a = "2026-01-31T10:00:00Z";
    String b = "2028-04-02T11:30:15.250Z";
    assertThat(difference("UTC", a, b, "years")).isEqualTo("2");
    assertThat(difference("UTC", a, b, "months")).isEqualTo("26");
    assertThat(difference("UTC", a, b, "weeks")).isEqualTo("113");
    assertThat(difference("UTC", a, b, "days")).isEqualTo("792");
    assertThat(difference("UTC", a, b, "hours")).isEqualTo("19009");
    assertThat(difference("UTC", a, b, "minutes")).isEqualTo("1140570");
    assertThat(difference("UTC", a, b, "seconds")).isEqualTo("68434215");
    assertThat(difference("UTC", a, b, "milliseconds")).isEqualTo("68434215250");
    assertThat(difference("UTC", a, b, "ISO duration")).isEqualTo("PT19009H30M15.25S");
    // earlier than the value: negative
    assertThat(difference("UTC", b, a, "days")).isEqualTo("-792");
    assertThat(difference("UTC", b, a, "ISO duration")).isEqualTo("PT-19009H-30M-15.25S");
    // 31 January to 28 February is not yet a month
    assertThat(difference("UTC", "2026-01-31T10:00:00Z", "2026-02-28T10:00:00Z", "months")).isEqualTo("0");
    assertThat(difference("UTC", "2026-01-31T10:00:00Z", "2026-03-01T10:00:00Z", "months")).isEqualTo("1");
  }

  @Test
  void differenceFollowsTheCalendarOfTheZoneForDaysAndTheClockForHours() {
    String a = "2026-03-28T12:00:00Z";
    String b = "2026-03-29T11:00:00Z"; // noon to noon in London across the spring change: 23 hours
    assertThat(difference(LONDON, a, b, "days")).isEqualTo("1");
    assertThat(difference(LONDON, a, b, "hours")).isEqualTo("23");
    assertThat(difference(LONDON, a, b, "ISO duration")).isEqualTo("PT23H");
    String c = "2026-10-24T11:00:00Z";
    String d = "2026-10-25T12:00:00Z"; // noon to noon in London across the fall change: 25 hours
    assertThat(difference(LONDON, c, d, "days")).isEqualTo("1");
    assertThat(difference(LONDON, c, d, "hours")).isEqualTo("25");
    assertThat(difference(NEW_YORK, "2026-11-01T04:00:00Z", "2026-11-02T05:00:00Z", "days")).isEqualTo("1");
    assertThat(difference("UTC", "2026-03-28T12:00:00Z", "2026-03-29T11:00:00Z", "days")).isEqualTo("0");
  }

  @Test
  void differenceReadsEpochNumbersAndNeedsBothValues() {
    Map<String, Object> c = config("operation", "difference", "timeZone", "UTC", "value", "payload.a", "other", "payload.b", "differenceIn", "minutes");
    try (var h = harness(c)) {
      h.send("{\"a\": 0, \"b\": 90000}");
      assertThat(h.next("out").payload().asLong()).isEqualTo(1);
      h.send("{\"a\": 0}");
      assertThat(h.nextError().error().what()).isEqualTo("There is no value at payload.b in the message.");
      h.send("{\"b\": 0}");
      assertThat(h.nextError().error().what()).isEqualTo("There is no value at payload.a in the message.");
      h.send("{\"a\": 0, \"b\": \"later\"}");
      assertThat(h.nextError().error().what())
          .startsWith("The value 'later' is not a date and time in ISO-8601");
    }
  }

  // ------------------------------------------------------------- convert zone

  @Test
  void convertZoneGivesTheSameMomentInTheZone() throws Exception {
    Map<String, Object> kolkata = config("operation", "convert zone", "timeZone", "Asia/Kolkata");
    assertThat(ofText(kolkata, "2026-06-15T12:00:00Z")).isEqualTo("2026-06-15T17:30:00+05:30");
    assertThat(ofText(kolkata, "2026-06-15T12:00:00+02:00")).isEqualTo("2026-06-15T15:30:00+05:30");
    assertThat(ofText(config("operation", "convert zone", "timeZone", NEW_YORK), "2026-11-01T05:30:00Z")).isEqualTo("2026-11-01T01:30:00-04:00");
    assertThat(ofText(config("operation", "convert zone", "timeZone", NEW_YORK), "2026-11-01T06:30:00Z")).isEqualTo("2026-11-01T01:30:00-05:00");
    // with no zone named, the server's
    assertThat(serverIn(LONDON, () -> ofText(config("operation", "convert zone"), "2026-06-15T12:00:00Z"))).isEqualTo("2026-06-15T13:00:00+01:00");
    try (var h = harness(config("operation", "convert zone", "timeZone", "UTC", "output", "epoch milliseconds"))) {
      h.send("\"2026-06-15T12:00:00+02:00\"");
      assertThat(h.next("out").payload().asLong()).isEqualTo(Instant.parse("2026-06-15T10:00:00Z").toEpochMilli());
    }
  }

  // ------------------------------------------------------------- start of

  static String startOf(Map<String, Object> more, String what, String from) {
    Map<String, Object> c = config("operation", "start of", "startOf", what);
    c.putAll(more);
    return ofText(c, from);
  }

  @Test
  void startOfTheDayMonthAndYearInTheZone() {
    Map<String, Object> london = config("timeZone", LONDON);
    assertThat(startOf(london, "day", "2026-06-15T23:30:00Z")).isEqualTo("2026-06-16T00:00:00+01:00");
    assertThat(startOf(london, "day", "2026-03-29T12:00:00+01:00")).isEqualTo("2026-03-29T00:00:00Z");
    assertThat(startOf(london, "month", "2026-06-15T12:00:00Z")).isEqualTo("2026-06-01T00:00:00+01:00");
    assertThat(startOf(london, "month", "2026-03-31T23:30:00Z")).isEqualTo("2026-04-01T00:00:00+01:00");
    assertThat(startOf(london, "year", "2026-06-15T12:00:00Z")).isEqualTo("2026-01-01T00:00:00Z");
    assertThat(startOf(config("timeZone", NEW_YORK), "day", "2026-11-01T12:00:00Z")).isEqualTo("2026-11-01T00:00:00-04:00");
    assertThat(startOf(config("timeZone", NEW_YORK), "year", "2026-11-01T12:00:00Z")).isEqualTo("2026-01-01T00:00:00-05:00");
  }

  @Test
  void startOfTheWeekFollowsTheLocaleOrMondayBySetting() {
    // 2026-06-17 is a Wednesday
    String wed = "2026-06-17T15:00:00Z";
    assertThat(startOf(config("timeZone", "UTC", "locale", "en-US"), "week", wed)).isEqualTo("2026-06-14T00:00:00Z");
    assertThat(startOf(config("timeZone", "UTC", "locale", "en-GB"), "week", wed)).isEqualTo("2026-06-15T00:00:00Z");
    assertThat(startOf(config("timeZone", "UTC", "locale", "de-DE"), "week", wed)).isEqualTo("2026-06-15T00:00:00Z");
    assertThat(startOf(config("timeZone", "UTC", "locale", "ar-EG"), "week", wed)).isEqualTo("2026-06-13T00:00:00Z");
    assertThat(startOf(config("timeZone", "UTC", "locale", "en-US", "weekStartsOnMonday", true), "week", wed)).isEqualTo("2026-06-15T00:00:00Z");
    // the first day itself, and the last of the week before
    assertThat(startOf(config("timeZone", "UTC", "locale", "en-GB"), "week", "2026-06-15T00:00:00Z")).isEqualTo("2026-06-15T00:00:00Z");
    assertThat(startOf(config("timeZone", "UTC", "locale", "en-GB"), "week", "2026-06-14T23:59:59Z")).isEqualTo("2026-06-08T00:00:00Z");
    // a week that holds the clock change starts at its own offset
    assertThat(startOf(config("timeZone", LONDON, "locale", "en-GB"), "week", "2026-03-30T12:00:00+01:00")).isEqualTo("2026-03-30T00:00:00+01:00");
    assertThat(startOf(config("timeZone", LONDON, "locale", "en-GB"), "week", "2026-03-29T12:00:00+01:00")).isEqualTo("2026-03-23T00:00:00Z");
  }

  // ------------------------------------------------------------- the zone in the result and the test run

  @Test
  void theResultSaysWhichZoneWasUsedByDefault() throws Exception {
    try (var h = NodeHarness.of(DateTime.class).config(Map.of("operation", "parse", "value", "payload.when")).startingAt(NOW).timeZone("Asia/Tokyo").start()) {
      h.send("{\"when\": \"2026-06-15T14:30:00\"}");
      var p = h.next("out").payload();
      // the defaults: the result at payload.date, the zone beside it at payload.dateZone
      assertThat(p.get("date").asString()).isEqualTo("2026-06-15T14:30:00+09:00");
      assertThat(p.get("dateZone").get("name").asString()).isEqualTo("Asia/Tokyo");
      assertThat(p.get("dateZone").get("source").asString()).isEqualTo("the server's time zone");
      assertThat(p.has("zone")).as("a field of the message called zone is never written").isFalse();
    }
  }

  @Test
  void aTestRunShowsTheServersZoneForAnUnzonedValueAndTheNodesOwnWhenSet() throws Exception {
    var plain =
        testRun("Asia/Tokyo", "{\"operation\":\"parse\",\"value\":\"payload.when\"}", "{\"when\":\"2026-06-15T14:30:00\"}");
    assertThat(plain.error()).isNull();
    assertThat(plain.toString())
        .contains("2026-06-15T14:30:00+09:00")
        .contains("Asia/Tokyo")
        .contains("the server's time zone");
    assertThat(plain.logLines()).as("no line per message").isEmpty();

    var named =
        testRun(
            "Asia/Tokyo",
            "{\"operation\":\"parse\",\"value\":\"payload.when\",\"timeZone\":\"America/New_York\"}",
            "{\"when\":\"2026-06-15T14:30:00\"}");
    assertThat(named.toString())
        .contains("2026-06-15T14:30:00-04:00")
        .contains("America/New_York")
        .contains("the time zone set in Time zone");
  }

  @Test
  void theZoneIsWrittenAsNameAndSourceAtZoneAt() throws Exception {
    Map<String, Object> c = config("operation", "parse", "value", "payload.when", "resultAt", "payload.at", "writeZone", true, "zoneAt", "payload.zone");
    try (var h = harness(c)) {
      h.send("{\"when\": \"2026-06-15T14:30:00\"}");
      var p = h.next("out").payload();
      assertThat(p.get("at").asString()).isEqualTo("2026-06-15T14:30:00Z");
      assertThat(p.get("zone").get("name").asString()).isEqualTo("UTC");
      assertThat(p.get("zone").get("source").asString()).isEqualTo("the server's time zone");
      assertThat(p.get("when").asString()).as("the rest stays").isEqualTo("2026-06-15T14:30:00");
    }
    c.put("timeZone", "Europe/London");
    try (var h = harness(c)) {
      h.send("{\"when\": \"2026-06-15T14:30:00\"}");
      var z = h.next("out").payload().get("zone");
      assertThat(z.get("name").asString()).isEqualTo("Europe/London");
      assertThat(z.get("source").asString()).isEqualTo("the time zone set in Time zone");
    }
    // an offset given as the zone is named as the offset
    c.put("timeZone", "+02:00");
    try (var h = harness(c)) {
      h.send("{\"when\": \"2026-06-15T14:30:00\"}");
      assertThat(h.next("out").payload().get("zone").get("name").asString()).isEqualTo("+02:00");
    }
  }

  @Test
  void theZoneIsNotWrittenWhenSwitchedOffOrWhenTheResultIsTheWholePayload() {
    try (var h = harness(config("operation", "now", "timeZone", "UTC", "resultAt", "payload.now"))) {
      h.send("{}");
      assertThat(h.next("out").payload().propertyNames()).containsExactly("now");
    }
    try (var h = harness(config("operation", "now", "timeZone", "UTC", "resultAt", "payload", "writeZone", true))) {
      h.send("{}");
      assertThat(h.next("out").payload().asString()).isEqualTo("2026-06-15T12:00:00Z");
    }
  }

  @Test
  void aFieldCalledZoneInTheMessageIsLeftAlone() {
    try (var h = harness(config("operation", "now", "timeZone", "UTC", "resultAt", "payload.now", "writeZone", true))) {
      h.send("{\"zone\": \"mine\"}");
      var p = h.next("out").payload();
      assertThat(p.get("zone").asString()).isEqualTo("mine");
      assertThat(p.get("nowZone").get("name").asString()).isEqualTo("UTC");
    }
  }

  // ------------------------------------------------------------- settings

  static List<Problem> problems(Map<String, Object> values) {
    return new DateTime().validate(Configs.build(DateTime.Config.class, values), null);
  }

  @Test
  void theSettingsAreCheckedBeforeDeploy() {
    record Case(Map<String, Object> config, String field, String message) {}
    List<Case> cases =
        List.of(
            new Case(config("operation", "shift"), "operation", "Choose now, parse, format, add, difference, convert zone, start of."),
            new Case(config("timeZone", "Mars/Olympus"), "timeZone", "'Mars/Olympus' is not a time zone: write a name such as Europe/London or an offset such as +02:00."),
            new Case(config("locale", "not a locale!"), "locale", "'not a locale!' is not a locale: write a language tag such as en, en-GB or de-DE."),
            new Case(config("operation", "difference"), "other", "Other value is required: the path of the second value."),
            new Case(config("operation", "add", "amount", "lots"), "amount", "Amount is a whole number, or a {{path}} that holds one."),
            new Case(config("operation", "add", "unit", "fortnights"), "unit", "Choose years, months, weeks, days, hours, minutes, seconds."),
            new Case(config("operation", "difference", "other", "payload.b", "differenceIn", "eons"), "differenceIn", null),
            new Case(config("operation", "start of", "startOf", "decade"), "startOf", "Choose day, week, month or year."),
            new Case(config("resultAt", "tags"), "resultAt", "Result at is a path under payload, such as payload.date."),
            new Case(config("zoneAt", "tags"), "zoneAt", "Zone at is a path under payload, such as payload.zone."),
            new Case(config("resultAt", "payload.x", "zoneAt", "payload.x"), "zoneAt", "Zone at and Result at are the same place."),
            new Case(config("operation", "parse", "format", "yyyy-MM-dd'T"), "format", null),
            new Case(config("epochUnit", "days"), "epochUnit", "Choose milliseconds or seconds."),
            new Case(config("ambiguous", "never"), "ambiguous", "Choose earlier or later."),
            new Case(config("output", "words"), "output", "Choose ISO text, epoch milliseconds or epoch seconds."),
            new Case(config("value", "payload["), "value", null));
    for (Case c : cases)
      assertThat(problems(c.config()))
          .as(c.config().toString())
          .anySatisfy(
              p -> {
                assertThat(p.field()).isEqualTo(c.field());
                if (c.message() != null) assertThat(p.message()).isEqualTo(c.message());
              });
  }

  @Test
  void goodSettingsPass() {
    for (Map<String, Object> ok :
        List.of(
            config(),
            config("operation", "parse", "format", "dd/MM/yyyy HH:mm", "timeZone", "Europe/London", "locale", "en-GB"),
            config("operation", "parse", "format", "epoch"),
            config("operation", "parse", "format", "ISO_LOCAL_DATE_TIME"),
            config("operation", "format", "format", "full"),
            config("operation", "add", "amount", "{{payload.n}}", "unit", "months"),
            config("operation", "add", "amount", "-3"),
            config("operation", "difference", "other", "payload.b", "differenceIn", "ISO duration"),
            config("operation", "start of", "startOf", "week", "weekStartsOnMonday", true),
            config("operation", "convert zone", "timeZone", "+02:00"),
            config("resultAt", "payload.when")))
      assertThat(problems(ok)).as(ok.toString()).isEmpty();
  }

  @Test
  void theNodeTypeIsDescribed() {
    var t = DateTime.class.getAnnotation(com.modcron.node.NodeType.class);
    assertThat(t.id()).isEqualTo("date-time");
    assertThat(t.name()).isEqualTo("Date/Time");
    assertThat(t.simulateSafe()).isTrue();
    assertThat(t.description()).contains("the server's time zone").contains("the later valid time");
  }
}
