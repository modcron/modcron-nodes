// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The sun times against NOAA's own: its published tables for 2027 (sunrise, sunset and solar noon)
 * and its calculator code with the twilight and golden-hour heights, for London, New York, Sydney,
 * Tromsø (polar day and night) and Quito (the equator). See the header of {@code noaa-2027.csv}.
 * Within one minute everywhere; a day NOAA has no sunrise or sunset for has none here.
 */
class SunTimesKnownAnswerTest {
  static final Map<String, double[]> PLACES =
      Map.of(
          "London", new double[] {51.5074, -0.1278},
          "NewYork", new double[] {40.7128, -74.0060},
          "Sydney", new double[] {-33.8688, 151.2093},
          "Tromso", new double[] {69.6492, 18.9553},
          "Quito", new double[] {-0.1807, -78.4678});
  static final Map<String, ZoneId> ZONES =
      Map.of(
          "London", ZoneId.of("Europe/London"),
          "NewYork", ZoneId.of("America/New_York"),
          "Sydney", ZoneId.of("Australia/Sydney"),
          "Tromso", ZoneId.of("Europe/Oslo"),
          "Quito", ZoneId.of("America/Guayaquil"));

  record Row(String place, LocalDate day, SunEvent event, Integer seconds) {}

  static List<Row> rows() throws Exception {
    List<Row> rows = new ArrayList<>();
    try (var in =
        new BufferedReader(
            new InputStreamReader(
                SunTimesKnownAnswerTest.class.getResourceAsStream("noaa-2027.csv"),
                StandardCharsets.UTF_8))) {
      for (String line = in.readLine(); line != null; line = in.readLine()) {
        if (line.startsWith("#") || line.isBlank()) {
          continue;
        }
        String[] f = line.split(",", 5);
        String id = f[2].replaceAll("([A-Z])", "-$1").toLowerCase(java.util.Locale.ROOT);
        id = id.replace("golden-hour-start", "evening-golden-hour-start").replace("golden-hour-end", "morning-golden-hour-end");
        SunEvent event = SunEvent.byId(id).orElseThrow();
        rows.add(new Row(f[0], LocalDate.parse(f[1]), event, f[3].isEmpty() ? null : Integer.valueOf(f[3])));
      }
    }
    return rows;
  }

  @Test
  void everyEventIsWithinAMinuteOfNoaa() throws Exception {
    List<Row> rows = rows();
    assertThat(rows).hasSizeGreaterThan(350);
    int found = 0;
    int none = 0;
    int wrapped = 0;
    for (Row r : rows) {
      double[] where = PLACES.get(r.place());
      SunTimes.Outcome got = SunTimes.of(r.day(), where[0], where[1], r.event());
      String what = r.place() + " " + r.day() + " " + r.event().id();
      if (r.seconds() == null) {
        assertThat(got.happens()).as(what + ": NOAA has none").isFalse();
        none++;
      } else {
        Instant expected = r.day().atStartOfDay(ZONES.get(r.place())).toInstant().plusSeconds(r.seconds());
        assertThat(got.happens()).as(what + ": NOAA has " + expected).isTrue();
        // NOAA writes a time that falls after local midnight (a white night's astronomical dusk)
        // as the same clock time on the day itself: the same time of day, a day apart at most.
        long apart = Duration.between(expected, got.at()).getSeconds();
        long ofADay = Math.floorMod(apart + 43_200, 86_400) - 43_200;
        assertThat(Math.abs(apart))
            .as(what + ": expected " + expected + ", got " + got.at())
            .isLessThanOrEqualTo(86_400 + 60);
        if (Math.abs(apart) > 60) {
          assertThat(r.event().kind()).as(what + ": only an evening event passes midnight").isEqualTo(SunEvent.Kind.SET);
          wrapped++;
        }
        assertThat(Math.abs(ofADay))
            .as(what + ": expected " + expected + ", got " + got.at())
            .isLessThanOrEqualTo(60);
        found++;
      }
    }
    assertThat(wrapped).as("times NOAA wrote into the day before midnight").isLessThan(15);
    assertThat(found).isGreaterThan(250);
    assertThat(none).isGreaterThan(20); // Tromsø's polar day and night, London's white nights
  }

  @Test
  void tromsoHasNoSunriseOrSunsetInPolarDayAndPolarNight() {
    double[] t = PLACES.get("Tromso");
    for (SunEvent e : List.of(SunEvent.SUNRISE, SunEvent.SUNSET)) {
      var day = SunTimes.of(LocalDate.parse("2027-06-21"), t[0], t[1], e);
      assertThat(day.happens()).isFalse();
      assertThat(day.stays()).as("polar day: the sun stays up").isTrue();
      var night = SunTimes.of(LocalDate.parse("2027-12-21"), t[0], t[1], e);
      assertThat(night.happens()).isFalse();
      assertThat(night.stays()).as("polar night: the sun stays down").isFalse();
    }
    // The sun is at its highest all the same.
    assertThat(SunTimes.of(LocalDate.parse("2027-06-21"), t[0], t[1], SunEvent.SOLAR_NOON).happens())
        .isTrue();
  }

  @Test
  void quitoHasTwelveHoursOfDayAllYear() {
    double[] q = PLACES.get("Quito");
    for (String day : List.of("2027-03-20", "2027-06-21", "2027-12-21")) {
      var rise = SunTimes.of(LocalDate.parse(day), q[0], q[1], SunEvent.SUNRISE).at();
      var set = SunTimes.of(LocalDate.parse(day), q[0], q[1], SunEvent.SUNSET).at();
      assertThat(Duration.between(rise, set).toMinutes()).isBetween(12 * 60L, 12 * 60L + 12);
    }
  }
}
