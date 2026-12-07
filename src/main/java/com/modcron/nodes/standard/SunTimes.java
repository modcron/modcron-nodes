// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;

/**
 * Where the sun is, from NOAA's solar position formulas, in {@code java.time} and plain maths.
 *
 * <p>Source: NOAA Global Monitoring Laboratory, Solar Calculator and "Solar Calculation Details"
 * (https://gml.noaa.gov/grad/solcalc/ and https://gml.noaa.gov/grad/solcalc/calcdetails.html),
 * after Jean Meeus, "Astronomical Algorithms". NOAA's work is in the public domain. The
 * formulas, the order of the steps (one estimate at the start of the UTC day, one at the estimated
 * time) and the constants are NOAA's own, so the answers agree with NOAA's tables; only the
 * longitude is east-positive here, as everywhere in Modcron. Accurate to about a minute (at worst
 * about two) between
 * 72° north and 72° south; beyond that the refraction near the horizon is less certain.
 *
 * <p>Days are solar days: the day of an event is the one whose solar noon at that longitude falls
 * on the UTC date given, so day D has one sunrise and one sunset for the place, whatever the
 * zone shown.
 */
final class SunTimes {
  private SunTimes() {}

  /**
   * What the sun does at a place on a day, for one event.
   *
   * @param at the instant, to the second; null if the sun never gets to that height that day
   * @param stays when {@code at} is null: true if the sun stays above the event's height all day
   *     (polar day, for sunrise and sunset), false if it stays below (polar night)
   */
  record Outcome(Instant at, boolean stays) {
    static Outcome of(Instant at) {
      return new Outcome(at, false);
    }

    boolean happens() {
      return at != null;
    }
  }

  /**
   * The event on a solar day at a place.
   *
   * @param latitude degrees, north positive
   * @param longitude degrees, east positive
   */
  static Outcome of(LocalDate day, double latitude, double longitude, SunEvent event) {
    double jd = day.toEpochDay() + 2440587.5; // Julian day at 00:00 UTC
    if (event.kind() == SunEvent.Kind.NOON) {
      double first = 720 - 4 * longitude - equationOfTime(century(jd + (720 - 4 * longitude) / 1440));
      double minutes = 720 - 4 * longitude - equationOfTime(century(jd + first / 1440));
      return Outcome.of(day.atStartOfDay(ZoneOffset.UTC).toInstant().plusSeconds(Math.round(minutes * 60)));
    }
    boolean rise = event.kind() == SunEvent.Kind.RISE;
    double first = minutesUtc(rise, jd, latitude, longitude, event.zenith());
    double minutes =
        Double.isNaN(first) ? Double.NaN : minutesUtc(rise, jd + first / 1440, latitude, longitude, event.zenith());
    if (Double.isNaN(minutes)) {
      double arg = Double.isNaN(first) ? argument(jd, latitude, event.zenith()) : argument(jd + first / 1440, latitude, event.zenith());
      return new Outcome(null, arg < 0); // below -1: always above the height
    }
    return Outcome.of(day.atStartOfDay(ZoneOffset.UTC).toInstant().plusSeconds(Math.round(minutes * 60)));
  }

  /** NOAA's calcSunriseSetUTC: minutes after 00:00 UTC of the day of {@code jd}, NaN for none. */
  private static double minutesUtc(boolean rise, double jd, double lat, double lon, double zenith) {
    double t = century(jd);
    double eqTime = equationOfTime(t);
    double declination = declination(t);
    double hourAngle = Math.acos(argumentOf(lat, declination, zenith));
    if (!rise) {
      hourAngle = -hourAngle;
    }
    return 720 - 4 * (lon + Math.toDegrees(hourAngle)) - eqTime;
  }

  /** The value whose arc cosine is the hour angle: below -1 the sun stays up, above 1 it stays down. */
  private static double argument(double jd, double lat, double zenith) {
    return argumentOf(lat, declination(century(jd)), zenith);
  }

  private static double argumentOf(double lat, double declinationDegrees, double zenith) {
    double l = Math.toRadians(lat);
    double d = Math.toRadians(declinationDegrees);
    return Math.cos(Math.toRadians(zenith)) / (Math.cos(l) * Math.cos(d)) - Math.tan(l) * Math.tan(d);
  }

  private static double century(double jd) {
    return (jd - 2451545.0) / 36525.0;
  }

  private static double meanLongitude(double t) {
    double l0 = 280.46646 + t * (36000.76983 + t * 0.0003032);
    return ((l0 % 360) + 360) % 360;
  }

  private static double meanAnomaly(double t) {
    return 357.52911 + t * (35999.05029 - 0.0001537 * t);
  }

  private static double eccentricity(double t) {
    return 0.016708634 - t * (0.000042037 + 0.0000001267 * t);
  }

  private static double equationOfCentre(double t) {
    double m = Math.toRadians(meanAnomaly(t));
    return Math.sin(m) * (1.914602 - t * (0.004817 + 0.000014 * t))
        + Math.sin(2 * m) * (0.019993 - 0.000101 * t)
        + Math.sin(3 * m) * 0.000289;
  }

  private static double apparentLongitude(double t) {
    double trueLongitude = meanLongitude(t) + equationOfCentre(t);
    double omega = 125.04 - 1934.136 * t;
    return trueLongitude - 0.00569 - 0.00478 * Math.sin(Math.toRadians(omega));
  }

  private static double obliquity(double t) {
    double seconds = 21.448 - t * (46.8150 + t * (0.00059 - t * 0.001813));
    double mean = 23.0 + (26.0 + seconds / 60.0) / 60.0;
    double omega = 125.04 - 1934.136 * t;
    return mean + 0.00256 * Math.cos(Math.toRadians(omega));
  }

  private static double declination(double t) {
    double sint = Math.sin(Math.toRadians(obliquity(t))) * Math.sin(Math.toRadians(apparentLongitude(t)));
    return Math.toDegrees(Math.asin(sint));
  }

  /** The equation of time, in minutes. */
  private static double equationOfTime(double t) {
    double epsilon = Math.toRadians(obliquity(t));
    double l0 = Math.toRadians(meanLongitude(t));
    double e = eccentricity(t);
    double m = Math.toRadians(meanAnomaly(t));
    double y = Math.tan(epsilon / 2);
    y *= y;
    double eq =
        y * Math.sin(2 * l0)
            - 2 * e * Math.sin(m)
            + 4 * e * y * Math.sin(m) * Math.cos(2 * l0)
            - 0.5 * y * y * Math.sin(4 * l0)
            - 1.25 * e * e * Math.sin(2 * m);
    return Math.toDegrees(eq) * 4;
  }
}
