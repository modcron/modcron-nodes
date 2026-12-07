// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * The runs of a Schedule in mode sun: which events, from where, shifted by how many minutes. Pure
 * (no clock, no host): what falls when, and in words what does not.
 */
final class SunSchedule {
  /** One run: the sun event, and the instant it runs (the event plus the offset), to the second. */
  record Occurrence(SunEvent event, Instant scheduledFor, Instant at) {}

  /** How far ahead {@link #next} looks for an event, in days. */
  static final int LOOK_AHEAD_DAYS = 400;

  private final double latitude;
  private final double longitude;
  private final List<SunEvent> events;
  private final long offsetSeconds;

  SunSchedule(double latitude, double longitude, List<SunEvent> events, int offsetMinutes) {
    this.latitude = latitude;
    this.longitude = longitude;
    this.events = List.copyOf(events);
    this.offsetSeconds = offsetMinutes * 60L;
  }

  /**
   * The next runs after an instant: those of the earliest second that comes after it (several
   * events can fall in the same second; each is its own run). Empty if there is none within
   * {@link #LOOK_AHEAD_DAYS}.
   */
  List<Occurrence> next(Instant after) {
    LocalDate day = after.minusSeconds(offsetSeconds).atZone(ZoneOffset.UTC).toLocalDate().minusDays(2);
    List<Occurrence> best = new ArrayList<>();
    int extraDays = -1; // counts the days scanned after the first day that had one
    for (int i = 0; i < LOOK_AHEAD_DAYS && extraDays < 2; i++, day = day.plusDays(1)) {
      if (extraDays >= 0) {
        extraDays++;
      }
      for (SunEvent event : events) {
        SunTimes.Outcome outcome = SunTimes.of(day, latitude, longitude, event);
        if (!outcome.happens()) {
          continue;
        }
        Instant at = outcome.at().plusSeconds(offsetSeconds);
        if (!at.isAfter(after)) {
          continue;
        }
        if (extraDays < 0) {
          extraDays = 0;
        }
        if (best.isEmpty() || at.isBefore(best.getFirst().at())) {
          best.clear();
        }
        if (best.isEmpty() || at.equals(best.getFirst().at())) {
          best.add(new Occurrence(event, outcome.at(), at));
        }
      }
    }
    return best;
  }

  /**
   * What the sun does not do on a solar day, in words for the node log; null if every chosen event
   * happens. For example "No sunset at 78.2°N on 21 June: the sun stays up".
   */
  String noEventOn(LocalDate day) {
    List<String> parts = new ArrayList<>();
    List<SunEvent> missing = new ArrayList<>();
    List<Boolean> up = new ArrayList<>();
    for (SunEvent event : events) {
      SunTimes.Outcome outcome = SunTimes.of(day, latitude, longitude, event);
      if (!outcome.happens()) {
        missing.add(event);
        up.add(outcome.stays());
      }
    }
    if (missing.isEmpty()) {
      return null;
    }
    // One sentence per reason, in the order the events were given.
    List<String> reasons = new ArrayList<>();
    for (int i = 0; i < missing.size(); i++) {
      String reason = reason(missing.get(i), up.get(i));
      if (!reasons.contains(reason)) {
        reasons.add(reason);
      }
    }
    String place = place() + " on " + DAY.format(day);
    for (String reason : reasons) {
      List<String> names = new ArrayList<>();
      for (int i = 0; i < missing.size(); i++) {
        if (reason(missing.get(i), up.get(i)).equals(reason)) {
          names.add(missing.get(i).words());
        }
      }
      parts.add("No " + String.join(" or ", names) + " at " + place + ": " + reason);
    }
    return String.join("; ", parts);
  }

  private static final DateTimeFormatter DAY = DateTimeFormatter.ofPattern("d MMMM", Locale.ENGLISH);

  private String place() {
    return String.format(Locale.ROOT, "%.1f°%s", Math.abs(latitude), latitude >= 0 ? "N" : "S");
  }

  private static String reason(SunEvent event, boolean staysAbove) {
    if (event == SunEvent.SUNRISE || event == SunEvent.SUNSET) {
      return staysAbove ? "the sun stays up" : "the sun stays down";
    }
    String height = String.format(Locale.ROOT, "%d° %s the horizon", Math.round(Math.abs(event.elevation())), event.elevation() < 0 ? "below" : "above");
    return staysAbove
        ? "the sun never gets as low as " + height
        : "the sun never gets as high as " + height;
  }

  /** The next {@code count} runs after an instant, in order. */
  List<Occurrence> upcoming(Instant after, int count) {
    List<Occurrence> runs = new ArrayList<>();
    Instant from = after;
    while (runs.size() < count) {
      List<Occurrence> group = next(from);
      if (group.isEmpty()) {
        break;
      }
      runs.addAll(group);
      from = group.getFirst().at();
    }
    return runs;
  }

  /**
   * The preview: the next five runs with their times in the zone, then the days with no event
   * among the next 30 solar days (a count, the first and last, and the words for the first).
   */
  List<String> preview(Instant now, ZoneId zone) {
    List<String> lines = new ArrayList<>();
    DateTimeFormatter shown = DateTimeFormatter.ofPattern("EEE d MMM HH:mm:ss xxx", Locale.ENGLISH);
    for (Occurrence o : upcoming(now, 5)) {
      lines.add(o.event().words() + " " + shown.format(o.at().atZone(zone)));
    }
    LocalDate today = solarDay(now);
    List<LocalDate> without = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      if (noEventOn(today.plusDays(i)) != null) {
        without.add(today.plusDays(i));
      }
    }
    if (without.isEmpty()) {
      lines.add("Every chosen event happens on each of the next 30 days.");
    } else {
      lines.add(
          "No event on "
              + without.size()
              + " of the next 30 days, from "
              + DAY.format(without.getFirst())
              + " to "
              + DAY.format(without.getLast())
              + ". "
              + noEventOn(without.getFirst()));
    }
    return lines;
  }

  /** The solar day an instant is on, for the node log. */
  static LocalDate solarDay(Instant now) {
    return now.atZone(ZoneOffset.UTC).toLocalDate();
  }
}
