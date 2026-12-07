// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * An event of the sun that a Schedule in mode sun can run on. Each is the moment the sun's centre
 * crosses a height above the horizon, or its highest point. The {@code id} is what the config
 * lists and what tags the message.
 */
enum SunEvent {
  SUNRISE("sunrise", "sunrise", Kind.RISE, 90.833),
  SUNSET("sunset", "sunset", Kind.SET, 90.833),
  CIVIL_DAWN("civil-dawn", "civil dawn", Kind.RISE, 96),
  NAUTICAL_DAWN("nautical-dawn", "nautical dawn", Kind.RISE, 102),
  ASTRONOMICAL_DAWN("astronomical-dawn", "astronomical dawn", Kind.RISE, 108),
  CIVIL_DUSK("civil-dusk", "civil dusk", Kind.SET, 96),
  NAUTICAL_DUSK("nautical-dusk", "nautical dusk", Kind.SET, 102),
  ASTRONOMICAL_DUSK("astronomical-dusk", "astronomical dusk", Kind.SET, 108),
  SOLAR_NOON("solar-noon", "solar noon", Kind.NOON, 0),
  /** In the evening: the sun comes down to 6° above the horizon. */
  EVENING_GOLDEN_HOUR_START("evening-golden-hour-start", "evening golden hour start", Kind.SET, 84),
  /** In the morning: the sun has risen to 6° above the horizon. */
  MORNING_GOLDEN_HOUR_END("morning-golden-hour-end", "morning golden hour end", Kind.RISE, 84);

  enum Kind {
    RISE,
    SET,
    NOON
  }

  private final String id;
  private final String words;
  private final Kind kind;
  private final double zenith;

  SunEvent(String id, String words, Kind kind, double zenith) {
    this.id = id;
    this.words = words;
    this.kind = kind;
    this.zenith = zenith;
  }

  String id() {
    return id;
  }

  /** The event in words, for the node log. */
  String words() {
    return words;
  }

  Kind kind() {
    return kind;
  }

  /** The angle from straight up to the sun's centre at the event, in degrees. */
  double zenith() {
    return zenith;
  }

  /** The height of the sun's centre at the event above the horizon, in degrees (negative: below). */
  double elevation() {
    return 90 - zenith;
  }

  static Optional<SunEvent> byId(String id) {
    return Arrays.stream(values()).filter(e -> e.id.equals(id)).findFirst();
  }

  static List<String> ids() {
    return Arrays.stream(values()).map(SunEvent::id).toList();
  }
}
