// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * Run by {@link SunSmallHeapTest} in a JVM of its own with a small heap: a Schedule in mode sun at
 * its default settings (sunrise and sunset, no offset), on a fixed clock, over a month with a
 * polar and an ordinary place. Prints "answers: N" for the messages sent in all.
 */
public final class SunSmallHeapMain {
  public static void main(String[] args) throws Exception {
    int answers = 0;
    for (double[] place : new double[][] {{51.5074, -0.1278}, {69.6492, 18.9553}}) {
      try (NodeHarness h =
          NodeHarness.of(Schedule.class)
              .config(Map.of("mode", "sun", "latitude", place[0], "longitude", place[1]))
              .timeZone("Europe/London")
              .startingAt(Instant.parse("2027-05-10T00:00:00Z"))
              .start()) {
        h.advance(Duration.ofDays(30));
        Thread.sleep(500);
        answers += h.received("out").size();
      }
    }
    // London: 2 a day for 30 days; Tromsø: the sun stops setting in the middle of the month.
    System.out.println("answers: " + answers);
    System.exit(answers > 60 ? 0 : 2);
  }
}
