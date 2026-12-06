// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import com.modcron.testing.TestWebSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A disabled trigger is stopped: the standard triggers other than MQTT In (that is {@link MqttDisableEnableTest}): a
 * disabled trigger is stopped and enabling starts it anew (core 0.3). On the real engine under the
 * harness's clock.
 */
class DisableEnableTest {
  static final Instant T0 = Instant.parse("2026-12-05T10:30:00Z");

  static void settle() {
    try {
      Thread.sleep(150);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Test
  void aDisabledIntervalScheduleRunsNothingAndAfterEnableTheNextRunIsOnSchedule() {
    try (NodeHarness h =
        NodeHarness.of(Schedule.class)
            .config(Map.of("mode", "interval", "intervalSeconds", 60))
            .startingAt(T0)
            .start()) {
      h.advance(Duration.ofSeconds(90));
      assertThat(ScheduleTimeTest.scheduled(h, 1)).containsExactly("2026-12-05T10:31:00Z");

      h.disable();
      assertThat(h.openSchedules()).as("its schedule is closed").isZero();
      h.advance(Duration.ofSeconds(310)); // 5 runs go by
      settle();
      assertThat(h.received("out")).as("nothing runs while disabled").hasSize(1);

      h.enable();
      Instant enabled = h.now();
      assertThat(h.openSchedules()).isEqualTo(1);
      settle();
      assertThat(h.received("out")).as("no overdue run at the enable").hasSize(1);

      h.advance(Duration.ofSeconds(30));
      var runs = ScheduleTimeTest.scheduled(h, 2);
      assertThat(runs).hasSize(2);
      assertThat(Instant.parse(runs.get(1))).as("the next one on schedule").isAfter(enabled);
    }
  }

  @Test
  void aDisabledCronScheduleRunsNoMissedRunEvenWhenRunMissedIsOn() {
    try (NodeHarness h =
        NodeHarness.of(Schedule.class)
            .config(
                Map.of("mode", "cron", "cron", "0 * * * *", "timeZone", "UTC", "runMissed", true))
            .startingAt(T0)
            .start()) {
      h.advance(Duration.ofMinutes(45)); // 11:15: the 11:00 run happened
      assertThat(ScheduleTimeTest.scheduled(h, 1)).containsExactly("2026-12-05T11:00:00Z");

      h.disable();
      h.advance(Duration.ofHours(3)); // 14:15: 12:00, 13:00 and 14:00 go by
      settle();
      assertThat(h.received("out")).hasSize(1);

      h.enable();
      settle();
      assertThat(h.received("out")).as("the missed runs are not made up").hasSize(1);

      h.advance(Duration.ofMinutes(45)); // 15:00
      assertThat(ScheduleTimeTest.scheduled(h, 2))
          .containsExactly("2026-12-05T11:00:00Z", "2026-12-05T15:00:00Z");
    }
  }

  @Test
  void httpInAnswersUnavailableWhileDisabledAndAcceptsAgainAfterEnable() {
    try (NodeHarness h =
        NodeHarness.of(HttpIn.class)
            .config(Map.of("path", "/in", "method", "POST", "reply", "accepted"))
            .start()) {
      assertThat(h.http("POST", "/in", "{}").status()).isEqualTo(202);
      h.next("out");

      h.disable();
      assertThat(h.http("POST", "/in", "{}").status())
          .as("answered \"unavailable\", not 404")
          .isEqualTo(503);
      h.expectNothing(Duration.ofMillis(300));
      assertThat(h.received("out")).hasSize(1);

      h.enable();
      assertThat(h.http("POST", "/in", "{\"again\":true}").status()).isEqualTo(202);
      assertThat(h.next("out").payload().path("body").path("again").asBoolean()).isTrue();
    }
  }

  @Test
  void webSocketInListeningClosesItsClientsWhenDisabledAndTakesNewOnesAfterEnable() {
    try (NodeHarness h =
        NodeHarness.of(WebSocketIn.class)
            .config(Map.of("mode", "listen", "path", "chat"))
            .start()) {
      TestWebSocket first = h.webSocket("/chat");
      first.sendFromClient("one");
      assertThat(h.next("out").payload().path("payload").asString()).isEqualTo("one");

      h.disable();
      assertThat(first.isOpen()).as("its client was closed").isFalse();
      TestWebSocket during = h.webSocket("/chat");
      assertThat(during.isOpen()).as("a newcomer is closed at once").isFalse();
      during.sendFromClient("lost");
      h.expectNothing(Duration.ofMillis(300));

      h.enable();
      TestWebSocket again = h.webSocket("/chat");
      assertThat(again.isOpen()).isTrue();
      again.sendFromClient("two");
      assertThat(h.next("out").payload().path("payload").asString()).isEqualTo("two");
      assertThat(h.received("out")).hasSize(2);
    }
  }
}
