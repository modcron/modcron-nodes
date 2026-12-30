// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Overloaded;
import com.modcron.node.TriggerDisabled;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** MQTT In when the flow cannot take a message (the engine's emit throws Overloaded). */
class MqttBusyTest {
  static final String REASON =
      "MQTT In: the inbox of gate-node is closed for want of memory; try again later";

  static MqttShared.Incoming msg() {
    return new MqttShared.Incoming("plant/a", "{\"t\":1}".getBytes(), 0, false, false);
  }

  static TestHost<MqttIn.Config> host() {
    return host(0);
  }

  private static TestHost<MqttIn.Config> host(int qos) {
    var h = new TestHost<>(new MqttIn.Config("b", "plant/#", qos, "auto", 0));
    h.clock =
        java.time.Clock.fixed(
            java.time.Instant.parse("2026-12-05T12:34:56Z"), java.time.ZoneOffset.UTC);
    return h;
  }

  @Test
  void aRefusedMessageGivesOneLogLineAndTheAlarmWithTheCount() {
    var h = host();
    h.emitRefusal = new Overloaded(REASON);
    var in = new MqttIn();
    in.receive(h, null, msg());
    assertThat(h.alarm)
        .isEqualTo("the flow has no room: 1 message on plant/# dropped since 12:34 UTC");
    for (int i = 0; i < 49; i++) {
      in.receive(h, null, msg());
    }
    assertThat(h.alarm)
        .as("every drop counted at once")
        .isEqualTo("the flow has no room: 50 messages on plant/# dropped since 12:34 UTC");
    assertThat(h.logLines.stream().filter(l -> l.startsWith("warn: ")))
        .singleElement()
        .asString()
        .contains("A message was refused: ")
        .contains("gate-node");
    h.advance(Duration.ofSeconds(11));
    in.receive(h, null, msg());
    assertThat(h.alarm).contains("51 messages on plant/# dropped since 12:34 UTC");
    assertThat(h.emitted).isEmpty();
  }

  @Test
  void theNextSuccessfulEmitClearsTheAlarmOnce() {
    var h = host();
    h.emitRefusal = new Overloaded(REASON);
    var in = new MqttIn();
    in.receive(h, null, msg());
    h.emitRefusal = null;
    int cleared = h.alarmsCleared.get();
    in.receive(h, null, msg());
    assertThat(h.alarm).isNull();
    assertThat(h.emitted).hasSize(1);
    in.receive(h, null, msg());
    assertThat(h.alarmsCleared.get()).isEqualTo(cleared + 1);
    // and a new run of refusals counts from one again
    h.emitRefusal = new Overloaded(REASON);
    in.receive(h, null, msg());
    assertThat(h.alarm).contains("1 message on plant/#");
  }

  /** Two drops at the same moment: the alarm never stays at the older count. */
  @Test
  void twoDropsAtOnceLeaveTheAlarmAtTheHigherCount() throws Exception {
    var inFirst = new java.util.concurrent.CountDownLatch(1);
    var h =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 0, "auto", 0)) {
          @Override
          public void alarm(String text) {
            if (text.contains(" 1 message ")) {
              inFirst.countDown();
              try {
                Thread.sleep(500); // the second drop comes while the first is being said
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            }
            super.alarm(text);
          }
        };
    h.emitRefusal = new Overloaded(REASON);
    var in = new MqttIn();
    Thread first = Thread.ofVirtual().start(() -> in.receive(h, null, msg()));
    assertThat(inFirst.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    in.receive(h, null, msg());
    first.join();
    assertThat(h.alarm).startsWith("the flow has no room: 2 messages on plant/#");
  }

  private static void waiting(MqttIn in, TestHost<MqttIn.Config> h) throws Exception {
    var hold =
        MqttIn.class.getDeclaredMethod("hold", com.modcron.node.TriggerHost.class, String.class);
    hold.setAccessible(true);
    hold.invoke(in, h, MqttIn.waitingAlarm(1));
  }

  /** A drop is said over the waiting alarm; once the drop's has ended, the waiting one is said again. */
  @Test
  void theWaitingAlarmIsSaidAgainAfterADropAlarmThatEnded() throws Exception {
    var h = host();
    var in = new MqttIn();
    waiting(in, h);
    assertThat(h.alarm).isEqualTo(MqttIn.waitingAlarm(1));
    in.overflowed(h, "plant/a");
    assertThat(h.alarm).startsWith("1 message on plant/# dropped since ");
    h.advance(MqttIn.OVERFLOW_ALARM_STANDS);
    in.overflowTick(h);
    assertThat(h.alarm).isNull();
    waiting(in, h);
    assertThat(h.alarm).isEqualTo(MqttIn.waitingAlarm(1));
  }

  /** The same after a message that can never be taken. */
  @Test
  void theWaitingAlarmIsSaidAgainAfterAMessageThatCanNeverBeTaken() throws Exception {
    var h = host(1);
    var in = new MqttIn();
    waiting(in, h);
    h.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    in.receive(
        h, null, new MqttShared.Incoming("plant/a", "{\"t\":1}".getBytes(), 1, false, false));
    assertThat(h.alarm).startsWith("See the node log for what to change: 1 message on plant/# can never be taken");
    waiting(in, h);
    assertThat(h.alarm).isEqualTo(MqttIn.waitingAlarm(1));
  }

  @Test
  void aDisabledTriggerStaysASilentDrop() {
    var h = host();
    h.emitRefusal = new TriggerDisabled("stopped");
    new MqttIn().receive(h, null, msg());
    assertThat(h.alarms).isEmpty();
    assertThat(h.logLines).isEmpty();
    assertThat(h.emitted).isEmpty();
  }

  /** A refusal while the flapping alarm is up must not keep that alarm up for good. */
  @Test
  void theFlappingAlarmEndsWhenTheLinkStaysUpEvenAfterARefusalMeanwhile() throws Exception {
    var savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 2;
    MqttShared.stableMillis = 600;
    MqttShared.jitter = () -> 1.0;
    try (var broker = new MqttFlappingTest.DroppingBroker(i -> i < 3 ? 30 : -1)) {
      var h = host();
      h.services.put("b", new MqttBroker(broker.url(), "c-busy2", null, null, false, false));
      var in = new MqttIn();
      in.start(h);
      try {
        MqttFlappingTest.await(
            "the flapping alarm", () -> h.alarm != null && h.alarm.contains("3 times in a row"));
        h.emitRefusal = new Overloaded(REASON);
        in.receive(h, null, msg()); // said with the flapping alarm, not hidden behind it
        // the link stays up: its part ends, the drop's stands until a message is taken
        MqttFlappingTest.await(
            "the link's part ends",
            () -> h.alarm != null && !h.alarm.contains(FLAPPING) && !h.alarm.contains("times in a row"));
        assertThat(h.alarm).startsWith("the flow has no room: 1 message on plant/# dropped since ");
        h.emitRefusal = null;
        in.receive(h, null, msg());
        assertThat(h.alarm).as("no alarm stands while messages flow").isNull();
        assertThat(h.emitted).hasSize(1);
      } finally {
        in.stop(h);
        MqttShared.unitMillis = 1000;
        MqttShared.stableMillis = MqttShared.STABLE_SECONDS * 1000;
        MqttShared.jitter = savedJitter;
      }
    }
  }

  /** The link's part of an alarm that also says a drop (see MqttDropWithLinkAlarmTest). */
  static final String FLAPPING = "; the broker drops the connection again and again";

  /** While the broker flaps, a drop is said with that alarm, first: never hidden behind it. */
  @Test
  void aBusyDropShowsWithTheFlappingAlarm() throws Exception {
    var savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 2;
    MqttShared.stableMillis = 600;
    MqttShared.jitter = () -> 1.0;
    try (var broker = new MqttFlappingTest.DroppingBroker(i -> i < 3 ? 30 : -1)) {
      var h = host();
      h.services.put("b", new MqttBroker(broker.url(), "c-busy", null, null, false, false));
      var in = new MqttIn();
      in.start(h);
      try {
        MqttFlappingTest.await(
            "the flapping alarm", () -> h.alarm != null && h.alarm.contains("3 times in a row"));
        h.emitRefusal = new Overloaded(REASON);
        in.receive(h, null, msg());
        assertThat(h.alarm)
            .as("the drop first, then the link")
            .startsWith("the flow has no room: 1 message on plant/# dropped since 12:34 UTC")
            .contains(FLAPPING)
            .endsWith("(see the node log)")
            .hasSizeLessThanOrEqualTo(200);
        // the connection stays up: the link's part ends, the drop's stands
        MqttFlappingTest.await(
            "the link's part ends", () -> h.alarm != null && !h.alarm.contains(FLAPPING));
        assertThat(h.alarm).startsWith("the flow has no room: ");
      } finally {
        in.stop(h);
        MqttShared.unitMillis = 1000;
        MqttShared.stableMillis = MqttShared.STABLE_SECONDS * 1000;
        MqttShared.jitter = savedJitter;
      }
    }
  }
}
