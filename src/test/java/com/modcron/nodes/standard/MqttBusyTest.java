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
    var h = new TestHost<>(new MqttIn.Config("b", "plant/#", 0, "auto", 0));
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
        .isEqualTo("the flow is backed up: 1 message on plant/# dropped since 12:34 UTC");
    int raised = h.alarms.size();
    for (int i = 0; i < 49; i++) {
      in.receive(h, null, msg());
    }
    assertThat(h.alarms).as("not renewed at every message").hasSize(raised);
    assertThat(h.logLines.stream().filter(l -> l.startsWith("warn: ")))
        .singleElement()
        .asString()
        .contains("the flow is backed up")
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

  @Test
  void aDisabledTriggerStaysASilentDrop() {
    var h = host();
    h.emitRefusal = new TriggerDisabled("stopped");
    new MqttIn().receive(h, null, msg());
    assertThat(h.alarms).isEmpty();
    assertThat(h.logLines).isEmpty();
    assertThat(h.emitted).isEmpty();
  }

  /** While the broker flaps, that alarm wins; the busy one waits for the link to stay up. */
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
        in.receive(h, null, msg()); // counted, no alarm of its own
        MqttFlappingTest.await("the alarm ends", () -> h.alarm == null);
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

  @Test
  void theFlappingAlarmWinsOverTheBusyOne() throws Exception {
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
        String flapping = h.alarm;
        int raised = h.alarms.size();
        in.receive(h, null, msg());
        assertThat(h.alarm).isEqualTo(flapping);
        assertThat(h.alarms).as("no busy alarm while the link is down").hasSize(raised);
        // the connection stays up: its alarm ends, and the next refusal raises the busy one
        MqttFlappingTest.await("the alarm ends", () -> h.alarm == null);
        in.receive(h, null, msg());
        assertThat(h.alarm).startsWith("the flow is backed up: ");
      } finally {
        in.stop(h);
        MqttShared.unitMillis = 1000;
        MqttShared.stableMillis = MqttShared.STABLE_SECONDS * 1000;
        MqttShared.jitter = savedJitter;
      }
    }
  }
}
