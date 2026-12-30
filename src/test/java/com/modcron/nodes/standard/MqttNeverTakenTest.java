// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * MQTT In at QoS 1 and 2 when the engine says a message can never be taken (it is more than all
 * the inboxes may hold): offered again it would be refused for ever and the messages that follow it
 * would wait for ever, so it is acknowledged once and dropped, with a node error line (topic and
 * size) and an alarm that counts the drops and stands. A message that follows it is taken. A real
 * broker; the flow is a fake.
 */
class MqttNeverTakenTest {
  EmbeddedBroker broker;
  MqttClient publisher;
  MqttIn in;
  TestHost<MqttIn.Config> host;
  final AtomicInteger acknowledged = new AtomicInteger();

  @BeforeEach
  void start() throws Exception {
    broker = new EmbeddedBroker();
    publisher = new MqttClient(broker.url(), "publisher", new MemoryPersistence());
    publisher.connect();
    MqttShared.afterAck = acknowledged::incrementAndGet;
  }

  @AfterEach
  void stop() throws Exception {
    MqttShared.afterAck = null;
    if (in != null) in.stop(host);
    publisher.disconnect();
    publisher.close();
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  @ParameterizedTest(name = "QoS {0}")
  @ValueSource(ints = {1, 2})
  void aMessageThatCanNeverBeTakenIsAcknowledgedOnceAndDroppedAndTheNextOneIsTaken(int qos)
      throws Exception {
    host = new TestHost<>(new MqttIn.Config("b", "plant/#", qos, "text", 0));
    host.services.put("b", new MqttBroker(broker.url(), "never-" + qos, null, null, false, false));
    in = new MqttIn();
    in.start(host);
    MqttNodesTest.awaitTrue(
        "subscribed", () -> broker.subscriptions().contains("never-" + qos + ": plant/#"));
    host.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();

    publisher.publish("plant/a", "x".repeat(3000).getBytes(StandardCharsets.UTF_8), qos, false);
    MqttNodesTest.awaitTrue("acknowledged", () -> acknowledged.get() == 1);
    MqttNodesTest.awaitTrue("the alarm", () -> host.alarm != null);

    host.emitRefusal = null; // the flow takes what fits
    publisher.publish("plant/a", "small".getBytes(StandardCharsets.UTF_8), qos, false);
    MqttNodesTest.awaitTrue("the next one taken", () -> host.emitted.size() == 1);
    Thread.sleep(500); // the dropped one is not offered again
    assertThat(host.emitted.stream().map(e -> ((Message) e[1]).payload().path("payload").asString()))
        .containsExactly("small");
    assertThat(acknowledged.get()).as("each acknowledged once").isEqualTo(2);

    List<String> errors = host.logLines.stream().filter(l -> l.startsWith("error: ")).toList();
    assertThat(errors).singleElement().asString().contains("plant/a").contains("3 KB").doesNotContain("xxxx");
    assertThat(host.alarm)
        .startsWith("See the node log for what to change: 1 message on plant/# can never be taken and was dropped since ")
        .endsWith(" UTC")
        .doesNotContain("the flow has no room");
  }

  // The alarm and the counts, without a broker: the node is handed the messages as the connection
  // hands them (QoS 1 and 2 are "waits" when the node asks for them).

  private static MqttShared.Incoming message(int qos) {
    return new MqttShared.Incoming("plant/a", "{\"t\":1}".getBytes(StandardCharsets.UTF_8), qos, false, false);
  }

  private static TestHost<MqttIn.Config> flow(int qos) {
    var h = new TestHost<>(new MqttIn.Config("b", "plant/#", qos, "auto", 0));
    h.clock =
        java.time.Clock.fixed(
            java.time.Instant.parse("2026-12-05T12:34:56Z"), java.time.ZoneOffset.UTC);
    h.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    return h;
  }

  @org.junit.jupiter.api.Test
  void theAlarmStandsWhenALaterMessageIsTaken() {
    var h = flow(1);
    var node = new MqttIn();
    assertThat(node.receive(h, null, message(1))).isEqualTo(MqttShared.Delivery.DROPPED);
    String alarm = h.alarm;
    assertThat(alarm).startsWith("See the node log for what to change: 1 message on plant/# can never be taken and was dropped since ");
    h.emitRefusal = null;
    assertThat(node.receive(h, null, message(1))).isEqualTo(MqttShared.Delivery.TAKEN);
    assertThat(h.alarm).as("a message taken after it does not end it").isEqualTo(alarm);
    assertThat(h.alarmsCleared.get()).isZero();
  }

  @org.junit.jupiter.api.Test
  void severalDropsAtOnceAreAllCountedInTheAlarm() {
    var h = flow(2);
    var node = new MqttIn();
    for (int i = 0; i < 5; i++) {
      assertThat(node.receive(h, null, message(2))).isEqualTo(MqttShared.Delivery.DROPPED);
    }
    assertThat(h.alarm).startsWith("See the node log for what to change: 5 messages on plant/# can never be taken and were dropped since ");
    assertThat(h.logLines.stream().filter(l -> l.startsWith("error: "))).as("one per message").hasSize(5);
    h.advance(java.time.Duration.ofSeconds(11));
    node.receive(h, null, message(2));
    assertThat(h.alarm).startsWith("See the node log for what to change: 6 messages on plant/# can never be taken and were dropped since ");
  }

  /** The node error line of a message more than all the inboxes may hold: what happened, in full. */
  @org.junit.jupiter.api.Test
  void theErrorLineSaysItCanNeverBeTakenAndWasAcknowledged() {
    var h = flow(1);
    new MqttIn().receive(h, null, message(1));
    List<String> errors = h.logLines.stream().filter(l -> l.startsWith("error: ")).toList();
    assertThat(errors)
        .singleElement()
        .asString()
        .contains(
            " on plant/a can never be taken and was dropped: it is more than all the inboxes may"
                + " hold in memory, so it was acknowledged and not sent again.");
  }

  @org.junit.jupiter.api.Test
  void aDropIsCounted() {
    var h = flow(1);
    var node = new MqttIn();
    node.receive(h, null, message(1));
    node.receive(h, null, message(1));
    assertThat(node.refusedTotal.get()).isEqualTo(2);
  }

  @org.junit.jupiter.api.Test
  void atQos0TheDropIsTheBusyKindOfDropAndAMessageTakenLaterEndsItsAlarm() {
    var h = flow(0);
    var node = new MqttIn();
    assertThat(node.receive(h, null, message(0))).isEqualTo(MqttShared.Delivery.DROPPED);
    assertThat(h.alarm).startsWith("See the node log for what to change: 1 message on plant/# can never be taken and was dropped since ");
    assertThat(h.logLines.stream().filter(l -> l.startsWith("error: "))).isEmpty();
    h.emitRefusal = null;
    assertThat(node.receive(h, null, message(0))).isEqualTo(MqttShared.Delivery.TAKEN);
    assertThat(h.alarm).as("ended: a QoS 0 drop alarm is the busy one").isNull();
  }

  /** Even when a busy drop was said between (it ends with the next taken message as ever). */
  @org.junit.jupiter.api.Test
  void theAlarmStandsAlthoughABusyDropWasSaidAfterIt() {
    var h = flow(1);
    var node = new MqttIn();
    node.receive(h, null, message(1)); // can never be taken
    h.emitRefusal = new com.modcron.node.Overloaded("the inbox of gate is closed for now");
    node.receive(h, null, message(0)); // a QoS 0 message dropped as busy
    h.emitRefusal = null;
    assertThat(node.receive(h, null, message(1))).isEqualTo(MqttShared.Delivery.TAKEN);
    assertThat(h.alarmsCleared.get()).as("the node does not end the never alarm").isZero();
  }
}
