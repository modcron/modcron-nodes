// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A disabled MQTT In stayed connected and subscribed while the broker kept sending. A
 * disabled trigger is stopped (core 0.3), so MQTT In leaves the broker, and enabling connects it
 * anew. A real broker (Moquette) and the real engine ({@link NodeHarness}).
 */
class MqttDisableEnableTest {
  static final String ID = "disable-test";
  static final String TOPIC = "sensors/#";

  EmbeddedBroker broker;
  MqttClient publisher;

  @BeforeEach
  void start() throws Exception {
    broker = new EmbeddedBroker();
    publisher = new MqttClient(broker.url(), "publisher", new MemoryPersistence());
    publisher.connect();
  }

  @AfterEach
  void stop() throws Exception {
    publisher.disconnect();
    publisher.close();
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  NodeHarness harness() {
    return NodeHarness.of(MqttIn.class)
        .service("broker", new MqttBroker(broker.url(), ID, null, null, null, null))
        .config(new MqttIn.Config("broker", TOPIC, 1, "text", null))
        .start();
  }

  void publish(String topic, String body) throws Exception {
    publisher.publish(topic, body.getBytes(StandardCharsets.UTF_8), 1, false);
  }

  /** The node is connected to the broker and subscribed, as far as the broker can tell. */
  void awaitJoined() throws Exception {
    MqttNodesTest.awaitTrue(
        "connected and subscribed",
        () ->
            broker.clientIds().contains(ID) && broker.subscriptions().contains(ID + ": " + TOPIC));
  }

  /** The broker has no client of the node's and no subscription of it. */
  void awaitGone() throws Exception {
    MqttNodesTest.awaitTrue(
        "disconnected: no client, no subscription",
        () -> !broker.clientIds().contains(ID) && broker.subscriptions().isEmpty());
  }

  static String body(Message m) {
    return m.payload().path("payload").asString();
  }

  @Test
  void aDisabledMqttInIsDisconnectedAndEnablingConnectsItAnew() throws Exception {
    try (NodeHarness h = harness()) {
      awaitJoined();
      publish("sensors/a", "before");
      assertThat(body(h.next("out"))).isEqualTo("before");
      assertThat(broker.clientIds()).containsExactlyInAnyOrder(ID, "publisher");

      h.disable();

      // not just quiet: gone from the broker
      awaitGone();
      assertThat(broker.clientIds()).containsExactly("publisher");
      assertThat(broker.subscriptions()).isEmpty();
      publish("sensors/a", "while disabled 1");
      publish("sensors/b", "while disabled 2");
      h.expectNothing(Duration.ofMillis(700));
      assertThat(h.received("out")).hasSize(1);
      assertThat(broker.clientIds()).as("it does not come back by itself").doesNotContain(ID);

      h.enable();

      awaitJoined(); // the same client id again, and subscribed
      assertThat(broker.clientIds()).containsExactlyInAnyOrder(ID, "publisher");
      publish("sensors/a", "after");
      assertThat(body(h.next("out"))).isEqualTo("after");
      assertThat(h.received("out"))
          .as(
              "published while disabled (QoS 1, a clean session): never delivered, not after"
                  + " enable")
          .extracting(MqttDisableEnableTest::body)
          .containsExactly("before", "after");
    }
  }

  @Test
  void disablingAndEnablingAgainAndAgainLeavesOneClientAndOneSubscription() throws Exception {
    try (NodeHarness h = harness()) {
      awaitJoined();
      for (int i = 1; i <= 10; i++) {
        int before = broker.connects(ID);
        h.disable();
        h.enable(); // at once: the same client id is used again while the last one is leaving
        // the new instance's own connection (right after enable the broker can still list
        // the leaving one, and this check passed on it)
        MqttNodesTest.awaitTrue("connected anew", () -> broker.connects(ID) > before);
        awaitJoined();
      }
      // Settled: one client of that id, subscribed, and messages arrive once each.
      Thread.sleep(500);
      assertThat(broker.clientIds()).containsExactlyInAnyOrder(ID, "publisher");
      assertThat(broker.subscriptions()).isEqualTo(Set.of(ID + ": " + TOPIC));
      publish("sensors/a", "one");
      publish("sensors/a", "two");
      assertThat(body(h.next("out"))).isEqualTo("one");
      assertThat(body(h.next("out"))).isEqualTo("two");
      h.expectNothing(Duration.ofMillis(500));
      assertThat(h.received("out")).hasSize(2);
      assertThat(MqttShared.openConnections()).isEqualTo(1);

      h.disable();
      awaitGone();
      assertThat(MqttShared.openConnections()).as("the shared connection closed").isZero();
    }
  }

  /**
   * A disable (a stop) returns once the node's client has left the broker, bounded, so a
   * stopped instance has let go, whatever the broker: with a client that takes 300 ms to leave, the
   * broker has no client of the node's id right after disable() returns (before, the stop returned
   * at once and the client stayed until its disconnect ran on the connection's thread).
   */
  @Test
  void aStopReturnsOnceItsClientHasLeftTheBroker() throws Exception {
    MqttShared.slowDisconnectMillis = 300;
    try (NodeHarness h = harness()) {
      awaitJoined();
      h.disable();
      long end = System.nanoTime() + 150_000_000L; // the broker's own bookkeeping, not 300 ms
      while (broker.clientIds().contains(ID) && System.nanoTime() < end) Thread.sleep(5);
      assertThat(broker.clientIds()).as("gone when disable() returned").doesNotContain(ID);
      assertThat(MqttShared.openConnections()).isZero();
    } finally {
      MqttShared.slowDisconnectMillis = 0;
    }
  }
}
