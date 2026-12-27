// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.standard.MqttConnectNotReadTest.AtOnceBroker;
import java.io.IOException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A message that arrives while the last node of a broker connection stops: no node takes it, so it
 * is not acknowledged (the broker keeps it for a kept session). A broker stand-in on a socket.
 */
class MqttStopArrivalTest {

  AtOnceBroker broker;

  @BeforeEach
  void start() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
  }

  @AfterEach
  void stop() throws Exception {
    MqttShared.betweenStopSteps = null;
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  private TestHost<MqttIn.Config> host() {
    TestHost<MqttIn.Config> h =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 2, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return new MqttNotReadLossTest.CountedShare(1 << 20);
          }
        };
    h.services.put("b", new MqttBroker(broker.url(), "stops", null, null, null, null, true));
    return h;
  }

  private static MqttIn started(TestHost<MqttIn.Config> host) throws Exception {
    MqttIn node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue(
        "connected", () -> host.logLines.stream().anyMatch(l -> l.contains("Connected to ")));
    return node;
  }

  private void send(byte[] packet) throws IOException {
    var out = broker.open.get(0).getOutputStream();
    out.write(packet);
    out.flush();
  }

  /** Stops the only node, with {@code packet} sent between the two steps of its stop. */
  private TestHost<MqttIn.Config> stopWhileArrives(byte[] packet) throws Exception {
    var host = host();
    MqttIn node = started(host);
    MqttShared.betweenStopSteps =
        () -> {
          try {
            send(packet);
          } catch (IOException e) {
            // the connection is closed already: the message never leaves the broker
          }
          long end = System.nanoTime() + 1_000_000_000L;
          while (broker.pubacks.isEmpty() && broker.pubcomps.isEmpty() && System.nanoTime() < end) {
            try {
              Thread.sleep(10);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              return;
            }
          }
        };
    node.stop(host);
    return host;
  }

  @Test
  void aQos1MessageThatArrivesWhileTheLastNodeStopsIsNotAcknowledged() throws Exception {
    var host = stopWhileArrives(AtOnceBroker.publish("plant/a", 8, false, 8));
    assertThat(host.emitted).as("not taken").isEmpty();
    assertThat(broker.pubacks).as("not acknowledged: " + host.logLines).isEmpty();
  }

  @Test
  void aQos2MessageThatArrivesWhileTheLastNodeStopsIsNotCompleted() throws Exception {
    byte[] p = MqttReadGateTest.publish("plant/a", 2, 8);
    p[p.length - 8 - 1] = 9; // packet id 9
    var host = stopWhileArrives(p);
    assertThat(host.emitted).as("not taken").isEmpty();
    assertThat(broker.pubcomps).as("not completed: " + host.logLines).isEmpty();
  }

  /** Two nodes on one connection: it stays for the second when the first stops, and ends with it. */
  @Test
  void theConnectionStaysUntilItsLastNodeStops() throws Exception {
    var firstHost = host();
    var secondHost = host();
    MqttIn first = started(firstHost);
    MqttIn second = started(secondHost);
    assertThat(broker.levels).as("one connection for both").hasSize(1);
    first.stop(firstHost);
    send(AtOnceBroker.publish("plant/a", 8, false, 8));
    MqttNodesTest.awaitTrue("acknowledged", () -> broker.pubacks.contains("1:8"));
    assertThat(secondHost.emitted).as("taken by the node that stays").hasSize(1);
    assertThat(firstHost.emitted).as("not by the one that stopped").isEmpty();
    assertThat(broker.levels).as("the same connection").hasSize(1);
    second.stop(secondHost);
    MqttNodesTest.awaitTrue("the connection ended", () -> broker.open.isEmpty());
  }
}
