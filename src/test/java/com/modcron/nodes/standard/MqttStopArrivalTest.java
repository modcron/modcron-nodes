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
  /** Stops every node a test started (again, if it did): one left would keep later tests waiting. */
  final java.util.List<Runnable> stops = new java.util.ArrayList<>();

  @BeforeEach
  void start() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
  }

  @AfterEach
  void stop() throws Exception {
    MqttShared.betweenStopSteps = null;
    MqttShared.onArrived = null;
    MqttShared.slowDisconnectMillis = 0;
    stops.forEach(Runnable::run);
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  private TestHost<MqttIn.Config> host() {
    return host("plant/#", true);
  }

  private TestHost<MqttIn.Config> host(String filter, boolean keep) {
    TestHost<MqttIn.Config> h =
        new TestHost<>(new MqttIn.Config("b", filter, 2, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return new MqttNotReadLossTest.CountedShare(1 << 20);
          }
        };
    h.services.put("b", new MqttBroker(broker.url(), "stops", null, null, null, null, keep));
    return h;
  }

  private MqttIn started(TestHost<MqttIn.Config> host) throws Exception {
    MqttIn node = new MqttIn();
    stops.add(() -> node.stop(host));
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
    var arrived = new java.util.concurrent.CountDownLatch(1);
    var sent = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.onArrived = m -> arrived.countDown();
    MqttShared.slowDisconnectMillis = 2_000; // the client is still connected meanwhile
    MqttShared.betweenStopSteps =
        () -> {
          try {
            send(packet);
            sent.set(true);
            // it may arrive or, once the connection has given its room back, be left unread
            if (arrived.await(1, java.util.concurrent.TimeUnit.SECONDS)) {
              Thread.sleep(300); // time for its acknowledgement, were there one
            }
          } catch (IOException e) {
            throw new IllegalStateException(e);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    node.stop(host);
    assertThat(sent.get()).as("sent between the two steps of the stop").isTrue();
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

  /**
   * Two nodes on one connection with a clean session: the filter of the one that stops is
   * unsubscribed, the other's is not.
   */
  @Test
  void aNodeThatStopsOnASharedConnectionTakesItsSubscriptionWithIt() throws Exception {
    var firstHost = host("plant/#", false);
    var secondHost = host("other/#", false);
    MqttIn first = started(firstHost);
    MqttIn second = started(secondHost);
    first.stop(firstHost);
    MqttNodesTest.awaitTrue("unsubscribed", () -> !broker.unsubscribes.isEmpty());
    assertThat(broker.unsubscribes).containsExactly("plant/#");
    assertThat(broker.levels).as("one connection").hasSize(1);
    second.stop(secondHost);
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
