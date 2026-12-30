// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Overloaded;
import com.modcron.nodes.standard.MqttQos2StoreTest.SessionBroker;
import java.util.function.DoubleSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * MQTT In at QoS 1 without 'Keep messages while away': what the broker still held is lost when the
 * connection closes. A slow flow lost most messages that way, and nothing said so.
 */
class MqttCleanSessionCloseTest {
  private static final String AT_START =
      "info: Messages the broker holds for this node are lost whenever the connection closes.";

  private DoubleSupplier savedJitter;
  private SessionBroker broker;
  private MqttIn node;
  private TestHost<MqttIn.Config> host;

  @BeforeEach
  void start() throws Exception {
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 50;
    MqttShared.jitter = () -> 1.0;
    broker = new SessionBroker();
  }

  @AfterEach
  void stop() throws Exception {
    if (node != null) {
      node.stop(host);
    }
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    broker.close();
  }

  /** Three messages wait for the flow, then the connection is lost. */
  private void loseTheConnectionWithThreeWaiting(boolean keep) throws Exception {
    startNode(1, keep);
    for (int i = 1; i <= 3; i++) {
      broker.sendAtQos1(i, "plant/" + i);
    }
    MqttNodesTest.awaitTrue(
        "three wait", () -> host.alarm != null && host.alarm.contains(": 3 held"));
    broker.cut();
    MqttNodesTest.awaitTrue("connected again", () -> said("Connected again to"));
  }

  private void startNode(int qos, boolean keep) throws Exception {
    host = new TestHost<>(new MqttIn.Config("b", "plant/#", qos, "text", 0));
    host.services.put("b", new MqttBroker(broker.url(), "closes", null, null, null, null, keep));
    host.emitRefusal = new Overloaded(MqttWithoutLossTest.REASON);
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
  }

  private boolean said(String words) {
    return host.logLines.stream().anyMatch(l -> l.contains(words));
  }

  @Test
  void theAlarmSaysHowManyWaitedWhenTheConnectionClosedAndStandsOnceTheyAreTaken()
      throws Exception {
    loseTheConnectionWithThreeWaiting(false);
    String text =
        "The broker connection closed while 3 messages waited here for the flow. Any others the"
            + " broker held are lost: turn on 'Keep messages while away' in the service";
    assertThat(host.alarms).as("%s", host.alarms).anyMatch(a -> a.startsWith(text));

    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("all three taken", () -> host.emitted.size() == 3);
    Thread.sleep(200);
    // the connection's own alarm stands beside it (the test's connection was up only briefly), so
    // its end may be cut
    assertThat(host.alarm)
        .as("still said")
        .startsWith(text.substring(0, text.indexOf(": turn on")))
        .hasSizeLessThanOrEqualTo(200);
  }

  @Test
  void aKeptSessionThatClosesSaysNothingOfIt() throws Exception {
    loseTheConnectionWithThreeWaiting(true);
    assertThat(said("connection closed while")).isFalse();
    assertThat(said(AT_START)).isFalse();
  }

  @Test
  void theStartSaysItOnceAtQos1AndNotAtQos0() throws Exception {
    loseTheConnectionWithThreeWaiting(false);
    assertThat(host.logLines.stream().filter(l -> l.startsWith(AT_START))).hasSize(1);
    node.stop(host);
    MqttNodesTest.awaitTrue("the client gone", () -> MqttShared.openConnections() == 0);
    startNode(0, false);
    assertThat(said(AT_START)).isFalse();
  }
}
