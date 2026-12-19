// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A subscribe the client cuts short because it is closing (a message not read closed it while the
 * subscriptions were being renewed: "Client is currently disconnecting") is not the broker refusing
 * the subscription: the node is not failed, and the connection's loop subscribes again when it
 * connects again.
 */
class MqttSubscribeClosingTest {
  EmbeddedBroker broker;
  MqttIn in;
  TestHost<MqttIn.Config> host;

  @AfterEach
  void stop() throws Exception {
    MqttShared.beforeSubscribe = null;
    if (in != null) in.stop(host);
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    if (broker != null) broker.close();
  }

  @Test
  void aSubscribeCutShortByTheClientClosingDoesNotFailTheNode() throws Exception {
    broker = new EmbeddedBroker();
    AtomicInteger calls = new AtomicInteger();
    MqttShared.beforeSubscribe =
        filter -> {
          if (calls.incrementAndGet() == 1) {
            throw new MqttException(MqttException.REASON_CODE_CLIENT_DISCONNECTING);
          }
        };
    host = new TestHost<>(new MqttIn.Config("b", "plant/closing", 1, "text", 0));
    host.recordFailures = true;
    host.services.put("b", new MqttBroker(broker.url(), "closing-1", null, null, false, false));
    in = new MqttIn();
    in.start(host);
    MqttNodesTest.awaitTrue("the subscribe was tried", () -> calls.get() >= 1);
    Thread.sleep(1_000); // a refusal would have failed the node by now
    assertThat(host.failures).as("the node is not failed").isEmpty();
  }
}
