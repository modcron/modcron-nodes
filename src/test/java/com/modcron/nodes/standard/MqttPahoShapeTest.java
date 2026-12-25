package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.Test;

/**
 * What MQTT In reads of the bundled Paho's private state (Paho 1.2.5) is found there. Each reader
 * does without it on another Paho; this test goes red when the bundled Paho changes, so the
 * readers are looked at again rather than silently doing without.
 */
class MqttPahoShapeTest {

  @Test
  void theQueueOfFlowsAndTheInboundQueueAreFound() throws Exception {
    var client = new MqttAsyncClient("tcp://127.0.0.1:1", "shape", new MemoryPersistence());
    try {
      assertThat(MqttShared.pahoPendingFlows(client)).as("ClientState.pendingFlows").isNotNull();
      assertThat(MqttShared.pahoInbound(client)).as("CommsCallback.messageQueue").isNotNull();
      assertThat(MqttShared.dropLeftAcks(client)).as("nothing left on a new client").isEmpty();
    } finally {
      client.close();
    }
  }

  @Test
  void onlyAcknowledgementsOfReceivedMessagesAreTakenOut() throws Exception {
    var client = new MqttAsyncClient("tcp://127.0.0.1:1", "shape2", new MemoryPersistence());
    try {
      @SuppressWarnings("unchecked")
      var flows = (java.util.Vector<Object>) MqttShared.pahoPendingFlows(client);
      var publish = new org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish(
          "out/x", new org.eclipse.paho.client.mqttv3.MqttMessage(new byte[] {1}));
      var pubrel = new org.eclipse.paho.client.mqttv3.internal.wire.MqttPubRel(
          new org.eclipse.paho.client.mqttv3.internal.wire.MqttPubRec(publish));
      flows.add(new org.eclipse.paho.client.mqttv3.internal.wire.MqttPubAck(8));
      flows.add(publish);
      flows.add(new org.eclipse.paho.client.mqttv3.internal.wire.MqttPubComp(9));
      flows.add(pubrel);
      assertThat(MqttShared.dropLeftAcks(client)).containsExactly(8);
      assertThat(flows).containsExactly(publish, pubrel);
    } finally {
      client.close();
    }
  }
}
