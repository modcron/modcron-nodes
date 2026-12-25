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
      var received = new org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish(
          "in/y", new org.eclipse.paho.client.mqttv3.MqttMessage(new byte[] {2}));
      received.setMessageId(10);
      flows.add(new org.eclipse.paho.client.mqttv3.internal.wire.MqttPubRec(received));
      assertThat(MqttShared.dropLeftAcks(client)).containsExactly(8);
      assertThat(flows).as("the PUBACK, PUBCOMP and PUBREC taken out").containsExactly(publish, pubrel);
    } finally {
      client.close();
    }
  }

  /** A connect in progress is seen as one (Paho's own, read through its private state). */
  @Test
  void aConnectInProgressIsSeen() throws Exception {
    try (var silent = new java.net.ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress())) {
      var accepted = new java.util.concurrent.CompletableFuture<java.net.Socket>();
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  accepted.complete(silent.accept()); // reads nothing, answers nothing
                } catch (java.io.IOException e) {
                  accepted.completeExceptionally(e);
                }
              });
      var client =
          new MqttAsyncClient(
              "tcp://127.0.0.1:" + silent.getLocalPort(), "shape3", new MemoryPersistence());
      org.eclipse.paho.client.mqttv3.IMqttToken token = null;
      try {
        assertThat(MqttShared.pahoConnecting(client)).as("not connecting yet").isFalse();
        var options = new org.eclipse.paho.client.mqttv3.MqttConnectOptions();
        options.setConnectionTimeout(60);
        options.setMqttVersion(org.eclipse.paho.client.mqttv3.MqttConnectOptions.MQTT_VERSION_3_1_1);
        token = client.connect(options);
        try (var socket = accepted.get(20, java.util.concurrent.TimeUnit.SECONDS)) {
          assertThat(MqttShared.pahoConnecting(client)).as("the CONNECT waits for its CONNACK").isTrue();
        }
      } finally {
        silent.close(); // the connect fails: its socket and the listening one are closed
        if (token != null) {
          try {
            token.waitForCompletion(20_000);
          } catch (org.eclipse.paho.client.mqttv3.MqttException e) {
            // the failed connect, as meant
          }
        }
        client.close(true);
      }
    }
  }

  /**
   * A Paho whose queue of flows cannot be read: said once in the server log, however many connects
   * follow, and nothing is taken out.
   */
  @Test
  void aQueueOfFlowsThatCannotBeReadIsSaidOnce() throws Exception {
    var said = MqttShared.class.getDeclaredField("PAHO_FLOWS_SAID");
    said.setAccessible(true);
    ((java.util.concurrent.atomic.AtomicBoolean) said.get(null)).set(false);
    var lines = new java.util.concurrent.CopyOnWriteArrayList<String>();
    var handler =
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord r) {
            if (r.getMessage() != null && r.getMessage().contains("queue of waiting acknowledgements")) {
              lines.add(r.getMessage());
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    var log = java.util.logging.Logger.getLogger(MqttShared.class.getName());
    log.addHandler(handler);
    var client = new MqttAsyncClient("tcp://127.0.0.1:1", "shape4", new MemoryPersistence());
    var comms = MqttAsyncClient.class.getDeclaredField("comms");
    comms.setAccessible(true);
    Object kept = comms.get(client);
    try {
      comms.set(client, null); // as a Paho without that queue
      assertThat(MqttShared.dropLeftAcks(client)).isEmpty();
      assertThat(MqttShared.dropLeftAcks(client)).isEmpty();
      assertThat(MqttShared.dropLeftAcks(client)).isEmpty();
      assertThat(lines).as("said once").hasSize(1);
    } finally {
      comms.set(client, kept);
      log.removeHandler(handler);
      client.close();
    }
  }
}
