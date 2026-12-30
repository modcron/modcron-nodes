package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.function.DoubleSupplier;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A QoS 1 message whose JSON value the server can give later ("not now") waits at the broker and
 * is taken once there is room; one whose value is more than the server can ever give one node
 * ("never") is acknowledged and dropped, in a node error line and the never alarm, so it cannot
 * hold the line for ever and is not sent again. A real broker
 * (Moquette); the flow and the server's working memory are fakes.
 */
class MqttValueNeverTest {

  EmbeddedBroker broker;
  MqttClient publisher;
  MqttIn node;
  TestHost<MqttIn.Config> host;
  DoubleSupplier savedJitter;

  /** Working memory that gives small asks, and refuses large ones in the engine's words. */
  static final class Memory implements NodeMemory {
    volatile boolean never = true;
    volatile int notNowLeft;

    @Override
    public MemoryLease reserve(long bytes) {
      if (bytes >= 64 * 1024) {
        if (never) {
          throw new Overloaded(
              "'q' asked for " + bytes + " bytes of working memory: more than this server "
                  + Refusal.EVER + " (heap 512 MB, at most about 422 MB alone).");
        }
        if (notNowLeft > 0) {
          notNowLeft--;
          throw new Overloaded("other nodes hold the server's working memory now.");
        }
      }
      return new MemoryLease() {
        @Override
        public long bytes() {
          return bytes;
        }

        @Override
        public void grow(long more) {}

        @Override
        public com.modcron.node.Attachment attachment(String n, String t, byte[] b) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
      };
    }

    @Override
    public MemoryLease reserve(long bytes, java.time.Duration wait) {
      return reserve(bytes);
    }
  }

  final Memory memory = new Memory();

  @BeforeEach
  void start() throws Exception {
    broker = new EmbeddedBroker();
    publisher = new MqttClient(broker.url(), "publisher", new MemoryPersistence());
    publisher.connect();
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 20;
    MqttShared.jitter = () -> 1.0;
  }

  @AfterEach
  void stop() throws Exception {
    if (node != null) node.stop(host);
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    publisher.disconnect();
    publisher.close();
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  void start(String id, boolean keep) throws Exception {
    host =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "auto", 0)) {
          @Override
          public NodeMemory memory() {
            return memory;
          }
        };
    host.services.put("b", new MqttBroker(broker.url(), id, null, null, null, null, keep));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue("subscribed", () -> broker.subscriptions().contains(id + ": plant/#"));
  }

  static String records(int bytes) {
    StringBuilder b = new StringBuilder("[");
    while (b.length() < bytes - 20) b.append("{\"i\":1,\"v\":\"ab\"},");
    return b.append("{\"i\":0,\"v\":\"z\"}]").toString();
  }

  void publish(String topic, String body) throws Exception {
    publisher.publish(topic, body.getBytes(StandardCharsets.UTF_8), 1, false);
  }

  static java.util.List<String> bodies(TestHost<?> h) {
    return h.emitted.stream()
        .map(e -> ((Message) e[1]).payload().path("payload"))
        .map(p -> p.isString() ? p.asString() : "<json>")
        .toList();
  }

  @Test
  void notNowAQos1MessageWaitsAtTheBrokerAndIsTakenOnceThereIsRoom() throws Exception {
    memory.never = false;
    memory.notNowLeft = 3;
    start("value-not-now", false);
    publish("plant/a", records(200_000));
    publish("plant/a", "after");
    MqttNodesTest.awaitTrue("both taken", () -> host.emitted.size() >= 2);
    assertThat(bodies(host)).as("in order, none lost").containsExactly("<json>", "after");
    assertThat(String.join("\n", host.logLines))
        .contains("was not taken: its JSON")
        .contains("The message waits at the broker and is offered again.");
    assertThat(broker.connects("value-not-now")).as("the connection stayed").isEqualTo(1);
  }

  @Test
  void neverWithACleanSessionItIsAcknowledgedAndDroppedAndTheNextOneTaken() throws Exception {
    start("value-never", false);
    publish("plant/a", records(200_000));
    publish("plant/a", "after");
    MqttNodesTest.awaitTrue("the next one taken", () -> !host.emitted.isEmpty());
    String log = String.join("\n", host.logLines);
    assertThat(log)
        .contains("on plant/a can never be taken and was dropped: its JSON")
        .contains(Refusal.EVER)
        .contains("It was acknowledged, so the broker does not send it again.")
        .contains(
              "With 'Payload as' set to 'text' it needs less memory, and is passed on as text if there is room.")
        .doesNotContain("The connection to the broker was closed");
    assertThat(bodies(host)).as("never the large one").containsExactly("after");
    assertThat(host.alarm)
        .as("the never alarm stays after a message is taken")
        .startsWith("See the node log for what to change: 1 message on plant/# can never be taken and was dropped");
    assertThat(broker.connects("value-never")).as("the connection stayed").isEqualTo(1);
  }

  @Test
  void neverWithAKeptSessionItIsAcknowledgedOnceAndNotSentAgain() throws Exception {
    start("value-never-kept", true);
    publish("plant/a", records(200_000));
    MqttNodesTest.awaitTrue(
        "said",
        () -> host.logLines.stream().anyMatch(l -> l.contains("on plant/a can never be taken and was dropped")));
    Thread.sleep(1_000); // sent again it would be said again, after a connect again
    assertThat(host.emitted).isEmpty();
    long said =
        host.logLines.stream().filter(l -> l.contains("on plant/a can never be taken and was dropped")).count();
    assertThat(said).as("said once: acknowledged, not sent again").isEqualTo(1);
    assertThat(broker.connects("value-never-kept")).as("the connection stayed").isEqualTo(1);
  }

  /**
   * Another node on the same connection took it already: acknowledged (not sent again to that
   * node), and dropped for this one in words, so nothing holds the line and nothing arrives twice.
   */
  @Test
  void neverForOneNodeWhenAnotherTookItIsDroppedForThisNodeAndAcknowledged() throws Exception {
    var takes = new Memory();
    takes.never = false;
    var first =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "auto", 0)) {
          @Override
          public NodeMemory memory() {
            return takes;
          }
        };
    first.services.put("b", new MqttBroker(broker.url(), "value-shared", null, null, null, null, false));
    var firstNode = new MqttIn();
    firstNode.start(first);
    MqttNodesTest.awaitTrue("subscribed", () -> broker.subscriptions().contains("value-shared: plant/#"));
    try {
      start("value-shared", false); // the second node, same service: the same connection
      publish("plant/a", records(200_000));
      MqttNodesTest.awaitTrue("the first took it", () -> first.emitted.size() == 1);
      MqttNodesTest.awaitTrue(
          "said on the second",
          () -> host.logLines.stream().anyMatch(l -> l.contains("on plant/a can never be taken and was dropped: its JSON")));
      assertThat(String.join("\n", host.logLines))
          .contains("It was acknowledged, so the broker does not send it again.");
      assertThat(host.emitted).isEmpty();
      Thread.sleep(500);
      assertThat(broker.connects("value-shared")).as("the connection stayed").isEqualTo(1);
      assertThat(first.emitted).as("not sent again").hasSize(1);
    } finally {
      firstNode.stop(first);
    }
  }
}
