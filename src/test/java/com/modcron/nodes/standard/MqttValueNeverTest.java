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
 * ("never") is handled as a message too large to read: the connection ends before it is
 * acknowledged, with the same words and ways out, so it cannot hold the line for ever. A real broker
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
  void neverWithACleanSessionTheConnectionEndsUnacknowledgedInTheWordsOfAMessageNotRead()
      throws Exception {
    start("value-never", false);
    publish("plant/a", records(200_000));
    MqttNodesTest.awaitTrue("connected again", () -> broker.connects("value-never") >= 2);
    MqttNodesTest.awaitTrue("said", () -> host.alarm != null);
    String log = String.join("\n", host.logLines);
    assertThat(log)
        .contains("on plant/a was not taken: its JSON")
        .contains(Refusal.EVER)
        .contains("The connection to the broker was closed before the message was acknowledged")
        .contains("'Keep messages while away'")
        .contains("With 'Payload as' set to 'text' it is passed on as text.");
    assertThat(host.alarm).contains("on plant/a was not taken: its JSON");
    assertThat(host.emitted).as("never built").isEmpty();

    // published again until taken: with a clean session the subscription is made again after the
    // connect, and a message published before that is for no one
    long end = System.nanoTime() + 20_000_000_000L;
    while (host.emitted.isEmpty() && System.nanoTime() < end) {
      publish("plant/a", "after");
      Thread.sleep(300);
    }
    assertThat(host.emitted).as("the next message is taken").isNotEmpty();
    assertThat(bodies(host)).as("never the large one").allMatch("after"::equals);
    MqttNodesTest.awaitTrue("the alarm ends once a message is taken", () -> host.alarm == null);
  }

  @Test
  void neverWithAKeptSessionItIsSentAgainAtEveryConnectionAndSaidOnce() throws Exception {
    start("value-never-kept", true);
    publish("plant/a", records(200_000));
    MqttNodesTest.awaitTrue("sent again", () -> broker.connects("value-never-kept") >= 3);
    assertThat(host.emitted).isEmpty();
    long said =
        host.logLines.stream().filter(l -> l.contains("on plant/a was not taken: its JSON")).count();
    assertThat(said).as("said once per episode, not at every connection").isEqualTo(1);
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
          () -> host.logLines.stream().anyMatch(l -> l.contains("was dropped for this node: its JSON")));
      assertThat(String.join("\n", host.logLines))
          .contains("Other nodes on this connection took it, so it was acknowledged.");
      assertThat(host.emitted).isEmpty();
      Thread.sleep(500);
      assertThat(broker.connects("value-shared")).as("the connection stayed").isEqualTo(1);
      assertThat(first.emitted).as("not sent again").hasSize(1);
    } finally {
      firstNode.stop(first);
    }
  }
}
