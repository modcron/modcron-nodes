// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.function.DoubleSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A message this server can never take (more working memory than it can ever give the node) is
 * acknowledged and dropped, said in a node error line and the alarm that stays: it is not closed
 * unacknowledged, so a broker keeping the session does not send it again at every connection, and
 * the messages behind it are taken on the same connection. A broker stand-in ({@link
 * MqttConnectNotReadTest.AtOnceBroker}, scripted); the flow is the test host.
 */
class MqttNeverAcknowledgedTest {

  /**
   * A refusal that says "never" as a newer engine's does. The constructor that says it is newer than
   * the Node API this plugin declares, so the tests would not compile on that one.
   */
  public static final class Never extends Overloaded {
    Never(String message, String fact, String advice) {
      super(message, fact, advice);
    }

    public boolean never() {
      return true;
    }
  }

  /** Working memory that can never give {@code limit} bytes or more (as the engine says). */
  static final class NeverPast implements NodeMemory {
    final long limit;

    NeverPast(long limit) {
      this.limit = limit;
    }

    @Override
    public MemoryLease reserve(long bytes) throws Overloaded {
      if (bytes >= limit) {
        throw new Never(
            "more than this server can ever give a node",
            "it needs " + Sizes.words(bytes) + ", the most this server can ever give is less",
            "send a smaller message");
      }
      return new MemoryLease() {
        long held = bytes;

        @Override
        public long bytes() {
          return held;
        }

        @Override
        public void grow(long more) throws Overloaded {
          if (held + more >= limit) {
            throw new Never("never", "more than ever", "smaller");
          }
          held += more;
        }

        @Override
        public Attachment attachment(String name, String contentType, byte[] b) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
          held = 0;
        }
      };
    }

    @Override
    public MemoryLease reserve(long bytes, java.time.Duration wait) throws Overloaded {
      return reserve(bytes);
    }
  }

  DoubleSupplier savedJitter;
  MqttConnectNotReadTest.AtOnceBroker broker;
  MqttIn node;
  TestHost<MqttIn.Config> host;

  @BeforeEach
  void start() {
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 200;
    MqttShared.jitter = () -> 1.0;
  }

  @AfterEach
  void stop() throws Exception {
    if (node != null) {
      node.stop(host);
    }
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    MqttShared.afterAck = null;
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    if (broker != null) {
      broker.close();
    }
  }

  /** A JSON array of about {@code bytes} bytes: made into a value, it needs working memory. */
  static byte[] json(int bytes) {
    StringBuilder b = new StringBuilder(bytes + 8).append('[');
    while (b.length() < bytes) {
      b.append("1,");
    }
    return b.append("1]").toString().getBytes(StandardCharsets.UTF_8);
  }

  /** A PUBLISH at {@code qos} (1 or 2) with packet id {@code id} and this body. */
  static byte[] publish(String topic, int qos, int id, byte[] body) {
    ByteArrayOutputStream v = new ByteArrayOutputStream();
    byte[] t = topic.getBytes(StandardCharsets.UTF_8);
    v.write(t.length >> 8);
    v.write(t.length & 255);
    v.writeBytes(t);
    if (qos > 0) {
      v.write(id >> 8);
      v.write(id & 255);
    }
    v.writeBytes(body);
    return MqttReadGateTest.packet(0x30 | (qos << 1), v.toByteArray());
  }

  private TestHost<MqttIn.Config> hostWith(int qos, NodeMemory memory) {
    return hostWith(qos, memory, new MqttNotReadLossTest.CountedShare(4L << 20), true);
  }

  private TestHost<MqttIn.Config> hostWith(
      int qos, NodeMemory memory, MqttNotReadLossTest.CountedShare share, boolean kept) {
    TestHost<MqttIn.Config> h =
        new TestHost<>(new MqttIn.Config("b", "plant/#", qos, "json", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }

          @Override
          public NodeMemory memory() {
            return memory;
          }
        };
    h.services.put("b", new MqttBroker(broker.url(), "never-acked", null, null, null, null, kept));
    return h;
  }

  private static boolean waitFor(java.util.function.BooleanSupplier condition, long millis)
      throws InterruptedException {
    long end = System.currentTimeMillis() + millis;
    while (!condition.getAsBoolean()) {
      if (System.currentTimeMillis() > end) {
        return false;
      }
      Thread.sleep(10);
    }
    return true;
  }

  private String seen() {
    return "taken " + host.emitted.size() + ", levels " + broker.levels + ", pubacks "
        + broker.pubacks + ", pubcomps " + broker.pubcomps + ", alarm " + host.alarm + ", log "
        + host.logLines;
  }

  static final String NEVER_ALARM = "See the node log for what to change: 1 message on plant/# can never be taken and was dropped";

  /**
   * QoS 1 with a kept session: a JSON message too large ever to be made into a value, then a small
   * one. The large one is acknowledged and dropped (node error, the alarm that stays), the small
   * one is taken, on one connection.
   */
  @Test
  void aQos1MessageThatCanNeverBeMadeIsAcknowledgedAndDroppedAndTheNextOneTaken() throws Exception {
    broker =
        new MqttConnectNotReadTest.AtOnceBroker(8, MqttConnectNotReadTest.AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> List.of(publish("plant/big", 1, 7, json(200_000)), publish("plant/s", 1, 8, json(16)));
    host = hostWith(1, new NeverPast(100_000));
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubacks.contains("1:8"), 10_000);
    Thread.sleep(3_000); // a connect again would come now
    assertThat(broker.pubacks).as("both acknowledged on the first connection: " + seen())
        .contains("1:7", "1:8");
    assertThat(broker.levels).as("one connection: " + seen()).hasSize(1);
    assertThat(host.emitted).as("the small one taken: " + seen()).hasSize(1);
    assertThat(host.alarm).as("the never alarm stands: " + seen()).startsWith(NEVER_ALARM);
    assertThat(host.logLines)
        .as("one node error line: " + seen())
        .anyMatch(l -> l.startsWith("error: ") && l.contains("plant/big") && l.contains("can never be taken and was dropped"));
  }

  /** As above at QoS 2: completed through PUBREC, PUBREL and PUBCOMP, on one connection. */
  @Test
  void aQos2MessageThatCanNeverBeMadeIsCompletedAndDroppedAndTheNextOneTaken() throws Exception {
    broker =
        new MqttConnectNotReadTest.AtOnceBroker(8, MqttConnectNotReadTest.AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> List.of(publish("plant/big", 2, 9, json(200_000)), publish("plant/s", 2, 10, json(16)));
    host = hostWith(2, new NeverPast(100_000));
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubcomps.contains("1:10"), 10_000);
    Thread.sleep(3_000);
    assertThat(broker.pubcomps).as("both completed on the first connection: " + seen())
        .contains("1:9", "1:10");
    assertThat(broker.levels).as("one connection: " + seen()).hasSize(1);
    assertThat(host.emitted).as("the small one taken: " + seen()).hasSize(1);
    assertThat(host.alarm).as("the never alarm stands: " + seen()).startsWith(NEVER_ALARM);
  }

  /**
   * A message larger than the connections memory can ever give the connection, then a small one:
   * the large one is not read into memory, is acknowledged once and dropped (node error, the alarm
   * that stays), and the small one is taken on the same connection. Closed unacknowledged instead,
   * a kept session's broker sends it again at every connection and the small one never comes.
   */
  @ParameterizedTest(name = "QoS {0}, kept session {1}")
  @CsvSource({"1, true", "2, true", "1, false", "2, false"})
  void aMessageLargerThanTheConnectionsMemoryIsAcknowledgedAndDroppedAndTheNextOneTaken(
      int qos, boolean kept) throws Exception {
    broker =
        new MqttConnectNotReadTest.AtOnceBroker(8, MqttConnectNotReadTest.AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n ->
            List.of(
                publish("plant/big", qos, 7, new byte[400_000]), publish("plant/s", qos, 8, json(16)));
    var share = new MqttNotReadLossTest.CountedShare(300_000, 300_000);
    host = hostWith(qos, new NeverPast(100L << 20), share, kept);
    node = new MqttIn();
    node.start(host);
    List<String> acks = qos == 1 ? broker.pubacks : broker.pubcomps;
    waitFor(() -> acks.contains("1:8"), 10_000);
    Thread.sleep(1_000); // a connect again would come now (its wait is 200 ms)
    assertThat(acks).as("each acknowledged once, on the first connection: " + seen())
        .containsExactlyInAnyOrder("1:7", "1:8");
    assertThat(broker.levels).as("one connection: " + seen()).hasSize(1);
    assertThat(host.emitted.size()).as("the small one taken: " + seen()).isEqualTo(1);
    assertThat(host.alarm).as("the never alarm stands: " + seen()).startsWith(NEVER_ALARM);
    assertThat(host.logLines)
        .as("one node error line: " + seen())
        .filteredOn(l -> l.startsWith("error: "))
        .singleElement()
        .satisfies(
            l ->
                assertThat(l)
                    .contains("plant/big")
                    .contains("can never be taken and was dropped")
                    .contains("modcron.connections.memory")
                    .contains("It was acknowledged, so the broker does not send it again."));
  }

  /**
   * The PUBREL of a message dropped as above comes for one the node does not have: it was said as
   * dropped, and is not said a second time as unknown.
   */
  @Test
  void aQos2MessageDroppedAsTooLargeIsNotSaidAsUnknownAtItsPubrel(
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path serverFolder) throws Exception {
    MqttShared.unitMillis = 20; // unknown ones are counted for 5 of these
    broker =
        new MqttConnectNotReadTest.AtOnceBroker(8, MqttConnectNotReadTest.AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n ->
            List.of(
                publish("plant/big", 2, 7, new byte[400_000]), publish("plant/s", 2, 8, json(16)));
    host =
        hostWith(2, new NeverPast(100L << 20), new MqttNotReadLossTest.CountedShare(300_000, 300_000), true);
    host.serverPluginData = serverFolder; // else no message is kept on disk, and none is looked for
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> broker.pubcomps.contains("1:7"), 10_000)).as(seen()).isTrue();
    assertThat(waitFor(() -> broker.pubcomps.contains("1:8"), 10_000)).as(seen()).isTrue();
    Thread.sleep(500);
    assertThat(host.logLines).as(seen()).noneMatch(l -> l.contains("The broker finished sending"));
  }

  /**
   * At QoS 1 a message dropped as above gets no PUBREL: one that comes for its packet id is for
   * another message, which nobody here has, and that is said.
   */
  @Test
  void aPubrelForThePacketIdOfAQos1MessageDroppedAsTooLargeIsSaidAsUnknown(
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path serverFolder) throws Exception {
    MqttShared.unitMillis = 20;
    broker =
        new MqttConnectNotReadTest.AtOnceBroker(8, MqttConnectNotReadTest.AtOnceBroker.Order.SCRIPTED);
    byte[] pubrel = {0x62, 2, 0, 7};
    broker.script = n -> List.of(publish("plant/big", 1, 7, new byte[400_000]), pubrel);
    host =
        hostWith(1, new NeverPast(100L << 20), new MqttNotReadLossTest.CountedShare(300_000, 300_000), true);
    host.serverPluginData = serverFolder;
    node = new MqttIn();
    node.start(host);
    assertThat(
            waitFor(
                () ->
                    host.logLines.stream()
                        .anyMatch(l -> l.contains("The broker finished sending a QoS 2 message")),
                10_000))
        .as(seen())
        .isTrue();
  }

  /**
   * A broker that sends such a message before it answers the connect (MQTT does not allow it): no
   * acknowledgement can be sent yet, so none is claimed and the connection is closed, in words, as
   * for a message with no room. One queued then would leave a connection that sends nothing.
   */
  @Test
  void aMessageTooLargeSentBeforeTheConnectIsAnsweredClosesTheConnectionInWords() throws Exception {
    broker =
        new MqttConnectNotReadTest.AtOnceBroker(
            400_000, MqttConnectNotReadTest.AtOnceBroker.Order.KEPT_THEN_CONNACK);
    host =
        hostWith(1, new NeverPast(100L << 20), new MqttNotReadLossTest.CountedShare(300_000, 300_000), true);
    MqttShared.unitMillis = 50;
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> broker.levels.size() >= 3, 10_000)).as("connects again: " + seen()).isTrue();
    assertThat(broker.pubacks).as(seen()).isEmpty();
    assertThat(host.logLines).as("not said as acknowledged: " + seen()).noneMatch(l -> l.contains("It was acknowledged"));
    assertThat(host.logLines)
        .as("said once: " + seen())
        .filteredOn(l -> l.contains("was not read"))
        .hasSize(1);
  }

  /**
   * The packet id of a message dropped as above is free again, and nothing remembered of an earlier
   * message with it may meet the next one: the broker's next message with that id, sent again (dup)
   * as its first copy was lost, would be acknowledged as taken and never handed over. {@code
   * onThisConnection}: the earlier message was taken and acknowledged on this connection; else it
   * was taken on one before and could not be acknowledged.
   */
  @ParameterizedTest(name = "the earlier message on this connection {0}")
  @ValueSource(booleans = {true, false})
  void theNextMessageWithThePacketIdOfOneDroppedIsHandedOver(boolean onThisConnection)
      throws Exception {
    broker =
        new MqttConnectNotReadTest.AtOnceBroker(8, MqttConnectNotReadTest.AtOnceBroker.Order.SCRIPTED);
    int first = onThisConnection ? 7 : 6;
    byte[] next = publish("plant/next", 1, 7, json(16));
    next[0] |= 0x08; // dup
    broker.script =
        n ->
            n == 1
                ? List.of(
                    publish("plant/s", 1, first, json(16)),
                    publish("plant/big", 1, 7, new byte[400_000]),
                    next)
                : List.of();
    broker.laterGate = new java.util.concurrent.CountDownLatch(1);
    // the stand-in reads acknowledgements only once it has written all: the node says it queued one
    var acknowledged = new java.util.concurrent.CountDownLatch(1);
    MqttShared.afterAck = acknowledged::countDown;
    host =
        hostWith(1, new NeverPast(100L << 20), new MqttNotReadLossTest.CountedShare(300_000, 300_000), true);
    node = new MqttIn();
    node.start(host);
    assertThat(acknowledged.await(10, java.util.concurrent.TimeUnit.SECONDS))
        .as("the first one taken: " + seen())
        .isTrue();
    if (!onThisConnection) {
      Object c = MqttConnectNotReadTest.onlyConnection();
      synchronized (MqttConnectNotReadTest.field(c, "arrivals")) {
        @SuppressWarnings("unchecked")
        var taken = (java.util.Set<Integer>) MqttConnectNotReadTest.field(c, "takenNotAcked");
        taken.add(7);
      }
    }
    broker.laterGate.countDown();
    waitFor(() -> broker.pubacks.size() >= 3, 10_000);
    assertThat(broker.pubacks).as("each acknowledged: " + seen()).containsExactly("1:" + first, "1:7", "1:7");
    waitFor(() -> host.emitted.size() >= 2, 10_000);
    assertThat(host.emitted.size()).as("the first and the next handed over: " + seen()).isEqualTo(2);
  }

  /**
   * QoS 0: a message too large for the working memory this server can ever give is dropped with
   * the never alarm; the connection is not closed for it, and the next message is taken.
   */
  @Test
  void aQos0MessageThatCanNeverBeReadIsDroppedAndTheConnectionStays() throws Exception {
    broker =
        new MqttConnectNotReadTest.AtOnceBroker(8, MqttConnectNotReadTest.AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> List.of(publish("plant/big", 0, 0, json(200_000)), publish("plant/s", 0, 0, json(16)));
    host = hostWith(0, new NeverPast(100_000));
    node = new MqttIn();
    node.start(host);
    waitFor(() -> host.emitted.size() >= 1, 10_000);
    Thread.sleep(3_000);
    assertThat(broker.levels).as("one connection: " + seen()).hasSize(1);
    assertThat(host.emitted).as("the small one taken, once: " + seen()).hasSize(1);
    assertThat(host.alarm).as("the never alarm stands: " + seen()).startsWith(NEVER_ALARM);
  }

  /** A drop after a never drop is said too, after the never part: the never alarm stays first. */
  @Test
  void aDropAfterANeverDropIsSaidAfterTheNeverPart() throws Exception {
    broker =
        new MqttConnectNotReadTest.AtOnceBroker(8, MqttConnectNotReadTest.AtOnceBroker.Order.SCRIPTED);
    host = hostWith(1, NodeMemory.UNCOUNTED);
    node = new MqttIn();
    node.start(host);
    host.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    assertThat(
            node.receive(
                host,
                null,
                new MqttShared.Incoming(
                    "plant/a", "{\"t\":1}".getBytes(StandardCharsets.UTF_8), 1, false, false)))
        .isEqualTo(MqttShared.Delivery.DROPPED);
    host.emitRefusal = null;
    node.overflowed(host, "plant/a");
    assertThat(host.alarm)
        .as("the never part first, then the drop: " + host.alarm)
        .startsWith(NEVER_ALARM)
        .contains("connections memory had no room")
        .hasSizeLessThanOrEqualTo(200);
  }

}
