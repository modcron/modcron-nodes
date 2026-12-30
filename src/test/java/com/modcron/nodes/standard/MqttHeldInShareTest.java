// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Overloaded;
import com.modcron.nodes.standard.MqttConnectNotReadTest.AtOnceBroker;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.function.DoubleSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * What a broker sends before the flow takes it is held while the server's connections share has
 * room, however many messages that is: the fault guarded here is a slow flow losing messages past
 * a fixed count or size. The broker is a stand-in that sends as many as the test says.
 */
class MqttHeldInShareTest {
  private static final int MESSAGES = 20;

  private AtOnceBroker broker;
  private TestHost<MqttIn.Config> host;
  private MqttIn node;
  private MqttNotReadLossTest.CountedShare share;
  private DoubleSupplier savedJitter;
  private long savedOwnWait;

  @BeforeEach
  void start() {
    savedJitter = MqttShared.jitter;
    savedOwnWait = MqttReadGate.ownRoomWaitMillis;
    MqttShared.unitMillis = 20;
    MqttShared.jitter = () -> 1.0;
    MqttReadGate.ownRoomWaitMillis = 100;
  }

  @AfterEach
  void stop() throws Exception {
    if (node != null) {
      node.stop(host);
    }
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    MqttReadGate.ownRoomWaitMillis = savedOwnWait;
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    if (broker != null) {
      broker.close();
    }
  }

  /** {@link #MESSAGES} messages in one write at the first connect, ids 1 to 20. */
  private static List<byte[]> burst(int bodyBytes) {
    var all = new ByteArrayOutputStream();
    try {
      for (int id = 1; id <= MESSAGES; id++) {
        all.writeBytes(AtOnceBroker.publish("plant/a", id, false, bodyBytes));
      }
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    return List.of(all.toByteArray());
  }

  /** The node started with a flow that takes nothing, on a share of this many bytes. */
  private void open(boolean kept, long shareBytes, int bodyBytes) throws Exception {
    share = new MqttNotReadLossTest.CountedShare(shareBytes);
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.sessionPresentAt = n -> kept;
    broker.script = n -> n == 1 || kept ? burst(bodyBytes) : List.of();
    host =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }
        };
    host.emitRefusal = new Overloaded(MqttNotReadLossTest.REASON);
    host.services.put("b", new MqttBroker(broker.url(), "held", null, null, null, null, kept));
    node = new MqttIn();
    node.start(host);
  }

  private void allHeldThenTaken(boolean kept, int bodyBytes) throws Exception {
    open(kept, 64L * 1024 * 1024, bodyBytes);
    MqttNodesTest.awaitTrue(
        "all held or some dropped",
        () ->
            node.refusedTotal.get() > 0
                || host.alarm != null && host.alarm.contains(MESSAGES + " held at the broker"));
    assertThat(node.refusedTotal.get()).as("dropped: " + host.logLines).isZero();
    assertThat(broker.pubacks).as("nothing acknowledged before the flow took it").isEmpty();
    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("all acknowledged", () -> broker.pubacks.size() == MESSAGES);
    assertThat(host.emitted).hasSize(MESSAGES);
    assertThat(broker.pubacks)
        .as("in order, on the first connection")
        .isEqualTo(IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> "1:" + i).toList());
    MqttNodesTest.awaitTrue("the share is given back", () -> share.used.get() == 0);
  }

  @Test
  void aKeptSessionHoldsMoreSmallMessagesThanTenUntilTheFlowTakesThem() throws Exception {
    allHeldThenTaken(true, 8);
  }

  @Test
  void aCleanSessionHoldsMoreSmallMessagesThanTenUntilTheFlowTakesThem() throws Exception {
    allHeldThenTaken(false, 8);
  }

  @Test
  void messagesOfMoreThanAMegabyteTogetherAreHeld() throws Exception {
    allHeldThenTaken(true, 100 * 1024);
  }

  /** The next message finds the room as soon as one is acknowledged, not only once it left the line. */
  @Test
  void theRoomOfAMessageIsGivenBackWithItsAcknowledgement() throws Exception {
    open(true, 64L * 1024 * 1024, 1000);
    MqttNodesTest.awaitTrue(
        "all held",
        () -> host.alarm != null && host.alarm.contains(MESSAGES + " held at the broker"));
    long all = share.used.get();
    long each = all / MESSAGES;
    assertThat(each).isEqualTo("plant/a".length() + 4 + 1000 + MqttReadGate.HELD_EXTRA_BYTES);
    var usedAfterAck = new java.util.concurrent.CopyOnWriteArrayList<Long>();
    MqttShared.afterAck = () -> usedAfterAck.add(share.used.get()); // still in the line
    try {
      host.emitRefusal = null;
      MqttNodesTest.awaitTrue("all acknowledged", () -> broker.pubacks.size() == MESSAGES);
      MqttNodesTest.awaitTrue("each seen", () -> usedAfterAck.size() == MESSAGES);
    } finally {
      MqttShared.afterAck = null;
    }
    assertThat(usedAfterAck)
        .isEqualTo(IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> all - i * each).toList());
  }

  /** The share full: closed unacknowledged and said, nothing acknowledged, nothing dropped. */
  @Test
  void aSmallMessageWithNoRoomOnAKeptSessionIsLeftWithTheBroker() throws Exception {
    open(true, 5 * 4096, 4000);
    MqttNodesTest.awaitTrue(
        "not read, or dropped",
        () -> node.notReadTotal.get() > 0 || node.refusedTotal.get() > 0);
    assertThat(node.refusedTotal.get()).as("dropped: " + host.logLines).isZero();
    MqttNodesTest.awaitTrue("connected again", () -> broker.levels.size() >= 2);
    assertThat(broker.pubacks).as("nothing acknowledged").isEmpty();
    assertThat(host.logLines).anyMatch(l -> l.contains("was not read"));
  }

  /** The share full on a clean session: the connection stays, those past the room are dropped. */
  @Test
  void aSmallMessageWithNoRoomOnACleanSessionIsDroppedAloneAndSaid() throws Exception {
    open(false, 15 * 4200, 4000);
    MqttNodesTest.awaitTrue(
        "all twenty held or dropped",
        () ->
            node.refusedTotal.get() > 0
                && share.used.get() > 0
                && broker.pubacks.size() == node.refusedTotal.get()
                && host.alarm != null
                && host.alarm.startsWith(node.refusedTotal.get() + " message"));
    Thread.sleep(200);
    int dropped = node.refusedTotal.get();
    assertThat(dropped).as("only those past the share's room, not all past ten").isBetween(1, 9);
    assertThat(broker.levels).as("one connection").hasSize(1);
    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("the held ones taken", () -> host.emitted.size() == MESSAGES - dropped);
  }

  /**
   * A QoS 2 message whose PUBREL comes only on the next connection of a kept session gave its room
   * back with the first one, and the MQTT client hands it over without asking for room again. With
   * the share full by then it is held all the same: acknowledged and dropped, it would be lost.
   */
  @Test
  void aQos2MessageReleasedOnTheNextConnectionIsKeptThoughTheShareIsFull() throws Exception {
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.pubrelAt = n -> n > 1;
    byte[] message = MqttReadGateTest.publish("plant/a", 2, 8);
    message[message.length - 8 - 2] = 0;
    message[message.length - 8 - 1] = 9; // packet id 9
    broker.script =
        n -> List.of(n == 1 ? message : n == 2 ? new byte[] {0x62, 0x02, 0x00, 0x09} : new byte[0]);
    host =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 2, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }
        };
    host.emitRefusal = new Overloaded(MqttNotReadLossTest.REASON);
    host.services.put("b", new MqttBroker(broker.url(), "held-q2", null, null, null, null, true));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue("received", () -> broker.pubrecs.contains("1:9"));
    broker.cut();
    MqttNodesTest.awaitTrue("its room given back", () -> share.used.get() == 0);
    share.used.set(share.capacity); // other connections hold it all
    MqttNodesTest.awaitTrue(
        "offered to the flow, or dropped",
        () ->
            node.refusedTotal.get() > 0
                || host.logLines.stream().anyMatch(l -> l.contains("A message was refused: ")));
    assertThat(node.refusedTotal.get()).as("dropped: " + host.logLines).isZero();
    assertThat(broker.pubcomps).as("not acknowledged before the flow took it").isEmpty();
    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("acknowledged once taken", () -> broker.pubcomps.contains("2:9"));
    assertThat(host.emitted).hasSize(1);
    share.used.set(0);
  }

  /**
   * QoS 2 messages take their room when they are read and are handed over at their PUBREL, which
   * comes behind the messages the broker sent meanwhile. With the share filled by them alone and a
   * flow that takes everything, reading goes on: waiting for that room could only end with the
   * connection closed, for the PUBRELs that free it could not be read.
   */
  @Test
  void qos2MessagesWaitingForTheirReleaseDoNotStopTheConnection() throws Exception {
    int messages = 10;
    openQos2Burst(messages, 1000, 4 * 1900);
    MqttNodesTest.awaitTrue(
        "all taken, or closed", () -> host.emitted.size() == messages || broker.levels.size() > 1);
    assertThat(broker.levels).as("one connection: " + host.logLines).hasSize(1);
    MqttNodesTest.awaitTrue("all acknowledged", () -> broker.pubcomps.size() == messages);
    assertThat(host.emitted).hasSize(messages);
    MqttNodesTest.awaitTrue("the share is given back", () -> share.used.get() == 0);
  }

  /** What is read without room is bounded: past the client's own place in the share, not read. */
  @Test
  void qos2MessagesReadWithoutRoomAreAtMostWhatTheClientItselfHolds() throws Exception {
    int each = 2 + "plant/a".length() + 2 + 4000 + (int) MqttReadGate.HELD_EXTRA_BYTES;
    openQos2Burst(20, 4000, each); // room for one
    MqttNodesTest.awaitTrue(
        "closed for one not read, or all read",
        () -> broker.levels.size() > 1 || broker.pubrecs.size() == 20);
    assertThat(node.notReadTotal.get()).as("not read: " + host.logLines).isPositive();
    assertThat(broker.pubrecs.stream().filter(p -> p.startsWith("1:")).count())
        .isLessThanOrEqualTo(1 + MqttShared.CLIENT_BYTES / each);
  }

  /**
   * While a message waits for the flow, a small QoS 2 message behind it is not read without room:
   * the flow gives that room back, and what would be read meanwhile has no bound in the share.
   */
  @Test
  void aQos2MessageBehindOneTheFlowHasNotTakenIsNotReadWithoutRoom() throws Exception {
    long each = "plant/a".length() + 4 + 1000 + MqttReadGate.HELD_EXTRA_BYTES;
    share = new MqttNotReadLossTest.CountedShare(2 * each); // for the first two
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.pubrelAt = n -> false;
    broker.laterGate = new java.util.concurrent.CountDownLatch(1);
    var behind = new ByteArrayOutputStream();
    behind.writeBytes(qos2(2, 1000));
    behind.writeBytes(qos2(3, 1000));
    broker.script =
        n -> n == 1 ? List.of(qos1(1000), behind.toByteArray()) : List.of();
    host =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 2, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }
        };
    host.emitRefusal = new Overloaded(MqttNotReadLossTest.REASON);
    host.services.put("b", new MqttBroker(broker.url(), "held-line", null, null, null, null, true));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue(
        "the first waits for the flow",
        () -> host.alarm != null && host.alarm.contains("1 held at the broker"));
    broker.laterGate.countDown();
    MqttNodesTest.awaitTrue(
        "the third not read, or read",
        () -> node.notReadTotal.get() > 0 || broker.pubrecs.contains("1:3"));
    assertThat(broker.pubrecs).as("read without room").doesNotContain("1:3");
    assertThat(node.notReadTotal.get()).isPositive();
  }

  private static byte[] qos1(int bodyBytes) {
    try {
      return AtOnceBroker.publish("plant/a", 1, false, bodyBytes);
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  private static byte[] qos2(int id, int bodyBytes) throws IOException {
    byte[] m = MqttReadGateTest.publish("plant/a", 2, bodyBytes);
    m[m.length - bodyBytes - 2] = 0;
    m[m.length - bodyBytes - 1] = (byte) id;
    return m;
  }

  /** The node started; the broker sends this many QoS 2 messages in one write, before any PUBREL. */
  private void openQos2Burst(int messages, int bodyBytes, long shareBytes) throws Exception {
    MqttReadGate.ownRoomWaitMillis = 2_000;
    share = new MqttNotReadLossTest.CountedShare(shareBytes);
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    var all = new ByteArrayOutputStream();
    for (int id = 1; id <= messages; id++) {
      all.writeBytes(qos2(id, bodyBytes));
    }
    broker.script = n -> n == 1 ? List.of(all.toByteArray()) : List.of();
    host =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 2, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }
        };
    host.services.put("b", new MqttBroker(broker.url(), "held-rel", null, null, null, null, true));
    node = new MqttIn();
    node.start(host);
  }
}
