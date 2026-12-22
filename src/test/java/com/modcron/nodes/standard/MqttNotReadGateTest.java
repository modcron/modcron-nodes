// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.io.ByteArrayInputStream;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The read gate's side of a message not read: when it waits for room its own connection holds
 * (and for how long), what it says (the advice follows why there was no room), and that the
 * acknowledgements already queued are let out before the connection ends.
 */
class MqttNotReadGateTest {
  long savedWait;
  int savedKeepAlive;

  @BeforeEach
  void save() {
    savedWait = MqttReadGate.ownRoomWaitMillis;
    savedKeepAlive = MqttShared.keepAliveSeconds;
  }

  @AfterEach
  void restore() {
    MqttReadGate.ownRoomWaitMillis = savedWait;
    MqttShared.keepAliveSeconds = savedKeepAlive;
  }

  /** A place in the share that never has room. */
  static final MqttReadGateTest.Place FULL = new MqttReadGateTest.Place(0);

  /** Reads one QoS 1 message of 100 KB through the gate; returns the NotRead and how long it took. */
  static Object[] notRead(MqttReadGate gate) throws Exception {
    byte[] wire = MqttReadGateTest.publish("plant/a", 1, 100_000);
    long began = System.nanoTime();
    try {
      MqttReadGateTest.readPacket(gate.watch(new ByteArrayInputStream(wire)));
    } catch (MqttReadGate.NotRead n) {
      return new Object[] {n, (System.nanoTime() - began) / 1_000_000};
    }
    throw new AssertionError("read");
  }

  /** The acknowledgements queued are let out once, before the NotRead leaves the gate. */
  @Test
  void theQueuedAcknowledgementsAreLetOutOnceBeforeTheConnectionEnds() throws Exception {
    MqttReadGate gate = new MqttReadGate(() -> FULL);
    var calls = new AtomicInteger();
    var thrownYet = new java.util.concurrent.atomic.AtomicBoolean();
    gate.beforeNotRead =
        () -> {
          assertThat(thrownYet.get()).as("before the NotRead leaves").isFalse();
          calls.incrementAndGet();
        };
    assertThatThrownBy(
            () -> {
              try {
                MqttReadGateTest.readPacket(
                    gate.watch(
                        new ByteArrayInputStream(
                            MqttReadGateTest.publish("plant/a", 1, 100_000))));
              } finally {
                thrownYet.set(true);
              }
            })
        .isInstanceOf(MqttReadGate.NotRead.class);
    assertThat(calls.get()).isEqualTo(1);
  }

  /** Others hold the room (its own connection holds none): no wait, not said, the advice unknown. */
  @Test
  void noWaitWhenItsOwnConnectionHoldsNoRoom() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 5_000;
    MqttReadGate gate = new MqttReadGate(() -> FULL);
    gate.ownHeld = () -> 0;
    var told = new AtomicInteger();
    gate.waitsForOwnRoom = (bytes, wait) -> told.incrementAndGet();
    Object[] r = notRead(gate);
    assertThat((long) r[1]).as("no wait").isLessThan(500);
    assertThat(told.get()).as("not said").isZero();
    assertThat(((MqttReadGate.NotRead) r[0]).words)
        .contains("it is read once there is room")
        .doesNotContain(MqttReadGate.NOT_READ_HELD_WORDS);
  }

  /** The wait ends as soon as its own connection's messages hold nothing any more. */
  @Test
  void theWaitEndsWhenItsOwnMessagesHoldNoMoreRoom() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 10_000;
    MqttShared.keepAliveSeconds = 60;
    MqttReadGate gate = new MqttReadGate(() -> FULL);
    var own = new AtomicLong(1_000);
    gate.ownHeld = own::get;
    new Thread(
            () -> {
              try {
                Thread.sleep(200);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              own.set(0);
            })
        .start();
    Object[] r = notRead(gate);
    assertThat((long) r[1]).as("stops when its own room is gone").isBetween(150L, 2_000L);
    assertThat(((MqttReadGate.NotRead) r[0]).words).contains(MqttReadGate.NOT_READ_HELD_WORDS);
  }

  /** The wait is the shorter of its own bound and half the keepalive. */
  @Test
  void theWaitIsTheShorterOfItsBoundAndHalfTheKeepalive() throws Exception {
    MqttReadGate gate = new MqttReadGate(() -> FULL);
    gate.ownHeld = () -> 1_000; // held for ever
    MqttReadGate.ownRoomWaitMillis = 10_000;
    MqttShared.keepAliveSeconds = 2;
    Object[] r = notRead(gate);
    assertThat((long) r[1]).as("half a 2 s keepalive").isBetween(800L, 2_000L);

    MqttReadGate.ownRoomWaitMillis = 300;
    MqttShared.keepAliveSeconds = 60;
    r = notRead(gate);
    assertThat((long) r[1]).as("its own 300 ms bound").isBetween(250L, 2_000L);
  }

  /** After its own-room wait ran out the advice is the held one, and it does not carry over. */
  @Test
  void theHeldAdviceFollowsAWaitAndDoesNotCarryOverToTheNextMessage() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 100;
    MqttReadGate gate = new MqttReadGate(() -> FULL);
    var own = new AtomicLong(1_000);
    gate.ownHeld = own::get;
    Object[] r = notRead(gate);
    assertThat(((MqttReadGate.NotRead) r[0]).words).contains(MqttReadGate.NOT_READ_HELD_WORDS);
    assertThat(((MqttReadGate.NotRead) r[0]).getMessage()).contains("no room on this server now");

    own.set(0);
    r = notRead(gate);
    assertThat(((MqttReadGate.NotRead) r[0]).words)
        .doesNotContain(MqttReadGate.NOT_READ_HELD_WORDS)
        .contains("it is read once there is room");
  }

  /** Working memory that refuses in the words given. */
  static NodeMemory refusing(String words) {
    return new NodeMemory() {
      @Override
      public MemoryLease reserve(long bytes) {
        throw new Overloaded(words);
      }

      @Override
      public MemoryLease reserve(long bytes, java.time.Duration wait) {
        return reserve(bytes);
      }
    };
  }

  /** A QoS 0 message: the server's never gets the session advice, its now does not. */
  @Test
  void aQos0MessageGetsTheAdviceOfWhatTheServerSays() throws Exception {
    byte[] wire = MqttReadGateTest.publish("plant/a", 0, 100_000);
    NodeMemory never =
        refusing("'q' asked for 200000 bytes: more than this server " + Refusal.EVER + ".");
    MqttReadGate g1 = new MqttReadGate(() -> null, () -> never, length -> 2 * length);
    assertThatThrownBy(() -> MqttReadGateTest.readPacket(g1.watch(new ByteArrayInputStream(wire))))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            n -> assertThat(n.words).contains(MqttReadGate.NOT_READ_NEVER_WORDS));

    NodeMemory now = refusing("other nodes hold the server's working memory now.");
    MqttReadGate g2 = new MqttReadGate(() -> null, () -> now, length -> 2 * length);
    assertThatThrownBy(() -> MqttReadGateTest.readPacket(g2.watch(new ByteArrayInputStream(wire))))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            n ->
                assertThat(n.words)
                    .contains("At QoS 0 the broker does not send it again.")
                    .doesNotContain(MqttReadGate.NOT_READ_NEVER_WORDS));
  }
}
