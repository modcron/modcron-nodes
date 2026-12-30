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
    MqttReadGate.ownRoomWaitMillis = 120_000;
    MqttShared.keepAliveSeconds = 240; // the wait is at most half of it
    MqttReadGate gate = new MqttReadGate(() -> FULL);
    gate.ownHeld = () -> 0;
    var told = new AtomicInteger();
    gate.waitsForOwnRoom = (bytes, wait) -> told.incrementAndGet();
    Object[] r = notRead(gate);
    assertThat((long) r[1]).as("no wait").isLessThan(30_000);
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

  /**
   * Its own connection's message is taken while the waiting one looks: the room comes back at the
   * same moment its own room is no longer held (the flow took it and gave it back). It is read in
   * that room, not refused because its own connection holds none any more.
   */
  @Test
  void theRoomGivenBackAsItsOwnMessageIsTakenIsUsed() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 10_000;
    MqttShared.keepAliveSeconds = 60;
    var place = new MqttReadGateTest.Place(1 << 20);
    place.held.set(1 << 20); // full: its own message holds the room
    MqttReadGate gate = new MqttReadGate(() -> place);
    var calls = new AtomicInteger();
    gate.ownHeld =
        () -> {
          if (calls.incrementAndGet() == 1) {
            return 200_000; // its own message holds room: it waits
          }
          place.held.set(0); // taken by the flow: its room given back, its own hold gone
          return 0;
        };
    byte[] wire = MqttReadGateTest.publish("plant/a", 1, 100_000);
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(
            () -> MqttReadGateTest.readPacket(gate.watch(new ByteArrayInputStream(wire))));
    assertThat(failed).as("read in the room given back, not refused").isNull();
    assertThat(place.held.get()).as("its room taken").isGreaterThan(0);
  }

  /**
   * A message its own connection read before is handed over without becoming a held arrival (no
   * node wanted it), and giving its room back takes a while (300 ms here). The waiting message
   * sees that room as its own until it is back, so it is read in it, not refused in between.
   */
  @Test
  void aRoomBeingGivenBackByTheGateIsSeenUntilItIsBack() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 10_000;
    MqttShared.keepAliveSeconds = 60;
    var place =
        new MqttReadGateTest.Place(150_000) {
          @Override
          public void give(long bytes) {
            try {
              Thread.sleep(300); // a give-back that takes a while
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            super.give(bytes);
          }
        };
    MqttReadGate gate = new MqttReadGate(() -> place);
    gate.ownHeld = () -> 0; // no held arrivals: only what the gate holds
    var wire = new java.io.ByteArrayOutputStream();
    wire.writeBytes(MqttReadGateTest.publish("plant/a", 1, 100_000));
    wire.writeBytes(MqttReadGateTest.publish("plant/b", 1, 100_000));
    java.io.InputStream watched = gate.watch(new ByteArrayInputStream(wire.toByteArray()));
    MqttReadGateTest.readPacket(watched);
    Object first = new Object();
    gate.decoded(first); // held by the gate until handed over
    new Thread(
            () -> {
              try {
                Thread.sleep(200); // the second waits for its own room meanwhile
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              gate.handedOver(first);
            })
        .start();
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(() -> MqttReadGateTest.readPacket(watched));
    assertThat(failed).as("read in the room given back, not refused").isNull();
  }

  /**
   * As above, with the connection ending instead: what every message not yet handed over held is
   * given back under the same lock, so the waiting message sees that room held until it is back,
   * and is read in it, not refused in between.
   */
  @Test
  void aRoomBeingGivenBackAtTheEndOfTheConnectionIsSeenUntilItIsBack() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 10_000;
    MqttShared.keepAliveSeconds = 60;
    var place =
        new MqttReadGateTest.Place(150_000) {
          @Override
          public void give(long bytes) {
            try {
              Thread.sleep(300); // a give-back that takes a while
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            super.give(bytes);
          }
        };
    MqttReadGate gate = new MqttReadGate(() -> place);
    gate.ownHeld = () -> 0; // no held arrivals: only what the gate holds
    var wire = new java.io.ByteArrayOutputStream();
    wire.writeBytes(MqttReadGateTest.publish("plant/a", 1, 100_000));
    wire.writeBytes(MqttReadGateTest.publish("plant/b", 1, 100_000));
    java.io.InputStream watched = gate.watch(new ByteArrayInputStream(wire.toByteArray()));
    MqttReadGateTest.readPacket(watched);
    gate.decoded(new Object()); // held by the gate until handed over
    new Thread(
            () -> {
              try {
                Thread.sleep(200); // the second waits for its own room meanwhile
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              gate.clear();
            })
        .start();
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(() -> MqttReadGateTest.readPacket(watched));
    assertThat(failed).as("read in the room given back, not refused").isNull();
  }

  /**
   * A message read before passes from the gate to the connection's held arrivals (as the client
   * hands it to the node) while the next one, with no room in the share, looks at its own room:
   * here the passing happens right after its look at the arrivals. It is seen in one of the two at
   * every moment, so the next one waits for its own room and is read once the first is taken; it
   * is not refused at once as if its own connection held none.
   */
  @Test
  void aRoomPassingFromTheGateToTheArrivalsIsSeenAsOwnRoomThroughout() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 10_000;
    MqttShared.keepAliveSeconds = 60;
    var place = new MqttReadGateTest.Place(150_000);
    MqttReadGate gate = new MqttReadGate(() -> place);
    var wire = new java.io.ByteArrayOutputStream();
    wire.writeBytes(MqttReadGateTest.publish("plant/a", 1, 100_000));
    wire.writeBytes(MqttReadGateTest.publish("plant/b", 1, 100_000));
    java.io.InputStream watched = gate.watch(new ByteArrayInputStream(wire.toByteArray()));
    MqttReadGateTest.readPacket(watched);
    Object first = new Object();
    gate.decoded(first); // held by the gate until it passes to the arrivals
    var arrivals = new AtomicLong(); // what the held arrivals hold
    var looks = new AtomicInteger();
    gate.ownHeld =
        () -> {
          long now = arrivals.get();
          if (looks.incrementAndGet() == 1) {
            // the first passes to the arrivals right after this look
            arrivals.set(gate.heldRoom(first).bytes());
          }
          return now;
        };
    new Thread(
            () -> {
              try {
                Thread.sleep(200);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              place.held.set(0); // the flow took the first: its room given back
              arrivals.set(0);
            })
        .start();
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(() -> MqttReadGateTest.readPacket(watched));
    assertThat(failed).as("waited for its own room and read in it, not refused").isNull();
    assertThat(looks.get()).as("looked more than once: it waited").isGreaterThan(1);
  }

  /**
   * The share has no room when the message asks; its own connection's last held room is given back
   * just after that, before the gate looks at its own room: it finds none held, and the room is
   * there. It is read in it, not refused.
   */
  @Test
  void theRoomGivenBackJustBeforeTheLookAtItsOwnRoomIsUsed() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 10_000;
    MqttShared.keepAliveSeconds = 60;
    var place = new MqttReadGateTest.Place(1 << 20);
    place.held.set(1 << 20); // full: its own message holds the room
    MqttReadGate gate = new MqttReadGate(() -> place);
    var looks = new AtomicInteger();
    gate.ownHeld =
        () -> {
          looks.incrementAndGet();
          place.held.set(0); // taken by the flow just now: its room given back, its own hold gone
          return 0;
        };
    byte[] wire = MqttReadGateTest.publish("plant/a", 1, 100_000);
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(
            () -> MqttReadGateTest.readPacket(gate.watch(new ByteArrayInputStream(wire))));
    assertThat(failed).as("read in the room given back, not refused").isNull();
    assertThat(looks.get()).as("no wait: one look").isEqualTo(1);
    assertThat(place.held.get()).as("its room taken").isGreaterThan(0);
  }

  /**
   * The time waited for its own room: each wait that ended is counted once, and stops counting when
   * it ends.
   */
  @Test
  void eachEndedWaitForItsOwnRoomCountsOnceAndNoLonger() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 300;
    MqttShared.keepAliveSeconds = 60;
    MqttReadGate gate = new MqttReadGate(() -> FULL);
    gate.ownHeld = () -> 1_000; // held for ever: each wait runs to its bound
    assertThat(gate.ownWaitNanos()).as("no wait yet").isZero();
    long first = (long) notRead(gate)[1];
    long afterOne = gate.ownWaitNanos();
    assertThat(afterOne / 1_000_000).as("the wait counted").isBetween(250L, first + 50);
    Thread.sleep(200);
    assertThat(gate.ownWaitNanos()).as("no longer counting once it ended").isEqualTo(afterOne);
    long second = (long) notRead(gate)[1];
    long afterTwo = gate.ownWaitNanos();
    assertThat((afterTwo - afterOne) / 1_000_000)
        .as("the second added once")
        .isBetween(250L, second + 50);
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

  /** The words of a QoS 0 message read past: once, its topic and size, and that it is not sent again. */
  @Test
  void theWordsOfAQos0MessageReadPastSayItWasDroppedOnce() throws Exception {
    var wire = new java.io.ByteArrayOutputStream();
    wire.writeBytes(MqttReadGateTest.publish("plant/a", 0, 100_000));
    wire.writeBytes(MqttReadGateTest.publish("plant/b", 0, 10));
    NodeMemory never =
        refusing("'q' asked for 200000 bytes: more than this server " + Refusal.EVER + ".");
    MqttReadGate g = new MqttReadGate(() -> null, () -> never, length -> 2 * length);
    var said = new java.util.ArrayList<String>();
    g.onNeverDropped = (topic, words) -> said.add(topic + "|" + words);
    MqttReadGateTest.readPacket(g.watch(new ByteArrayInputStream(wire.toByteArray())));
    assertThat(said).hasSize(1);
    assertThat(said.get(0))
        .startsWith("plant/a|A message of ")
        .contains(
            " on plant/a can never be taken and was dropped: it needs more working memory than"
                + " this server can ever give (")
        .contains("'q' asked for 200000 bytes: more than this server " + Refusal.EVER + ".")
        .endsWith(" At QoS 0 the broker does not send it again.")
        .doesNotContain(MqttReadGate.NOT_READ_NEVER_WORDS);
    assertThat(MqttReadGate.DROP_CHUNK_BYTES).isEqualTo(8 * 1024);
  }

  /**
   * A QoS 0 message: one the server can never take is read past and dropped, said in words (the
   * client never sees it, the connection stays); one it has no room for now is not read, in the
   * words of now (not the session advice).
   */
  @Test
  void aQos0MessageGetsTheAdviceOfWhatTheServerSays() throws Exception {
    var wire = new java.io.ByteArrayOutputStream();
    wire.writeBytes(MqttReadGateTest.publish("plant/a", 0, 100_000));
    byte[] next = MqttReadGateTest.publish("plant/b", 0, 10);
    wire.writeBytes(next);
    NodeMemory never =
        refusing("'q' asked for 200000 bytes: more than this server " + Refusal.EVER + ".");
    MqttReadGate g1 = new MqttReadGate(() -> null, () -> never, length -> 2 * length);
    byte[][] seen = new byte[1][];
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(
            () -> seen[0] = MqttReadGateTest.readPacket(g1.watch(new ByteArrayInputStream(wire.toByteArray()))));
    assertThat(failed).as("read past, not refused").isNull();
    assertThat(seen[0]).as("the client gets the next message").hasSize(next.length - 2);
    byte[] alone = MqttReadGateTest.publish("plant/a", 0, 100_000);

    NodeMemory now = refusing("other nodes hold the server's working memory now.");
    MqttReadGate g2 = new MqttReadGate(() -> null, () -> now, length -> 2 * length);
    assertThatThrownBy(() -> MqttReadGateTest.readPacket(g2.watch(new ByteArrayInputStream(alone))))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            n ->
                assertThat(n.words)
                    .contains("At QoS 0 the broker does not send it again.")
                    .doesNotContain(MqttReadGate.NOT_READ_NEVER_WORDS));
  }
}
