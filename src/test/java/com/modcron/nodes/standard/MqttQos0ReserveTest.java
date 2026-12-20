// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.MqttReadGateTest.publish;
import static com.modcron.nodes.standard.MqttReadGateTest.readPacket;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * A QoS 0 message's working memory: reserved before its body is read (what the node needs while it
 * reads and builds), refused in words without a byte of the body read, given to the one node it is
 * for, and given back when the node has it, when it is not a message after all, or when the
 * connection ends.
 */
class MqttQos0ReserveTest {

  /** A node's working memory that counts what its leases hold, refusing past {@code room}. */
  static final class Memory implements NodeMemory {
    final long room;
    final AtomicLong held = new AtomicLong();

    Memory(long room) {
      this.room = room;
    }

    @Override
    public synchronized MemoryLease reserve(long bytes) {
      if (held.get() + bytes > room) {
        throw new Overloaded("this node's working memory has " + (room - held.get()) + " bytes free");
      }
      held.addAndGet(bytes);
      return new MemoryLease() {
        long mine = bytes;
        boolean closed;

        @Override
        public long bytes() {
          return mine;
        }

        @Override
        public void grow(long more) {
          if (held.get() + more > room) throw new Overloaded("no room for " + more + " more");
          held.addAndGet(more);
          mine += more;
        }

        @Override
        public Attachment attachment(String name, String contentType, byte[] b) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
          synchronized (Memory.this) {
            if (!closed) {
              closed = true;
              held.addAndGet(-mine);
              Memory.this.notifyAll();
            }
          }
        }
      };
    }

    @Override
    public synchronized MemoryLease reserve(long bytes, Duration wait) {
      long end = System.nanoTime() + wait.toNanos();
      while (held.get() + bytes > room) {
        long left = end - System.nanoTime();
        if (left <= 0) return reserve(bytes);
        try {
          java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(this, left);
        } catch (InterruptedException e) {
          throw new com.modcron.node.WaitCancelled("interrupted");
        }
      }
      return reserve(bytes);
    }
  }

  static MqttReadGate gate(Memory m) {
    return new MqttReadGate(() -> null, () -> m, length -> 2 * length);
  }

  @Test
  void itsWorkingMemoryIsReservedBeforeItsBodyIsReadAndGivenBackWhenTheNodeHasIt()
      throws Exception {
    Memory m = new Memory(8 << 20);
    MqttReadGate g = gate(m);
    byte[] body = readPacket(g.watch(new ByteArrayInputStream(publish("plant/a", 0, 1 << 20))));
    assertThat(m.held.get()).as("twice the packet's remaining length").isEqualTo(2L * body.length);
    Object message = new Object();
    g.decoded(message);
    MemoryLease work = MqttShared.workFor(g, message, 0, 1);
    assertThat(work).as("the one node builds within it").isNotNull();
    assertThat(work.bytes()).isEqualTo(2L * body.length);
    g.handedOver(message);
    assertThat(m.held.get()).as("given back once the node has it").isZero();
    assertThat(g.heldCount()).isZero();
  }

  @Test
  void withoutRoomItIsNotReadInWordsAndNoByteOfItsBodyIsRead() throws Exception {
    Memory m = new Memory(3 << 20);
    MqttReadGate g = gate(m);
    MqttReadGateTest.Counting raw = new MqttReadGateTest.Counting(publish("plant/large", 0, 2 << 20));
    assertThatThrownBy(() -> readPacket(g.watch(raw)))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            e ->
                assertThat(e.words)
                    .startsWith("A message of 2.0 MB on plant/large was not read: this server has no working memory for it now")
                    .contains("bytes free"));
    assertThat(raw.consumed()).isEqualTo(5 + 2 + "plant/large".length());
    assertThat(m.held.get()).isZero();
  }

  @Test
  void severalNodesShareItSoNoneBuildsWithinItAndQos1HoldsNone() throws Exception {
    Memory m = new Memory(8 << 20);
    MqttReadGate g = gate(m);
    readPacket(g.watch(new ByteArrayInputStream(publish("plant/a", 0, 1 << 20))));
    Object message = new Object();
    g.decoded(message);
    assertThat(MqttShared.workFor(g, message, 0, 2)).isNull();
    assertThat(MqttShared.workFor(g, message, 1, 1)).isNull();
    assertThat(MqttShared.workFor(null, message, 0, 1)).isNull();
    g.handedOver(message);
    assertThat(m.held.get()).isZero();
  }

  @Test
  void notAMessageAfterAllOrTheEndOfTheConnectionGivesItBack() throws Exception {
    Memory m = new Memory(16 << 20);
    MqttReadGate g = gate(m);
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(publish("plant/a", 0, 1 << 20));
    wire.writeBytes(publish("plant/b", 0, 1 << 20));
    wire.writeBytes(publish("plant/c", 0, 1 << 20));
    InputStream watched = g.watch(new ByteArrayInputStream(wire.toByteArray()));
    readPacket(watched);
    g.decoded(null);
    assertThat(m.held.get()).as("not a message after all").isZero();
    readPacket(watched);
    g.decoded(new Object());
    readPacket(watched);
    g.decoded(new Object());
    assertThat(g.heldCount()).isEqualTo(2);
    assertThat(m.held.get()).isPositive();
    g.clear();
    assertThat(m.held.get()).as("the connection ended").isZero();
    assertThat(g.heldCount()).isZero();
  }

  static MqttReadGate gate(Memory m, Duration wait) {
    return new MqttReadGate(() -> null, () -> m, length -> 2 * length, () -> wait);
  }

  /**
   * Two large messages arriving together on two connections: the second waits for the memory the
   * first holds and is read once the first has been handed over, not refused.
   */
  @Test
  void aSecondMessageWaitsForTheMemoryTheFirstHoldsAndIsReadOnceItIsHandedOver()
      throws Exception {
    Memory m = new Memory(3 << 20);
    MqttReadGate first = gate(m, Duration.ofSeconds(10));
    MqttReadGate second = gate(m, Duration.ofSeconds(10));
    readPacket(first.watch(new ByteArrayInputStream(publish("plant/a", 0, 1 << 20))));
    Object one = new Object();
    first.decoded(one);
    var handOver =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    Thread.sleep(300);
                  } catch (InterruptedException e) {
                    return;
                  }
                  first.handedOver(one);
                });
    long t0 = System.nanoTime();
    byte[] body = readPacket(second.watch(new ByteArrayInputStream(publish("plant/b", 0, 1 << 20))));
    long waitedMs = Duration.ofNanos(System.nanoTime() - t0).toMillis();
    handOver.join();
    assertThat(body.length).isGreaterThan(1 << 20);
    assertThat(waitedMs).as("it waited for the first").isGreaterThanOrEqualTo(250);
    assertThat(m.held.get()).isEqualTo(2L * body.length);
  }

  @Test
  void aMessageThatWaitedInVainIsNotReadAndTheWordsSayHowLongItWaited() throws Exception {
    Memory m = new Memory(3 << 20);
    MqttReadGate first = gate(m, Duration.ofSeconds(1));
    MqttReadGate second = gate(m, Duration.ofMillis(1200));
    readPacket(first.watch(new ByteArrayInputStream(publish("plant/a", 0, 1 << 20))));
    first.decoded(new Object());
    MqttReadGateTest.Counting raw = new MqttReadGateTest.Counting(publish("plant/b", 0, 1 << 20));
    assertThatThrownBy(() -> readPacket(second.watch(raw)))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            e -> assertThat(e.words).contains("no working memory for it now").contains("It waited 1 second for room."));
    assertThat(raw.consumed()).isEqualTo(4 + 2 + "plant/b".length());
  }

  @Test
  void itWaitsHalfAShortKeepaliveAndANodesWaitWithoutPingsOrPastIt() {
    assertThat(MqttShared.qos0Wait(5)).isEqualTo(Duration.ofMillis(2500));
    assertThat(MqttShared.qos0Wait(30)).isEqualTo(Duration.ofSeconds(15));
    assertThat(MqttShared.qos0Wait(0)).as("no pings").isEqualTo(WorkWait.asked);
    assertThat(MqttShared.qos0Wait(600)).as("never past a node's wait").isEqualTo(WorkWait.asked);
  }

  /**
   * One thread reads the connection: a small message on another topic behind the waiting one
   * waits with it and is read after it, in order, not lost.
   */
  @Test
  void aSmallMessageBehindTheWaitingOneIsReadAfterItInOrder() throws Exception {
    Memory m = new Memory(3 << 20);
    MqttReadGate other = gate(m, Duration.ofSeconds(10));
    MqttReadGate g = gate(m, Duration.ofSeconds(10));
    readPacket(other.watch(new ByteArrayInputStream(publish("plant/a", 0, 1 << 20))));
    Object held = new Object();
    other.decoded(held);
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(publish("plant/large", 0, 1 << 20));
    wire.writeBytes(publish("plant/small", 0, 20));
    InputStream watched = g.watch(new ByteArrayInputStream(wire.toByteArray()));
    var handOver =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    Thread.sleep(300);
                  } catch (InterruptedException e) {
                    return;
                  }
                  other.handedOver(held);
                });
    byte[] large = readPacket(watched);
    g.decoded(new Object());
    byte[] small = readPacket(watched);
    g.decoded(new Object());
    handOver.join();
    assertThat(large.length).isGreaterThan(1 << 20);
    assertThat(new String(small, 2, "plant/small".length(), java.nio.charset.StandardCharsets.UTF_8))
        .isEqualTo("plant/small");
  }

  @Test
  void itWaitsAtMostHalfTheKeepaliveAndTheHelpSaysHowLong() {
    assertThat(MqttShared.qos0Wait())
        .isEqualTo(Duration.ofSeconds(MqttShared.keepAliveSeconds).dividedBy(2));
    assertThat(MqttIn.class.getAnnotation(com.modcron.node.NodeType.class).description().replaceAll("\\s+", " "))
        .contains("it waits for it up to " + MqttShared.qos0Wait().toSeconds() + " seconds, and the messages that follow it on this connection wait with it.");
  }

  /**
   * The node stopped while a message waited for working memory: the read ends there, with no byte
   * of its body read, and the connection ends with it.
   */
  @Test
  void aNodeStoppedWhileAMessageWaitedEndsTheReadWithoutItsBody() throws Exception {
    NodeMemory stopping =
        new NodeMemory() {
          @Override
          public MemoryLease reserve(long bytes) {
            throw new Overloaded("full");
          }

          @Override
          public MemoryLease reserve(long bytes, Duration wait) {
            throw new com.modcron.node.WaitCancelled("the node was stopped");
          }
        };
    MqttReadGate g = new MqttReadGate(() -> null, () -> stopping, length -> 2 * length, () -> Duration.ofSeconds(10));
    MqttReadGateTest.Counting raw = new MqttReadGateTest.Counting(publish("plant/a", 0, 1 << 20));
    assertThatThrownBy(() -> readPacket(g.watch(raw)))
        .isInstanceOf(java.io.InterruptedIOException.class)
        .hasMessageContaining("stopped");
    assertThat(raw.consumed()).as("the header only").isEqualTo(4);
  }

  @Test
  void theNextPacketsHeaderGivesBackWhatAMessageNeverDecodedHeld() throws Exception {
    Memory m = new Memory(8 << 20);
    MqttReadGate g = gate(m);
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(publish("plant/a", 0, 1 << 20));
    wire.writeBytes(MqttReadGateTest.packet(0xd0, new byte[0])); // PINGRESP
    InputStream watched = g.watch(new ByteArrayInputStream(wire.toByteArray()));
    readPacket(watched);
    readPacket(watched);
    assertThat(m.held.get()).isZero();
  }
}
