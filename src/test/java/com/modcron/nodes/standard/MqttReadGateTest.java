// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Attachment;
import com.modcron.node.ConnectionLease;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * The read gate on the MQTT client's socket stream: room is reserved when a fixed header's length is
 * known, before the body is read; a packet past the bound, or one without room, is not read (the
 * stream gives no byte of its body beyond the topic), in words; what was reserved is given back.
 */
class MqttReadGateTest {

  /** Working memory of a given share; counts what is held, refuses past {@code room}. */
  static final class Memory implements NodeMemory {
    final long share;
    long room;
    final AtomicLong held = new AtomicLong();

    Memory(long share, long room) {
      this.share = share;
      this.room = room;
    }

    @Override
    public MemoryLease reserve(long bytes) throws Overloaded {
      if (held.get() + bytes > room) {
        throw new Overloaded(
            "asked for " + Sizes.words(bytes) + "; " + Sizes.words(held.get()) + " is held",
            "asked for " + Sizes.words(bytes) + "; " + Sizes.words(held.get()) + " is held",
            "");
      }
      held.addAndGet(bytes);
      long[] mine = {bytes};
      return new MemoryLease() {
        @Override
        public long bytes() {
          return mine[0];
        }

        @Override
        public void grow(long more) {
          throw new UnsupportedOperationException();
        }

        @Override
        public Attachment attachment(String name, String contentType, byte[] b) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
          held.addAndGet(-mine[0]);
          mine[0] = 0;
        }
      };
    }

    @Override
    public MemoryLease reserve(long bytes, Duration wait) throws Overloaded {
      return reserve(bytes);
    }

    @Override
    public long share() {
      return share;
    }
  }

  /** A connection's place that counts the bytes it holds, refusing past {@code room}. */
  static final class Place implements ConnectionLease {
    final long room;
    final AtomicLong held = new AtomicLong();

    Place(long room) {
      this.room = room;
    }

    @Override
    public boolean take(long bytes) {
      if (held.get() + bytes > room) return false;
      held.addAndGet(bytes);
      return true;
    }

    @Override
    public void give(long bytes) {
      held.addAndGet(-bytes);
    }

    @Override
    public void close() {}
  }

  /** A stream that counts what was read from it. */
  static final class Counting extends ByteArrayInputStream {
    Counting(byte[] b) {
      super(b);
    }

    int consumed() {
      return pos;
    }
  }

  static byte[] publish(String topic, int qos, int bodyBytes) throws IOException {
    ByteArrayOutputStream v = new ByteArrayOutputStream();
    byte[] t = topic.getBytes(StandardCharsets.UTF_8);
    v.write(t.length >> 8);
    v.write(t.length & 255);
    v.write(t);
    if (qos > 0) {
      v.write(0);
      v.write(7);
    }
    v.write(new byte[bodyBytes]);
    return packet(0x30 | (qos << 1), v.toByteArray());
  }

  static byte[] packet(int first, byte[] rest) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(first);
    long r = rest.length;
    do {
      int d = (int) (r % 128);
      r /= 128;
      out.write(r > 0 ? d | 128 : d);
    } while (r > 0);
    out.writeBytes(rest);
    return out.toByteArray();
  }

  /** Reads one packet as the MQTT client does: the header byte by byte, then the rest at once. */
  static byte[] readPacket(InputStream watched) throws IOException {
    DataInputStream in = new DataInputStream(watched);
    in.readByte();
    long length = 0;
    long multiplier = 1;
    int b;
    do {
      b = in.readUnsignedByte();
      length += (b & 127) * multiplier;
      multiplier *= 128;
    } while ((b & 128) != 0);
    byte[] body = new byte[(int) length];
    in.readFully(body);
    return body;
  }

  @Test
  void aQos1MessageTakesItsHeldRoomBeforeItsBodyIsReadAndTheRoomPassesToTheMessage()
      throws Exception {
    Memory m = new Memory(3 << 20, 16 << 20);
    Place p = new Place(8 << 20);
    MqttReadGate gate = new MqttReadGate(() -> m, () -> p);
    byte[] wire = publish("plant/a", 1, 100_000);
    byte[] body = readPacket(gate.watch(new ByteArrayInputStream(wire)));
    long length = body.length;
    assertThat(p.held.get()).isEqualTo(length + MqttReadGate.HELD_EXTRA_BYTES);
    assertThat(m.held.get()).as("no working memory is reserved").isZero();

    Object message = new Object();
    gate.decoded(message);
    var room = gate.heldRoom(message);
    assertThat(room).isNotNull();
    assertThat(room.bytes()).isEqualTo(length + MqttReadGate.HELD_EXTRA_BYTES);
    gate.handedOver(message);
    assertThat(p.held.get()).as("the held room is now the message's").isEqualTo(room.bytes());
    room.lease().give(room.bytes());
    assertThat(gate.heldCount()).isZero();
  }

  @Test
  void aQos1MessageWithoutHeldRoomIsNotReadAndTheWordsNameSizeTopicAndTheWayOut()
      throws Exception {
    Place p = new Place(1 << 20);
    MqttReadGate gate = new MqttReadGate(() -> null, () -> p);
    Counting raw = new Counting(publish("plant/large", 1, 2 << 20));
    assertThatThrownBy(() -> readPacket(gate.watch(raw)))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            e -> {
              assertThat(e.words)
                  .startsWith("A message of 2.0 MB on plant/large was not read: this server's connections have no room to hold it until the flow takes it")
                  .contains("modcron.connections.memory")
                  .contains("not acknowledged")
                  .contains("the messages after it on this connection wait behind it")
                  .contains("remove this client's session at the broker");
              assertThat(e.getMessage()).contains("plant/large").contains("2.0 MB");
            });
    // the header (5 bytes) and the topic (2 + 11) were read, no byte of the body
    assertThat(raw.consumed()).isEqualTo(5 + 2 + "plant/large".length());
    assertThat(p.held.get()).isZero();
  }

  @Test
  void aQos0MessageHoldsNoRoomAndIsReadUpToTheWorkingMemory() throws Exception {
    Memory m = new Memory(3 << 20, 0);
    Place p = new Place(100_000);
    MqttReadGate gate = new MqttReadGate(() -> m, () -> p);
    byte[] body = readPacket(gate.watch(new ByteArrayInputStream(publish("plant/b", 0, (3 << 20) - 100))));
    assertThat(body.length).isLessThanOrEqualTo(3 << 20);
    gate.decoded(new Object());
    assertThat(p.held.get()).isZero();
    assertThat(gate.heldCount()).isZero();
  }

  @Test
  void aQos0MessageLargerThanTheWorkingMemoryIsNotRead() throws Exception {
    Memory m = new Memory(3 << 20, 0);
    MqttReadGate gate = new MqttReadGate(() -> m, () -> null);
    Counting raw = new Counting(publish("plant/c", 0, 4 << 20));
    assertThatThrownBy(() -> readPacket(gate.watch(raw)))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            e -> assertThat(e.words).startsWith("A message of 4.0 MB on plant/c was not read: larger than this server's working memory (" + Sizes.words(MqttReadGate.mostBytes(m)) + ")"));
    assertThat(raw.consumed()).isLessThan(64);
  }

  @Test
  void smallPacketsAndPacketsThatAreNotMessagesHoldNothing() throws Exception {
    Place p = new Place(8 << 20);
    MqttReadGate gate = new MqttReadGate(() -> null, () -> p);
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(packet(0x90, new byte[] {0, 1, 1})); // SUBACK
    wire.writeBytes(publish("plant/d", 1, 10));
    wire.writeBytes(packet(0xd0, new byte[0])); // PINGRESP
    wire.writeBytes(publish("plant/e", 1, 50_000));
    InputStream watched = gate.watch(new ByteArrayInputStream(wire.toByteArray()));
    readPacket(watched);
    gate.decoded(null);
    readPacket(watched);
    gate.decoded(new Object());
    assertThat(p.held.get()).isZero();
    readPacket(watched);
    gate.decoded(null);
    readPacket(watched);
    assertThat(p.held.get()).isPositive();
    gate.decoded(null); // not a message after all: given back at once
    assertThat(p.held.get()).isZero();
  }

  @Test
  void theEndOfTheConnectionGivesBackWhatEveryMessageNotYetHandedOverHeld() throws Exception {
    Place p = new Place(8 << 20);
    MqttReadGate gate = new MqttReadGate(() -> null, () -> p);
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(publish("plant/f", 1, 200_000));
    wire.writeBytes(publish("plant/g", 2, 300_000));
    InputStream watched = gate.watch(new ByteArrayInputStream(wire.toByteArray()));
    readPacket(watched);
    gate.decoded(new Object());
    readPacket(watched);
    gate.decoded(new Object());
    assertThat(p.held.get()).isPositive();
    assertThat(gate.heldCount()).isEqualTo(2);
    gate.clear();
    assertThat(p.held.get()).isZero();
    assertThat(gate.heldCount()).isZero();
  }

  @Test
  void withoutWorkingMemoryToAskPacketsAreReadAsTheyCome() throws Exception {
    MqttReadGate gate = new MqttReadGate(() -> null, () -> null);
    byte[] body = readPacket(gate.watch(new ByteArrayInputStream(publish("plant/h", 1, 3 << 20))));
    assertThat(body.length).isGreaterThan(3 << 20);
  }
}
