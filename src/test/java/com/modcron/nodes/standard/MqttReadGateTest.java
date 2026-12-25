// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.ConnectionLease;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * The read gate on the MQTT client's socket stream: held room is taken when a fixed header's length is
 * known, before the body is read; a packet past the bound, or one without room, is not read (the
 * stream gives no byte of its body beyond the topic), in words; what was taken is given back.
 */
class MqttReadGateTest {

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
    Place p = new Place(8 << 20);
    MqttReadGate gate = new MqttReadGate(() -> p);
    byte[] wire = publish("plant/a", 1, 100_000);
    byte[] body = readPacket(gate.watch(new ByteArrayInputStream(wire)));
    long length = body.length;
    assertThat(p.held.get()).isEqualTo(length + MqttReadGate.HELD_EXTRA_BYTES);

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
    MqttReadGate gate = new MqttReadGate(() -> p);
    Counting raw = new Counting(publish("plant/large", 1, 2 << 20));
    assertThatThrownBy(() -> readPacket(gate.watch(raw)))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            e -> {
              assertThat(e.words)
                  .startsWith("A message of 2.0 MB on plant/large was not read: this server's connections have no room to hold it until the flow takes it")
                  .contains("modcron.connections.memory")
                  .contains("not acknowledged")
                  .contains("it is read once there is room")
                  .contains("may be larger than this server's connections memory can ever hold")
                  .contains("remove this client's session at the broker");
              assertThat(e.getMessage()).contains("plant/large").contains("2.0 MB");
            });
    // the header (5 bytes) and the topic (2 + 11) were read, no byte of the body
    assertThat(raw.consumed()).isEqualTo(5 + 2 + "plant/large".length());
    assertThat(p.held.get()).isZero();
  }

  @Test
  void aQos0MessageHoldsNoRoomAndIsReadAsBefore() throws Exception {
    Place p = new Place(100_000);
    MqttReadGate gate = new MqttReadGate(() -> p);
    byte[] body = readPacket(gate.watch(new ByteArrayInputStream(publish("plant/b", 0, (3 << 20) - 100))));
    assertThat(body.length).isLessThanOrEqualTo(3 << 20);
    gate.decoded(new Object());
    assertThat(p.held.get()).isZero();
    assertThat(gate.heldCount()).isZero();
  }

  @Test
  void smallPacketsAndPacketsThatAreNotMessagesHoldNothing() throws Exception {
    Place p = new Place(8 << 20);
    MqttReadGate gate = new MqttReadGate(() -> p);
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

  /**
   * A message handed over (or dropped) before its held room passed to it (the nodes' callback
   * failed first): the room is given back at the hand-over, not kept for ever.
   */
  @Test
  void aMessageHandedOverBeforeItsHeldRoomPassedToItGivesTheRoomBack() throws Exception {
    Place p = new Place(8 << 20);
    MqttReadGate gate = new MqttReadGate(() -> p);
    readPacket(gate.watch(new ByteArrayInputStream(publish("plant/i", 1, 50_000))));
    Object message = new Object();
    gate.decoded(message);
    assertThat(p.held.get()).isPositive();
    gate.handedOver(message);
    assertThat(p.held.get()).isZero();
    assertThat(gate.heldCount()).isZero();
  }

  @Test
  void theEndOfTheConnectionGivesBackWhatEveryMessageNotYetHandedOverHeld() throws Exception {
    Place p = new Place(8 << 20);
    MqttReadGate gate = new MqttReadGate(() -> p);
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
  void withoutAPlaceToTakeFromPacketsAreReadAsTheyCome() throws Exception {
    MqttReadGate gate = new MqttReadGate(() -> null);
    byte[] body = readPacket(gate.watch(new ByteArrayInputStream(publish("plant/h", 1, 3 << 20))));
    assertThat(body.length).isGreaterThan(3 << 20);
  }

  /** The place a connection has once it gave back its room: it holds nothing, and says so. */
  @Test
  void thePlaceGivenBackTakesNothing() {
    assertThat(MqttReadGate.GIVEN_BACK.take(1)).isFalse();
    assertThat(MqttReadGate.GIVEN_BACK.take(0)).isFalse();
    MqttReadGate.GIVEN_BACK.give(1);
    MqttReadGate.GIVEN_BACK.close();
    assertThat(MqttReadGate.GIVEN_BACK.take(1)).as("still nothing after give and close").isFalse();
  }

  /**
   * A read after the connection gave back its room (Paho still reading while the connection ends)
   * is not read, in the words of a connection that was ending: not the words of a server short of
   * room, which would send the user to the memory setting.
   */
  @Test
  void aMessageReadAfterTheRoomWasGivenBackIsNotReadInTheWordsOfAnEndingConnection()
      throws Exception {
    MqttReadGate gate = new MqttReadGate(() -> MqttReadGate.GIVEN_BACK);
    Counting raw = new Counting(publish("plant/e", 1, 300_000));
    assertThatThrownBy(() -> readPacket(gate.watch(raw)))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            e -> {
              assertThat(e.words)
                  .startsWith("A message of ")
                  .contains(
                      " on plant/e was not read: this connection was ending: its room in this"
                          + " server's connections memory was already given back. The connection"
                          + " to the broker was closed before the message's body arrived, and the"
                          + " message was not acknowledged; the node connects again.")
                  .endsWith(
                      " With 'Keep messages while away' at QoS 1 or 2 the broker sends it again"
                          + " at the next connection; with a clean session it is not sent again.")
                  .doesNotContain("modcron.connections.memory");
              assertThat(e.getMessage())
                  .startsWith("A message of ")
                  .endsWith(" on plant/e was not read (the connection was ending: see the node log)");
            });
    assertThat(raw.consumed()).as("no byte of the body").isEqualTo(4 + 2 + "plant/e".length());
    assertThat(gate.heldCount()).isZero();
  }
}
