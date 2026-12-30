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
  static class Place implements ConnectionLease {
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

  /** A subscribe waiting for its answer does not count that time against the broker. */
  @Test
  void thePauseForAMessageOnDiskCountsAsWaitedOnlyForQos1And2AndNotPastHalfTheKeepalive()
      throws Exception {
    Place p = new Place(8 << 20);
    MqttReadGate gate = new MqttReadGate(() -> p);
    gate.countsSmallHeld = true;
    var millis = new java.util.ArrayList<Long>();
    var during = new AtomicLong();
    gate.diskFirst =
        new MqttReadGate.DiskFirst() {
          @Override
          public boolean waits() {
            return true;
          }

          @Override
          public void await(long end) throws InterruptedException {
            millis.add((end - System.nanoTime()) / 1_000_000);
            Thread.sleep(50);
            during.set(gate.ownWaitNanos());
          }
        };

    readPacket(gate.watch(new ByteArrayInputStream(publish("plant/a", 0, 100))));
    assertThat(millis).as("QoS 0 is not held").isEmpty();
    readPacket(gate.watch(new ByteArrayInputStream(publish("plant/a", 1, 100))));

    assertThat(during.get()).as("while it goes on").isGreaterThanOrEqualTo(49_000_000L);
    assertThat(gate.ownWaitNanos()).as("and after").isGreaterThanOrEqualTo(during.get());
    long both = millis.get(0) + MqttReadGate.ownRoomWaitMillis;
    assertThat(both).as("with the wait for its own room").isBetween(14_000L, 15_000L);
    assertThat(MqttShared.keepAliveSeconds).isEqualTo(30);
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

  /**
   * The fixed header is read ahead of the client: what the client reads of packets that are read
   * is every byte as it came, in order, whatever the packets.
   */
  @Test
  void theClientReadsEveryByteOfThePacketsThatAreReadAsTheyCame() throws Exception {
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(packet(0x90, new byte[] {0, 1, 1})); // SUBACK
    wire.writeBytes(publish("plant/d", 1, 10));
    wire.writeBytes(packet(0xd0, new byte[0])); // PINGRESP
    wire.writeBytes(publish("plant/e", 0, 50_000));
    wire.writeBytes(publish("plant/f", 2, 200)); // a remaining length of two bytes
    MqttReadGate gate = new MqttReadGate(() -> new Place(8 << 20));
    InputStream watched = gate.watch(new ByteArrayInputStream(wire.toByteArray()));
    ByteArrayOutputStream got = new ByteArrayOutputStream();
    byte[] some = new byte[777];
    int n;
    while ((n = watched.read(some, 0, some.length)) >= 0) {
      got.write(some, 0, n);
    }
    assertThat(got.toByteArray()).isEqualTo(wire.toByteArray());
  }

  /**
   * The client reading one byte at a time gets the packets that are read as they came, and a QoS 0
   * message never to be taken between them is still read past: each body byte read singly counts.
   */
  @Test
  void aClientReadingOneByteAtATimeGetsTheSameAndTheNeverOneIsReadPast() throws Exception {
    byte[] first = publish("plant/a", 1, 300);
    byte[] never = publish("plant/n", 0, 100_000);
    byte[] last = publish("plant/b", 0, 20);
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(first);
    wire.writeBytes(never);
    wire.writeBytes(last);
    com.modcron.node.NodeMemory refuses =
        MqttNotReadGateTest.refusing("'q' asked for 200 KB: more than this server " + Refusal.EVER + ".");
    MqttReadGate gate =
        new MqttReadGate(() -> new Place(8 << 20), () -> refuses, length -> 2 * length);
    InputStream watched = gate.watch(new ByteArrayInputStream(wire.toByteArray()));
    ByteArrayOutputStream got = new ByteArrayOutputStream();
    int b;
    while ((b = watched.read()) >= 0) {
      got.write(b);
    }
    ByteArrayOutputStream expected = new ByteArrayOutputStream();
    expected.writeBytes(first);
    expected.writeBytes(last);
    assertThat(got.toByteArray()).as("byte by byte: the read packets, the never one read past").isEqualTo(expected.toByteArray());
  }

  /** A refusal of working memory in the engine's words for an ask it can never give. */
  private static com.modcron.node.NodeMemory never() {
    return MqttNotReadGateTest.refusing(
        "'q' asked for 200 KB: more than this server " + Refusal.EVER + ".");
  }

  /** A stream that gives at most one byte per read, as a slow socket can. */
  static final class Trickle extends java.io.FilterInputStream {
    Trickle(InputStream in) {
      super(in);
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      return super.read(b, off, Math.min(len, 1));
    }
  }

  /** A QoS 0 PUBLISH of {@code bodyBytes} with a topic length field of {@code topicLength} and {@code topic} bytes. */
  private static byte[] qos0(int topicLength, byte[] topic, int bodyBytes) {
    ByteArrayOutputStream rest = new ByteArrayOutputStream();
    rest.write(topicLength >> 8);
    rest.write(topicLength & 255);
    rest.writeBytes(topic);
    rest.writeBytes(new byte[bodyBytes]);
    return packet(0x30, rest.toByteArray());
  }

  /** The gate's stream does not offer mark/reset: a reset would break the count of the packet. */
  @Test
  void theWatchedStreamDoesNotSupportMark() {
    MqttReadGate gate = new MqttReadGate(() -> new Place(1 << 20));
    assertThat(gate.watch(new ByteArrayInputStream(new byte[0])).markSupported()).isFalse();
  }

  /**
   * A fixed header whose four length bytes all say "more follows" is given to the client as it
   * came, five bytes and then the next: no failure of ours (the client says it is malformed).
   */
  @Test
  void aFixedHeaderOfFiveBytesIsGivenToTheClientAsItCame() throws Exception {
    byte[] wire = {0x30, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x01, 0x02, 0x03};
    MqttReadGate gate = new MqttReadGate(() -> null);
    InputStream watched = gate.watch(new ByteArrayInputStream(wire));
    byte[] got = new byte[5];
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(
            () -> {
              for (int i = 0; i < got.length; i++) {
                got[i] = (byte) watched.read();
              }
            });
    assertThat(failed).as("no failure of the gate").isNull();
    assertThat(got).containsExactly(0x30, 0xff, 0xff, 0xff, 0xff);
  }

  /**
   * A packet that is not a PUBLISH (its flag bits look like QoS 0) with a remaining length this
   * server can never give the memory for is not read past and dropped: it is refused, as before.
   */
  @Test
  void aPacketThatIsNotAPublishIsRefusedNotReadPast() throws Exception {
    byte[] wire = packet(0x90, new byte[100_000]); // a SUBACK-typed packet far too long
    MqttReadGate gate = new MqttReadGate(() -> null, MqttReadGateTest::never, length -> 2 * length);
    var said = new java.util.ArrayList<String>();
    gate.onNeverDropped = (topic, words) -> said.add(words);
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(
            () -> readPacket(gate.watch(new ByteArrayInputStream(wire))));
    assertThat(failed).as("refused").isInstanceOf(MqttReadGate.NotRead.class);
    assertThat(said).as("not said as dropped").isEmpty();
  }

  /** The words of a QoS 0 message read past name its size and its topic. */
  @Test
  void theWordsOfAMessageReadPastNameItsSize() throws Exception {
    byte[] wire = qos0(7, "plant/a".getBytes(StandardCharsets.UTF_8), 100_000);
    MqttReadGate gate = new MqttReadGate(() -> null, MqttReadGateTest::never, length -> 2 * length);
    var said = new java.util.ArrayList<String>();
    gate.onNeverDropped = (topic, words) -> said.add(words);
    InputStream watched = gate.watch(new ByteArrayInputStream(wire));
    while (watched.read() >= 0) {}
    assertThat(said)
        .singleElement()
        .asString()
        .startsWith("A message of " + Sizes.words(2 + 7 + 100_000) + " on plant/a can never be taken");
  }

  /**
   * A QoS 0 message read past from a socket that gives one byte at a time: every byte of its body
   * is read past, and the next packet is read from its first byte.
   */
  @Test
  void aMessageReadPastFromASlowSocketLeavesTheNextPacketWhole() throws Exception {
    byte[] next = publish("plant/next", 0, 10);
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(qos0(7, "plant/n".getBytes(StandardCharsets.UTF_8), 9_001));
    wire.writeBytes(next);
    MqttReadGate gate = new MqttReadGate(() -> null, MqttReadGateTest::never, length -> 2 * length);
    InputStream watched = gate.watch(new Trickle(new ByteArrayInputStream(wire.toByteArray())));
    ByteArrayOutputStream got = new ByteArrayOutputStream();
    int b;
    while ((b = watched.read()) >= 0) {
      got.write(b);
    }
    assertThat(got.toByteArray()).as("the next packet, whole").isEqualTo(next);
  }

  /**
   * The connection ends inside a body being read past: the end reaches the client as a failure of
   * the stream, and nothing is said as dropped (the message was not read to its end).
   */
  @Test
  void theStreamEndingInsideABodyReadPastIsAnEndNotADrop() throws Exception {
    byte[] whole = qos0(7, "plant/a".getBytes(StandardCharsets.UTF_8), 100_000);
    byte[] cut = java.util.Arrays.copyOf(whole, 50_000);
    MqttReadGate gate = new MqttReadGate(() -> null, MqttReadGateTest::never, length -> 2 * length);
    var said = new java.util.ArrayList<String>();
    gate.onNeverDropped = (topic, words) -> said.add(words);
    InputStream watched = gate.watch(new ByteArrayInputStream(cut));
    Throwable failed = org.assertj.core.api.Assertions.catchThrowable(watched::read);
    assertThat(failed).as("the stream ended").isInstanceOf(java.io.EOFException.class);
    assertThat(said).as("not said as dropped").isEmpty();
  }

  /**
   * A packet with no body (a PINGRESP, remaining length 0) is given whole, and the packet after it
   * is decided from its own first byte: a QoS 0 message this server can never take after it is
   * still read past, and the client gets the PINGRESP and the message after that, at once.
   */
  @Test
  void aPacketWithNoBodyIsGivenAndThePacketAfterItIsDecidedFromItsFirstByte() throws Exception {
    byte[] ping = packet(0xd0, new byte[0]);
    byte[] last = publish("plant/next", 0, 10);
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(ping);
    wire.writeBytes(qos0(7, "plant/n".getBytes(StandardCharsets.UTF_8), 100_000));
    wire.writeBytes(last);
    MqttReadGate gate = new MqttReadGate(() -> null, MqttReadGateTest::never, length -> 2 * length);
    ByteArrayOutputStream expected = new ByteArrayOutputStream();
    expected.writeBytes(ping);
    expected.writeBytes(last);
    byte[] got =
        org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(
            java.time.Duration.ofSeconds(5),
            () -> {
              InputStream watched = gate.watch(new ByteArrayInputStream(wire.toByteArray()));
              ByteArrayOutputStream all = new ByteArrayOutputStream();
              int c;
              while ((c = watched.read()) >= 0) {
                all.write(c);
              }
              return all.toByteArray();
            });
    assertThat(got).isEqualTo(expected.toByteArray());
  }

  /** A PUBLISH whose topic length is 0: the words name no topic (no " on "). */
  @Test
  void aMessageWithAnEmptyTopicIsSaidWithoutOne() throws Exception {
    byte[] wire = qos0(0, new byte[0], 100_000);
    MqttReadGate gate = new MqttReadGate(() -> null, MqttReadGateTest::never, length -> 2 * length);
    var said = new java.util.ArrayList<String>();
    gate.onNeverDropped = (topic, words) -> said.add(words);
    InputStream watched = gate.watch(new ByteArrayInputStream(wire));
    while (watched.read() >= 0) {}
    assertThat(said)
        .singleElement()
        .asString()
        .startsWith("A message of " + Sizes.words(2 + 100_000) + " can never be taken");
  }

  /**
   * A QoS 1 message not read whose topic is cut short by the end of the stream: its words name no
   * topic, not the part of it that came.
   */
  @Test
  void aTopicCutShortIsNotNamed() throws Exception {
    ByteArrayOutputStream rest = new ByteArrayOutputStream();
    rest.write(0);
    rest.write(10); // a topic of 10 bytes ...
    rest.writeBytes("pla".getBytes(StandardCharsets.UTF_8)); // ... of which 3 came
    // the fixed header of a QoS 1 PUBLISH claiming 100 KB, then only those 5 bytes
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.write(0x32);
    long r = 100_000;
    do {
      int d = (int) (r % 128);
      r /= 128;
      wire.write(r > 0 ? d | 128 : d);
    } while (r > 0);
    wire.writeBytes(rest.toByteArray());
    MqttReadGate gate = new MqttReadGate(() -> MqttNotReadGateTest.FULL);
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(
            () -> readPacket(gate.watch(new ByteArrayInputStream(wire.toByteArray()))));
    assertThat(failed).isInstanceOf(MqttReadGate.NotRead.class);
    assertThat(((MqttReadGate.NotRead) failed).words).as("no topic named").doesNotContain(" on pla");
  }

  /** A source of {@code head}, then {@code zeros} zero bytes, then {@code tail}: it records the largest read. */
  static final class Generated extends InputStream {
    final byte[] head;
    final long zeros;
    final byte[] tail;
    long pos;
    int largestRead;

    Generated(byte[] head, long zeros, byte[] tail) {
      this.head = head;
      this.zeros = zeros;
      this.tail = tail;
    }

    long size() {
      return head.length + zeros + tail.length;
    }

    @Override
    public int read() {
      byte[] one = new byte[1];
      return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) {
      largestRead = Math.max(largestRead, len);
      if (pos >= size()) {
        return -1;
      }
      int n = (int) Math.min(len, size() - pos);
      for (int i = 0; i < n; i++, pos++) {
        b[off + i] =
            pos < head.length
                ? head[(int) pos]
                : pos < head.length + zeros ? 0 : tail[(int) (pos - head.length - zeros)];
      }
      return n;
    }
  }

  /**
   * A QoS 0 message of 100 MB the server can never take is read past, at most 8 KB at a time
   * (nothing of it kept); the client gets the next message, byte for byte.
   */
  @Test
  void aQos0MessageNeverToBeTakenIsReadPastAChunkAtATime() throws Exception {
    long body = 100L << 20;
    byte[] t = "plant/huge".getBytes(StandardCharsets.UTF_8);
    ByteArrayOutputStream rest = new ByteArrayOutputStream();
    rest.write(t.length >> 8);
    rest.write(t.length & 255);
    rest.write(t);
    long remaining = rest.size() + body;
    ByteArrayOutputStream head = new ByteArrayOutputStream();
    head.write(0x30);
    long r = remaining;
    do {
      int d = (int) (r % 128);
      r /= 128;
      head.write(r > 0 ? d | 128 : d);
    } while (r > 0);
    head.writeBytes(rest.toByteArray());
    byte[] next = publish("plant/next", 0, 10);
    Generated source = new Generated(head.toByteArray(), body, next);
    com.modcron.node.NodeMemory never =
        MqttNotReadGateTest.refusing(
            "'q' asked for 200 MB: more than this server " + Refusal.EVER + ".");
    MqttReadGate gate = new MqttReadGate(() -> null, () -> never, length -> 2 * length);
    InputStream watched = gate.watch(source);
    ByteArrayOutputStream got = new ByteArrayOutputStream();
    Throwable failed =
        org.assertj.core.api.Assertions.catchThrowable(
            () -> {
              byte[] some = new byte[64 * 1024];
              int n;
              while ((n = watched.read(some, 0, some.length)) >= 0) {
                got.write(some, 0, n);
              }
            });
    assertThat(failed).as("read past, not refused").isNull();
    assertThat(got.toByteArray()).as("the client gets the next message only").isEqualTo(next);
    assertThat(source.pos).as("all of it read past").isEqualTo(source.size());
    assertThat(source.largestRead)
        .as("read past a chunk at a time")
        .isLessThanOrEqualTo(8 * 1024);
  }

  /** A place that says the most it could ever give. */
  static final class Saying extends Place {
    Saying(long room) {
      super(room);
    }

    @Override
    public long capacity() {
      return room;
    }
  }

  /** What the client is asked to acknowledge, as "id:qos". */
  final java.util.List<String> acknowledged = new java.util.ArrayList<>();

  private InputStream watch(MqttReadGate gate, byte[] raw) {
    return gate.watch(
        new ByteArrayInputStream(raw), (id, qos) -> acknowledged.add(id + ":" + qos));
  }

  /** At the most the connection could ever get, a message is read; a byte more, read past. */
  @Test
  void aQos1MessageIsReadPastOnlyAboveTheMostTheConnectionCouldEverGet() throws Exception {
    byte[] large = publish("plant/large", 1, 100_000);
    long needs = 2 + "plant/large".length() + 2 + 100_000 + MqttReadGate.HELD_EXTRA_BYTES;
    MqttReadGate fits = new MqttReadGate(() -> new Saying(needs));
    assertThat(readPacket(watch(fits, large))).hasSize((int) (needs - MqttReadGate.HELD_EXTRA_BYTES));
    assertThat(acknowledged).isEmpty();

    Place small = new Saying(needs - 1);
    MqttReadGate gate = new MqttReadGate(() -> small);
    var said = new java.util.ArrayList<String>();
    gate.onNeverDropped = (topic, words) -> said.add(topic + "|" + words);
    byte[] next = publish("plant/s", 1, 10);
    byte[] both = new byte[large.length + next.length];
    System.arraycopy(large, 0, both, 0, large.length);
    System.arraycopy(next, 0, both, large.length, next.length);
    assertThat(readPacket(watch(gate, both))).as("the next packet").hasSize(2 + 7 + 2 + 10);
    assertThat(acknowledged).containsExactly("7:1");
    assertThat(small.held.get()).as("no room taken for it").isZero();
    assertThat(said).singleElement().satisfies(w -> assertThat(w).startsWith("plant/large|A message of "));
    assertThat(gate.refusals()).as("no connection closed for it").isZero();
  }

  /** Room other connections hold is "not now": the message stays at the broker, not dropped. */
  @Test
  void aQos1MessageThatWouldFitWithoutTheOthersIsNotReadAndNotAcknowledged() {
    Place p = new Saying(1 << 20);
    p.held.set(1 << 20);
    MqttReadGate gate = new MqttReadGate(() -> p);
    assertThatThrownBy(() -> readPacket(watch(gate, publish("plant/large", 1, 100_000))))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            e ->
                assertThat(e.words)
                    .contains("once the server's other connections give back enough room"));
    assertThat(acknowledged).isEmpty();
  }

  /** A connection that ends within a message read past leaves it at the broker, with no word. */
  @Test
  void aMessageCutShortWhileReadPastIsNotAcknowledged() throws Exception {
    MqttReadGate gate = new MqttReadGate(() -> new Saying(50_000));
    var said = new java.util.ArrayList<String>();
    gate.onNeverDropped = (topic, words) -> said.add(words);
    byte[] whole = publish("plant/large", 2, 100_000);
    byte[] cut = java.util.Arrays.copyOf(whole, whole.length - 1);
    assertThatThrownBy(() -> readPacket(watch(gate, cut))).isInstanceOf(java.io.EOFException.class);
    assertThat(acknowledged).isEmpty();
    assertThat(said).isEmpty();
  }

  /** Without a packet id there is nothing to acknowledge: the connection is closed, in words. */
  @Test
  void aMessageThatCanNeverFitWithoutAPacketIdClosesTheConnection() throws Exception {
    byte[] noId = publish("plant/large", 1, 100_000);
    int at = noId.length - 100_000 - 1;
    assertThat(noId[at]).as("the id's low byte").isEqualTo((byte) 7);
    noId[at] = 0;
    MqttReadGate gate = new MqttReadGate(() -> new Saying(50_000));
    assertThatThrownBy(() -> readPacket(watch(gate, noId)))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            e -> assertThat(e.words).contains(MqttReadGate.NOT_READ_NEVER_WORDS));
    assertThat(acknowledged).isEmpty();
  }

  /** Before the broker answered the connect nothing can be acknowledged: closed, and not read past. */
  @Test
  void aMessageThatCanNeverFitSentBeforeTheConnectIsAnsweredClosesTheConnection()
      throws Exception {
    MqttReadGate gate = new MqttReadGate(() -> new Saying(50_000));
    var notYet =
        new MqttReadGate.Acknowledger() {
          @Override
          public void acknowledge(int id, int qos) {
            acknowledged.add(id + ":" + qos);
          }

          @Override
          public boolean connected() {
            return false;
          }
        };
    var raw = new java.io.ByteArrayInputStream(publish("plant/large", 1, 100_000));
    assertThatThrownBy(() -> readPacket(gate.watch(raw, notYet))).isInstanceOf(MqttReadGate.NotRead.class);
    assertThat(acknowledged).isEmpty();
    assertThat(raw.available()).as("its body was not read").isGreaterThan(90_000);
  }

  /**
   * A topic said to be longer than the whole message: where the id would be is not known, and what
   * stands there must not be acknowledged as one.
   */
  @Test
  void aMessageThatCanNeverFitWhoseTopicIsLongerThanItselfClosesTheConnection() {
    byte[] body = new byte[60_000];
    java.util.Arrays.fill(body, (byte) 'x');
    body[0] = (byte) 0xFF;
    body[1] = (byte) 0xFF;
    MqttReadGate gate = new MqttReadGate(() -> new Saying(50_000));
    assertThatThrownBy(() -> readPacket(watch(gate, packet(0x32, body))))
        .isInstanceOfSatisfying(
            MqttReadGate.NotRead.class,
            e -> assertThat(e.words).contains(MqttReadGate.NOT_READ_NEVER_WORDS));
    assertThat(acknowledged).isEmpty();
  }

  /** A connection that can be given nothing at all: every message counted there is dropped, none waits. */
  @Test
  void whereTheConnectionCanBeGivenNothingAMessageIsAcknowledgedAndDropped() throws Exception {
    MqttReadGate gate = new MqttReadGate(() -> new Saying(0));
    byte[] large = publish("plant/large", 1, 20_000);
    byte[] next = publish("plant/s", 0, 10);
    byte[] both = new byte[large.length + next.length];
    System.arraycopy(large, 0, both, 0, large.length);
    System.arraycopy(next, 0, both, large.length, next.length);
    readPacket(watch(gate, both));
    assertThat(acknowledged).containsExactly("7:1");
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
