// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.DoubleSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A kept session's broker that sends the waiting message right after CONNACK (as Mosquitto does),
 * while this server has no room for it: the message is not read while the connection is still
 * being made. That is a message not read, said as one: not a broker that cannot be reached, no
 * second connect "already in progress", and the client stays at MQTT 3.1.1.
 */
class MqttConnectNotReadTest {

  /**
   * A broker stand-in: every CONNECT gets an accepted CONNACK with the session present (unless
   * {@link #sessionPresentAt} says not) and, at
   * once after it, a QoS 1 PUBLISH of {@code bodyBytes} on plant/a (the kept message). SUBSCRIBE
   * is granted, PINGREQ answered. It records each CONNECT's protocol level.
   */
  static final class AtOnceBroker implements AutoCloseable {
    /** What the stand-in writes at each CONNECT, in one write. */
    enum Order {
      /** CONNACK, then the kept message (as Mosquitto does). */
      CONNACK_THEN_KEPT,
      /**
       * A small QoS 0 message first (the node's flow is slow to take it, so Paho's callback thread
       * is busy), then CONNACK and the kept message: the connection closes, for the message not
       * read, after CONNACK was read and before the connect was completed for the node.
       */
      SMALL_CONNACK_KEPT,
      /** The kept message before CONNACK: closed, for the message not read, before CONNACK. */
      KEPT_THEN_CONNACK,
      /**
       * CONNACK and a small QoS 1 message (packet id 8) the node takes, then, 100 ms later, the kept
       * message (id 7), which is not read: at every connect.
       */
      SMALL_QOS1_THEN_KEPT,
      /**
       * At the first connect as {@link #SMALL_QOS1_THEN_KEPT}; at every later one CONNACK (session
       * present) and the small message again with dup=1 and the same packet id, as a broker sends
       * a message it has no PUBACK for, and nothing more.
       */
      SMALL_QOS1_THEN_KEPT_THEN_SMALL_AGAIN,
      /**
       * CONNACK and the small QoS 1 message (packet id 8); at every later connect CONNACK and the
       * small message again with dup=1: no kept message, the test ends connections ({@link
       * #cut}).
       */
      SMALL_THEN_SMALL_AGAIN,
      /**
       * CONNACK only. A PUBLISH from the client: at the first connection not acknowledged, and
       * the connection cut at once (lost in flight); at later ones acknowledged.
       */
      OUT_IN_FLIGHT,
      /**
       * QoS 2 (packet id 9): at the first connect a PUBLISH on plant/q1, at the second the PUBREL
       * again (the session: its PUBCOMP did not come), at later ones a new PUBLISH on plant/q2 with
       * the same id (the broker had the PUBCOMP). Each PUBREC is answered with a PUBREL.
       */
      QOS2,
      /**
       * CONNACK and what {@link #script} gives for that connect: the first packet with the CONNACK,
       * each further one 50 ms after the one before.
       */
      SCRIPTED
    }

    /** For {@link Order#SCRIPTED}: the packets connect number n (from 1) gets, or none. */
    volatile java.util.function.IntFunction<List<byte[]>> script = n -> List.of();

    /** A QoS 1 PUBLISH of {@code bodyBytes} with packet id {@code id}, the dup flag as given. */
    static byte[] publish(String topic, int id, boolean dup, int bodyBytes) throws IOException {
      byte[] p = MqttReadGateTest.publish(topic, 1, bodyBytes);
      p[p.length - bodyBytes - 2] = (byte) (id >> 8);
      p[p.length - bodyBytes - 1] = (byte) id;
      if (dup) {
        p[0] |= 0x08;
      }
      return p;
    }

    final ServerSocket server;
    final int bodyBytes;
    final Order order;
    final List<Integer> levels = new CopyOnWriteArrayList<>();
    final List<Long> connectTimes = new CopyOnWriteArrayList<>();
    /** Sockets that sent no CONNECT within 3 s: a client that connected and never wrote it. */
    final java.util.concurrent.atomic.AtomicInteger strays =
        new java.util.concurrent.atomic.AtomicInteger();
    /** Each PUBACK received, as "connect number:packet id" (connect numbers from 1). */
    final List<String> pubacks = new CopyOnWriteArrayList<>();
    /** Each PUBCOMP received, as "connect number:packet id". */
    final List<String> pubcomps = new CopyOnWriteArrayList<>();
    /** Each PUBLISH received from the client, as "connect number:dup" (dup 0 or 1). */
    final List<String> publishes = new CopyOnWriteArrayList<>();
    /**
     * Whether a message sent again (dup) is sent twice on that connection, 50 ms apart, as a broker
     * that resends on a timer before the PUBACK came (Moquette).
     */
    volatile boolean againTwice;
    /** Whether the CONNACK of connect number n (from 1) says the session is present. */
    volatile java.util.function.IntPredicate sessionPresentAt = n -> true;
    /** Whether a later connect n sends the small message again (dup), while it has no PUBACK. */
    volatile java.util.function.IntPredicate smallAgainAt = n -> true;
    /** How long after a CONNECT its CONNACK is written. */
    volatile long connackDelayMillis;
    /** Whether connect number n (from 1) answers a SUBSCRIBE (false: never a SUBACK). */
    volatile java.util.function.IntPredicate subackAt = n -> true;
    /** For {@link Order#SCRIPTED}: the later packets wait for this (null: they go 50 ms apart). */
    volatile java.util.concurrent.CountDownLatch laterGate;
    /** How long after writing what it sends at a connect the broker starts to read the client. */
    volatile long readDelayMillis;
    /** Whether a PUBACK that reaches connect number n is lost (not counted as read): a broker that never got it. */
    volatile java.util.function.IntPredicate pubackLostAt = n -> false;
    /** Whether a PUBREC on connect number n is answered with its PUBREL. */
    volatile java.util.function.IntPredicate pubrelAt = n -> true;
    /** Each PUBREC received, as "connect number:packet id". */
    final List<String> pubrecs = new CopyOnWriteArrayList<>();
    /** Written once, as the answer to the first PUBCOMP received (null: nothing). */
    volatile byte[] afterFirstPubcomp;
    /**
     * What a SUBSCRIBE is answered with in place of the granting SUBACK, from the connect number
     * and the SUBSCRIBE's two packet id bytes (null: the SUBACK).
     */
    volatile java.util.function.BiFunction<Integer, byte[], byte[]> subackInstead = (n, id) -> null;
    /** Each SUBSCRIBE received, as the connect number it came on. */
    final List<Integer> subscribes = new CopyOnWriteArrayList<>();
    /** The topic filter of each UNSUBSCRIBE received. */
    final List<String> unsubscribes = new CopyOnWriteArrayList<>();
    /** The sockets open now. */
    final List<Socket> open = new CopyOnWriteArrayList<>();

    /** Ends every connection open now, as a network loss does for the client. */
    void cut() {
      for (Socket s : open) {
        try {
          s.close();
        } catch (IOException e) {
          // closed
        }
      }
    }

    AtOnceBroker(int bodyBytes) throws IOException {
      this(bodyBytes, Order.CONNACK_THEN_KEPT);
    }

    AtOnceBroker(int bodyBytes, Order order) throws IOException {
      this.server = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
      this.bodyBytes = bodyBytes;
      this.order = order;
      Thread.ofVirtual().start(this::acceptLoop);
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    private void acceptLoop() {
      try {
        while (!server.isClosed()) {
          Socket s = server.accept();
          Thread.ofVirtual().start(() -> serve(s));
        }
      } catch (IOException e) {
        // closed
      }
    }

    private static byte[] body(InputStream in) throws IOException {
      int length = 0;
      int shift = 0;
      int b;
      do {
        b = in.read();
        if (b < 0) {
          throw new IOException("closed");
        }
        length |= (b & 0x7f) << shift;
        shift += 7;
      } while ((b & 0x80) != 0);
      return in.readNBytes(length);
    }

    private void serve(Socket s) {
      open.add(s);
      try (s) {
        InputStream in = s.getInputStream();
        OutputStream out = s.getOutputStream();
        s.setSoTimeout(3_000);
        try {
          if (in.read() < 0) {
            return; // CONNECT
          }
        } catch (java.net.SocketTimeoutException e) {
          strays.incrementAndGet();
          return;
        }
        s.setSoTimeout(0);
        byte[] connect = body(in);
        // variable header: protocol name (2 + n bytes), then the protocol level
        int nameLength = (connect[0] & 0xff) << 8 | connect[1] & 0xff;
        levels.add(connect[2 + nameLength] & 0xff);
        connectTimes.add(System.nanoTime());
        int number = levels.size();
        byte[] sentAgain = null;
        List<byte[]> later = new java.util.ArrayList<>();
        byte[] connack = {0x20, 0x02, (byte) (sessionPresentAt.test(number) ? 1 : 0), 0x00};
        byte[] kept = MqttReadGateTest.publish("plant/a", 1, bodyBytes);
        var all = new java.io.ByteArrayOutputStream();
        switch (order) {
          case CONNACK_THEN_KEPT -> {
            all.writeBytes(connack);
            all.writeBytes(kept);
          }
          case SMALL_CONNACK_KEPT -> {
            all.writeBytes(MqttReadGateTest.publish("plant/small", 0, 8));
            all.writeBytes(connack);
            all.writeBytes(kept);
          }
          case KEPT_THEN_CONNACK -> {
            all.writeBytes(kept);
            all.writeBytes(connack);
          }
          case OUT_IN_FLIGHT -> all.writeBytes(connack);
          case SCRIPTED -> {
            all.writeBytes(connack);
            List<byte[]> packets = script.apply(number);
            if (!packets.isEmpty()) {
              all.writeBytes(packets.get(0));
            }
            for (int i = 1; i < packets.size(); i++) {
              later.add(packets.get(i));
            }
          }
          case QOS2 -> {
            all.writeBytes(connack);
            if (number == 2) {
              all.writeBytes(new byte[] {0x62, 0x02, 0x00, 0x09}); // PUBREL again
            } else {
              byte[] q = MqttReadGateTest.publish(number == 1 ? "plant/q1" : "plant/q2", 2, 8);
              q[q.length - 8 - 1] = 9; // packet id 9
              all.writeBytes(q);
            }
          }
          case SMALL_QOS1_THEN_KEPT, SMALL_QOS1_THEN_KEPT_THEN_SMALL_AGAIN, SMALL_THEN_SMALL_AGAIN -> {
            all.writeBytes(connack);
            byte[] small = MqttReadGateTest.publish("plant/s", 1, 8);
            small[small.length - 8 - 1] = 8; // packet id 8 (the kept message has 7)
            boolean again = number > 1 && order != Order.SMALL_QOS1_THEN_KEPT;
            if (again) {
              small[0] |= 0x08; // dup
            }
            // a broker sends again only what it has no acknowledgement for
            if (!again
                || smallAgainAt.test(number) && pubacks.stream().noneMatch(p -> p.endsWith(":8"))) {
              all.writeBytes(small);
              if (again) {
                sentAgain = small;
              }
            }
          }
        }
        if (connackDelayMillis > 0) {
          try {
            Thread.sleep(connackDelayMillis); // a broker slow to answer the CONNECT
          } catch (InterruptedException e) {
            return;
          }
        }
        out.write(all.toByteArray()); // at once, in one write
        out.flush();
        for (byte[] p : later) {
          try {
            var gate = laterGate;
            if (gate != null) {
              gate.await(10, java.util.concurrent.TimeUnit.SECONDS);
            } else {
              Thread.sleep(50);
            }
          } catch (InterruptedException e) {
            return;
          }
          out.write(p);
          out.flush();
        }
        if (readDelayMillis > 0) {
          try {
            Thread.sleep(readDelayMillis); // what the client wrote meanwhile waits unread here
          } catch (InterruptedException e) {
            return;
          }
        }
        if (sentAgain != null && againTwice) {
          try {
            Thread.sleep(50);
          } catch (InterruptedException e) {
            return;
          }
          out.write(sentAgain); // the same, again, on this connection
          out.flush();
        }
        if (order == Order.SMALL_QOS1_THEN_KEPT
            || order == Order.SMALL_QOS1_THEN_KEPT_THEN_SMALL_AGAIN && number == 1) {
          try {
            Thread.sleep(100); // the node takes the small one first
          } catch (InterruptedException e) {
            return;
          }
          out.write(kept);
          out.flush();
        }
        while (true) {
          int first = in.read();
          if (first < 0) {
            return;
          }
          int type = first >> 4;
          byte[] b = body(in);
          if (type == 8) { // SUBSCRIBE: grant one filter at QoS 1
            subscribes.add(number);
            byte[] instead = subackInstead.apply(number, new byte[] {b[0], b[1]});
            if (instead != null) {
              out.write(instead);
              out.flush();
            } else if (subackAt.test(number)) {
              out.write(new byte[] {(byte) 0x90, 0x03, b[0], b[1], 0x01});
              out.flush();
            }
          } else if (type == 10) { // UNSUBSCRIBE of one filter
            unsubscribes.add(
                new String(b, 4, b.length - 4, java.nio.charset.StandardCharsets.UTF_8));
            out.write(new byte[] {(byte) 0xb0, 0x02, b[0], b[1]});
            out.flush();
          } else if (type == 12) { // PINGREQ
            out.write(new byte[] {(byte) 0xd0, 0x00});
            out.flush();
          } else if (type == 4) { // PUBACK
            if (!pubackLostAt.test(number)) {
              pubacks.add(number + ":" + ((b[0] & 0xff) << 8 | b[1] & 0xff));
            }
          } else if (type == 5) { // PUBREC: the PUBREL
            pubrecs.add(number + ":" + ((b[0] & 0xff) << 8 | b[1] & 0xff));
            if (pubrelAt.test(number)) {
              out.write(new byte[] {0x62, 0x02, b[0], b[1]});
              out.flush();
            }
          } else if (type == 7) { // PUBCOMP
            pubcomps.add(number + ":" + ((b[0] & 0xff) << 8 | b[1] & 0xff));
            byte[] next = afterFirstPubcomp;
            if (next != null) {
              afterFirstPubcomp = null;
              out.write(next);
              out.flush();
            }
          } else if (type == 3 && order == Order.OUT_IN_FLIGHT) { // PUBLISH from the client
            publishes.add(number + ":" + ((first & 0x08) != 0 ? 1 : 0));
            if (number == 1) {
              return; // lost in flight: never acknowledged
            }
            int topicLength = (b[0] & 0xff) << 8 | b[1] & 0xff;
            out.write(new byte[] {0x40, 0x02, b[2 + topicLength], b[3 + topicLength]});
            out.flush();
          }
        }
      } catch (IOException e) {
        // the connection ended
      } finally {
        open.remove(s);
      }
    }

    @Override
    public void close() throws IOException {
      server.close();
    }
  }

  DoubleSupplier savedJitter;
  long savedOwnRoomWait;
  AtOnceBroker broker;
  MqttIn node;
  TestHost<MqttIn.Config> host;

  @BeforeEach
  void start() throws Exception {
    savedJitter = MqttShared.jitter;
    savedOwnRoomWait = MqttReadGate.ownRoomWaitMillis;
    MqttShared.unitMillis = 50;
    MqttShared.jitter = () -> 1.0;
  }

  @AfterEach
  void stop() throws Exception {
    if (node != null) {
      node.stop(host);
    }
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    MqttShared.beforeAck = null;
    MqttShared.betweenAckCheckAndQueue = null;
    MqttShared.afterAck = null;
    MqttShared.beforeSessionForget = null;
    MqttShared.onArrived = null;
    firstTake = null;
    MqttReadGate.ownRoomWaitMillis = savedOwnRoomWait;
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    if (broker != null) {
      broker.close();
    }
  }

  @Test
  void aMessageNotReadRightAfterConnackIsSaidAsNotRead() throws Exception {
    broker = new AtOnceBroker(20 * 1024);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(64 * 1024); // other connections hold it all: the kept message is never read
    host = hostWith(share, 0);
    assertSaidAsNotRead(true);
  }

  /**
   * Always closed between CONNACK and the connect completed for the node: Paho's callback thread,
   * which completes the connect, is still in the flow's slow take of the small message when the
   * read gate closes the connection for the kept one.
   */
  @Test
  void aMessageNotReadBeforeTheConnectCompletesIsSaidAsNotRead() throws Exception {
    broker = new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_CONNACK_KEPT);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(63 * 1024); // room for the small message only, not for the kept one
    host = hostWith(share, 500);
    assertSaidAsNotRead(true);
  }

  /**
   * Closed before CONNACK: Paho connects again on its own at MQTT 3.1 (its fallback for a broker
   * that speaks only 3.1, kept: an upgrade never newly refuses a broker that worked), and that
   * connect is the node's own, not a broker that cannot be reached.
   */
  @Test
  void aMessageNotReadBeforeConnackIsSaidAsNotRead() throws Exception {
    broker = new AtOnceBroker(20 * 1024, AtOnceBroker.Order.KEPT_THEN_CONNACK);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(64 * 1024);
    host = hostWith(share, 0);
    assertSaidAsNotRead(false);
  }

  /**
   * A message there is no room for now, then a small one that is taken, then the first again and
   * still no room: that is a new episode and is said again.
   */
  @Test
  void aMessageNotReadIsSaidAgainOnceAMessageGotThroughInBetween() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    byte[] small = AtOnceBroker.publish("plant/s", 8, false, 8);
    byte[] large = AtOnceBroker.publish("plant/k", 9, false, 20 * 1024);
    broker.script = n -> n == 1 ? List.of(large) : n == 2 ? List.of(small, large) : List.of();
    broker.laterGate = new java.util.concurrent.CountDownLatch(1);
    var gate = broker.laterGate;
    MqttShared.afterAck = gate::countDown; // the large one comes once the small one was taken
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(63 * 1024); // room for the small message only
    host = hostWith(share, 0);
    MqttReadGate.ownRoomWaitMillis = 0;
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue("connected 3 times", () -> broker.levels.size() >= 3);
    String what = "levels " + broker.levels + ", pubacks " + broker.pubacks + ", log " + host.logLines;
    assertThat(host.emitted).as("the small one taken: " + what).hasSize(1);
    assertThat(host.logLines)
        .as("said for each episode: " + what)
        .filteredOn(l -> l.contains("was not read"))
        .hasSize(2);
  }

  /**
   * The connection takes its place in the share, the node lets go of it (its place given back),
   * and the connection's read gate then gets a QoS 1 message (as from a connect of Paho's own still
   * reading): it is not read. Only a server that cannot count reads uncounted; given back is not
   * that.
   */
  @Test
  void aMessageReadAfterThePlaceWasGivenBackIsNotRead() throws Exception {
    broker = new AtOnceBroker(1024);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024); // room: the kept message is read
    host = hostWith(share, 0);
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue("the kept message taken", () -> !host.emitted.isEmpty());
    Object connection = onlyConnection();
    node.stop(host);
    node = null;
    // the message can be taken before the connect is complete, and a stop does not wait for such a
    // connection: its place is given back only as its thread ends
    var ending = (Thread) field(connection, "thread");
    assertThat(ending.join(java.time.Duration.ofSeconds(30))).as("the connection ended").isTrue();
    MqttReadGate gate = (MqttReadGate) field(connection, "gate");
    long before = share.used.get();
    InputStream watched =
        gate.watch(new java.io.ByteArrayInputStream(MqttReadGateTest.publish("plant/b", 1, 20 * 1024)));
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> MqttReadGateTest.readPacket(watched))
        .as("a message after the place was given back")
        .isInstanceOf(MqttReadGate.NotRead.class);
    assertThat(share.used.get()).as("nothing taken from the share").isEqualTo(before);
  }

  /**
   * The plain failure the connect-time code must keep: a broker that cannot be reached (the port
   * refused) is said at once, and every try counts.
   */
  @Test
  void aBrokerThatCannotBeReachedIsSaidAtOnceAndEveryTryCounts() throws Exception {
    MqttShared.unitMillis = 100;
    int port = EmbeddedBroker.freePort(); // nothing listens
    host = new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", 0));
    host.services.put(
        "b", new MqttBroker("tcp://127.0.0.1:" + port, "refused", null, null, null, null, true));
    node = new MqttIn();
    long began = System.nanoTime();
    node.start(host);
    MqttNodesTest.awaitTrue(
        "the not-connected alarm",
        () -> host.alarm != null && host.alarm.startsWith("Not connected to the broker"));
    long ms = (System.nanoTime() - began) / 1_000_000;
    assertThat(ms).as("said within 3 s: " + host.alarms + ", log " + host.logLines).isLessThan(3_000);
    assertThat(host.alarm).contains("refused");
    MqttNodesTest.awaitTrue("three tries", () -> host.alarms.stream().anyMatch(a -> a.contains("(3 tries)")));
    ms = (System.nanoTime() - began) / 1_000_000;
    assertThat(ms).as("three tries within 5 s").isLessThan(5_000);
  }

  /**
   * The flow takes a message and the node acknowledges it only after the connection it came on
   * was closed for the next message, not read (before the node connects again). The next connect
   * still writes its CONNECT (in Paho 1.2.5 a PUBACK queued while not connected makes the next
   * connect's sender stop at once, so the CONNECT is never written and the broker drops the socket
   * after its own timeout), at MQTT 3.1.1, and every connect after it too.
   */
  @Test
  void anAcknowledgementAfterTheCloseLeavesTheNextConnectWritten() throws Exception {
    broker = new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_QOS1_THEN_KEPT);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(63 * 1024); // room for the small message only
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200; // the next connect 200 ms after the close
    MqttReadGate.ownRoomWaitMillis = 300;
    acknowledgeFirstAfterTheClose();
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 30_000;
    while (broker.levels.size() < 4 && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    Thread.sleep(3_500); // a socket that sends nothing is counted after 3 s
    String what =
        "levels " + broker.levels + ", strays " + broker.strays + ", pubacks " + broker.pubacks
            + ", log " + host.logLines;
    assertThat(broker.strays.get()).as("every connect writes its CONNECT: " + what).isZero();
    assertThat(broker.levels).as("connected again: " + what).hasSizeGreaterThanOrEqualTo(4);
    assertThat(broker.levels).as("MQTT 3.1.1 at every connect: " + what).containsOnly(4);
  }

  /**
   * A message taken whose acknowledgement could not go (its connection had closed) comes again on
   * the next connection of the same session with dup=1 and the same packet id: it is the same
   * message (MQTT 3.1.1 4.3.2: an id is not used again before its PUBACK). It is acknowledged and
   * not handed over again.
   */
  @Test
  void aMessageTakenAndSentAgainWithDupIsHandedOverOnceAndAcknowledged() throws Exception {
    broker =
        new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_QOS1_THEN_KEPT_THEN_SMALL_AGAIN);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(63 * 1024); // room for the small message only
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    MqttReadGate.ownRoomWaitMillis = 300;
    acknowledgeFirstAfterTheClose();
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 30_000;
    while (broker.pubacks.stream().noneMatch(p -> !p.startsWith("1:") && p.endsWith(":8"))
        && host.emitted.size() < 2
        && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    Thread.sleep(1_000); // a second hand-over would come now
    String what =
        "taken " + host.emitted.size() + ", pubacks " + broker.pubacks + ", levels "
            + broker.levels + ", strays " + broker.strays + ", log " + host.logLines;
    assertThat(host.emitted).as("handed over once: " + what).hasSize(1);
    assertThat(broker.pubacks)
        .as("acknowledged on a later connection: " + what)
        .anyMatch(p -> !p.startsWith("1:") && p.endsWith(":8"));
  }

  /**
   * As above, and the broker sends it again twice on the next connection (on a timer, before our
   * PUBACK came): the second is acknowledged too, and still not handed over.
   */
  @Test
  void aMessageSentAgainTwiceOnOneConnectionIsHandedOverOnce() throws Exception {
    broker =
        new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_QOS1_THEN_KEPT_THEN_SMALL_AGAIN);
    broker.againTwice = true;
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(63 * 1024); // room for the small message only
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    MqttReadGate.ownRoomWaitMillis = 300;
    acknowledgeFirstAfterTheClose();
    node = new MqttIn();
    node.start(host);
    waitFor(
        () -> broker.pubacks.stream().filter(p -> !p.startsWith("1:") && p.endsWith(":8")).count() >= 2
            || host.emitted.size() >= 2,
        30_000);
    Thread.sleep(1_000); // a second hand-over would come now
    String what =
        "taken " + host.emitted.size() + ", pubacks " + broker.pubacks + ", levels "
            + broker.levels + ", strays " + broker.strays + ", log " + host.logLines;
    assertThat(host.emitted).as("handed over once: " + what).hasSize(1);
    assertThat(broker.pubacks.stream().filter(p -> p.startsWith("2:") && p.endsWith(":8")))
        .as("both acknowledged on the next connection: " + what)
        .hasSize(2);
  }

  /**
   * The first acknowledgement waits until the node said a message not read (its connection is
   * closed) and 50 ms more; the next connect comes 200 ms after the close (unitMillis 200).
   */
  private void acknowledgeFirstAfterTheClose() {
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.beforeAck =
        () -> {
          if (!first.compareAndSet(false, true)) {
            return;
          }
          long until = System.currentTimeMillis() + 10_000;
          try {
            while (host.logLines.stream().noneMatch(l -> l.contains("was not read"))
                && System.currentTimeMillis() < until) {
              Thread.sleep(10);
            }
            Thread.sleep(50);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
  }

  /**
   * A message is taken and its acknowledgement queued while connected; right after, the next
   * message is one this server does not read, so the connection is closed (with that message's
   * body unread), and the acknowledgement never reaches the broker (lost with the close). The broker
   * sends the message again (dup) at the next connection of the session. From the packet that copy
   * cannot be told from a new message that used the id again behind the one not read, so it is
   * handed over again (a duplicate, never a loss) and acknowledged there.
   */
  @Test
  void aMessageWhosePubackWasLostWithACloseIsHandedOverAgainAndAcknowledged() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    byte[] small = AtOnceBroker.publish("plant/s", 8, false, 8);
    byte[] again = AtOnceBroker.publish("plant/s", 8, true, 8);
    byte[] large = AtOnceBroker.publish("plant/k", 9, false, 20 * 1024);
    broker.script = n -> n == 1 ? List.of(small, large) : n == 2 ? List.of(again) : List.of();
    broker.laterGate = new java.util.concurrent.CountDownLatch(1);
    broker.readDelayMillis = 300;
    broker.pubackLostAt = n -> n == 1; // lost with the close: the broker never had it
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(63 * 1024); // room for the small message only
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    MqttReadGate.ownRoomWaitMillis = 0;
    var gate = broker.laterGate;
    MqttShared.afterAck = gate::countDown; // the large one comes right after the PUBACK is queued
    node = new MqttIn();
    node.start(host);
    waitFor(() -> host.emitted.size() >= 2 && broker.pubacks.contains("2:8"), 30_000);
    Thread.sleep(500);
    String what =
        "taken " + host.emitted.size() + ", pubacks " + broker.pubacks + ", levels "
            + broker.levels + ", log " + host.logLines;
    assertThat(host.logLines).as("the large one was not read: " + what).anyMatch(l -> l.contains("was not read"));
    assertThat(host.emitted).as("handed over again, once more: " + what).hasSize(2);
    assertThat(broker.pubacks).as("acknowledged on the next connection: " + what).contains("2:8");
  }

  /**
   * Some brokers send an unacknowledged message again on the same connection, on a timer
   * (Moquette; others with an in-flight retry): here the copy (dup) comes right after the node
   * queued its PUBACK, before the broker read it. It is the same message, taken already: it is
   * acknowledged again and not handed over a second time, with a kept session or a clean one.
   */
  @org.junit.jupiter.params.ParameterizedTest(name = "kept session {0}")
  @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
  void aCopySentAgainOnTheSameConnectionRightAfterOurAcknowledgementIsNotTakenAgain(boolean keep)
      throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    byte[] small = AtOnceBroker.publish("plant/s", 8, false, 8);
    byte[] copy = AtOnceBroker.publish("plant/s", 8, true, 8);
    broker.script = n -> n == 1 ? List.of(small, copy) : List.of();
    broker.sessionPresentAt = n -> keep && n > 1;
    broker.laterGate = new java.util.concurrent.CountDownLatch(1);
    var gate = broker.laterGate;
    var acked = new java.util.concurrent.CountDownLatch(1);
    MqttShared.afterAck = acked::countDown;
    var ackedBefore = new java.util.concurrent.atomic.AtomicBoolean();
    int marker = 77; // an id no message has: the forget after this point clears it
    // the connect returns only once the first message is taken and its PUBACK queued (a broker
    // sends right after the CONNACK); the copy comes after what the connect forgets is forgotten
    MqttShared.beforeSessionForget =
        () -> {
          try {
            ackedBefore.set(acked.await(10, java.util.concurrent.TimeUnit.SECONDS));
            Object c = onlyConnection();
            synchronized (field(c, "arrivals")) {
              @SuppressWarnings("unchecked")
              var taken = (java.util.Set<Integer>) field(c, "takenNotAcked");
              taken.add(marker);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      Thread.sleep(200);
                    } catch (InterruptedException e) {
                      return;
                    }
                    gate.countDown();
                  });
        };
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20), 0, keep);
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubacks.stream().filter("1:8"::equals).count() >= 2 || host.emitted.size() >= 2, 10_000);
    Thread.sleep(500);
    String what = "taken " + host.emitted.size() + ", pubacks " + broker.pubacks + ", log " + host.logLines;
    assertThat(ackedBefore.get())
        .as("the first was acknowledged before what the connect forgets is forgotten: " + what)
        .isTrue();
    Object c = onlyConnection();
    synchronized (field(c, "arrivals")) {
      assertThat(((java.util.Set<?>) field(c, "takenNotAcked")).contains(marker))
          .as("forgotten after that point (the first connection has no session): " + what)
          .isFalse();
    }
    assertThat(host.emitted).as("handed over once: " + what).hasSize(1);
    assertThat(broker.pubacks).as("both acknowledged: " + what).containsExactly("1:8", "1:8");
  }

  /**
   * A clean session, and no room in the connections share when a message comes: it is acknowledged
   * and dropped (said as such). The broker sends it again on that connection (dup), before it read
   * that PUBACK, and now there is room. It was never taken: it is handed over, not acknowledged away
   * as a copy of one taken.
   */
  @Test
  void aCopyOfAMessageDroppedForWantOfRoomIsHandedOverWhenThereIsRoom() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    byte[] small = AtOnceBroker.publish("plant/s", 8, false, 8);
    byte[] copy = AtOnceBroker.publish("plant/s", 8, true, 8);
    broker.script = n -> n == 1 ? List.of(small, copy) : List.of();
    broker.sessionPresentAt = n -> false;
    broker.laterGate = new java.util.concurrent.CountDownLatch(1);
    var gate = broker.laterGate;
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(64 * 1024); // no room: the first is dropped
    host = hostWith(share, 0, false);
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubacks.contains("1:8"), 10_000); // the drop is acknowledged
    share.used.set(0); // room now
    gate.countDown(); // the copy comes
    waitFor(() -> host.emitted.size() >= 1 && broker.pubacks.size() >= 2, 10_000);
    Thread.sleep(500);
    String what = "taken " + host.emitted.size() + ", pubacks " + broker.pubacks + ", log " + host.logLines;
    assertThat(broker.levels).as("one connection: " + what).hasSize(1);
    assertThat(host.emitted).as("the copy handed over: " + what).hasSize(1);
    assertThat(broker.pubacks).as("both acknowledged: " + what).containsExactly("1:8", "1:8");
  }

  /**
   * A kept session: a QoS 2 message is taken and completed (PUBCOMP). The broker then uses its
   * packet id for a new QoS 2 message on the same connection (no dup: it had the PUBCOMP). That is
   * another message: it is handed over too, not acknowledged as if it were the first again.
   */
  @Test
  void aNewQos2MessageWithTheIdOfOneCompletedOnTheSameConnectionIsHandedOver() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    byte[] first = qos2("plant/q1", 9);
    byte[] next = qos2("plant/q2", 9);
    broker.script = n -> n == 1 ? List.of(first) : List.of();
    broker.afterFirstPubcomp = next; // the next one, with the same id, once the first is complete
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20), 0, true);
    node = new MqttIn();
    node.start(host);
    waitFor(() -> host.emitted.size() >= 2 && broker.pubcomps.size() >= 2, 10_000);
    Thread.sleep(500);
    String what =
        "taken " + host.emitted.size() + ", pubcomps " + broker.pubcomps + ", levels "
            + broker.levels + ", log " + host.logLines;
    assertThat(broker.levels).as("one connection: " + what).hasSize(1);
    assertThat(host.emitted).as("both handed over: " + what).hasSize(2);
    assertThat(broker.pubcomps).as("both completed: " + what).containsExactly("1:9", "1:9");
  }

  /** A QoS 2 PUBLISH of 8 bytes on {@code topic} with packet id {@code id}. */
  private static byte[] qos2(String topic, int id) throws IOException {
    byte[] p = MqttReadGateTest.publish(topic, 2, 8);
    p[p.length - 8 - 2] = (byte) (id >> 8);
    p[p.length - 8 - 1] = (byte) id;
    return p;
  }

  /**
   * The broker had our PUBACK for s and uses its packet id again for the next message, k, which
   * this server has no room to read: the connection is closed for it. At the next connection k
   * comes again with the dup flag and that same id. It is k, not s (the broker used the id again,
   * so it had s's PUBACK): it is handed over once there is room, not acknowledged as if it were s.
   */
  @Test
  void aMessageNotReadWhoseIdTheBrokerUsedAgainIsHandedOverWhenItComesAgain() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    byte[] small = AtOnceBroker.publish("plant/s", 5, false, 8);
    byte[] large = AtOnceBroker.publish("plant/k", 5, false, 20 * 1024);
    byte[] largeAgain = AtOnceBroker.publish("plant/k", 5, true, 20 * 1024);
    broker.script = n -> n == 1 ? List.of(small, large) : List.of(largeAgain);
    broker.laterGate = new java.util.concurrent.CountDownLatch(1);
    var gate = broker.laterGate;
    MqttShared.afterAck = gate::countDown; // k comes once s's PUBACK is queued
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(63 * 1024); // room for the small message only
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    MqttReadGate.ownRoomWaitMillis = 0;
    node = new MqttIn();
    node.start(host);
    waitFor(() -> host.logLines.stream().anyMatch(l -> l.contains("was not read")), 10_000);
    waitFor(() -> broker.pubacks.contains("1:5"), 5_000);
    share.used.set(0); // room now: k is read when it comes again
    waitFor(() -> host.emitted.size() >= 2, 20_000);
    Thread.sleep(500);
    String what =
        "taken " + host.emitted.size() + ", pubacks " + broker.pubacks + ", levels " + broker.levels
            + ", log " + host.logLines;
    assertThat(broker.pubacks).as("the broker had s's PUBACK: " + what).contains("1:5");
    assertThat(host.emitted).as("s and k, each once: " + what).hasSize(2);
  }

  /**
   * A new message (no dup) with the same packet id after our PUBACK: the broker had it and used the
   * id again. That is another message: it is handed over.
   */
  @Test
  void aNewMessageWithTheSameIdAfterOurAcknowledgementIsHandedOver() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    byte[] first = AtOnceBroker.publish("plant/s", 8, false, 8);
    byte[] next = AtOnceBroker.publish("plant/t", 8, false, 8);
    broker.script = n -> n == 1 ? List.of(first, next) : List.of();
    broker.laterGate = new java.util.concurrent.CountDownLatch(1);
    var gate = broker.laterGate;
    MqttShared.afterAck = gate::countDown;
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20), 0, true);
    node = new MqttIn();
    node.start(host);
    waitFor(() -> host.emitted.size() >= 2, 10_000);
    Thread.sleep(300);
    String what = "taken " + host.emitted.size() + ", pubacks " + broker.pubacks + ", log " + host.logLines;
    assertThat(host.emitted).as("both handed over: " + what).hasSize(2);
    assertThat(broker.pubacks).as("both acknowledged: " + what).containsExactly("1:8", "1:8");
  }

  /** Tests: runs once, as the flow takes the first message (then cleared). */
  volatile Runnable firstTake;

  /** Whether the one connection's Paho client has ended its connection (state DISCONNECTED). */
  private boolean pahoDisconnected() {
    try {
      Object c = field(onlyConnection(), "client");
      var comms = org.eclipse.paho.client.mqttv3.MqttAsyncClient.class.getDeclaredField("comms");
      comms.setAccessible(true);
      Object cc = comms.get(c);
      return (Boolean) cc.getClass().getMethod("isDisconnected").invoke(cc);
    } catch (Exception e) {
      return false;
    }
  }

  /** Waits until {@code condition} or {@code millis}; whether it holds. */
  private static boolean waitFor(java.util.function.BooleanSupplier condition, long millis) {
    long end = System.currentTimeMillis() + millis;
    try {
      while (!condition.getAsBoolean()) {
        if (System.currentTimeMillis() > end) {
          return false;
        }
        Thread.sleep(10);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
    return true;
  }

  /**
   * The connection is lost (the broker's end cut) after the checks that it is connected and
   * before the acknowledgement is queued, as a network loss can: Paho queues it after it cleared
   * its queue. The next connect still writes its CONNECT at MQTT 3.1.1, and the message, sent
   * again with dup=1, is acknowledged there and not handed over again.
   */
  @Test
  void anAcknowledgementQueuedAsTheConnectionIsLostLeavesTheNextConnectWritten()
      throws Exception {
    broker = new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_THEN_SMALL_AGAIN);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.betweenAckCheckAndQueue =
        () -> {
          if (first.compareAndSet(false, true)) {
            broker.cut();
            waitFor(this::pahoDisconnected, 5_000);
          }
        };
    node = new MqttIn();
    node.start(host);
    waitFor(
        () -> broker.levels.size() >= 3 || broker.pubacks.stream().anyMatch(p -> !p.startsWith("1:")),
        30_000);
    Thread.sleep(3_500); // a socket that sends nothing is counted after 3 s
    String what =
        "taken " + host.emitted.size() + ", levels " + broker.levels + ", strays " + broker.strays
            + ", pubacks " + broker.pubacks + ", log " + host.logLines;
    assertThat(broker.strays.get()).as("every connect writes its CONNECT: " + what).isZero();
    assertThat(broker.levels).as("MQTT 3.1.1 at every connect: " + what).containsOnly(4);
    assertThat(host.emitted).as("handed over once: " + what).hasSize(1);
    assertThat(broker.pubacks)
        .as("acknowledged on a later connection: " + what)
        .anyMatch(p -> !p.startsWith("1:") && p.endsWith(":8"));
  }

  /**
   * The connection closes for a message not read while the message before it is being
   * acknowledged: the close has begun (the read gate decided) when the acknowledgement is
   * checked. No acknowledgement is queued once the close has begun (it would be queued after
   * Paho ended the connection), the next connect is written, and the message, sent again on the
   * next connection, is acknowledged there and handed over once.
   */
  @Test
  void noAcknowledgementIsQueuedOnceTheCloseForAMessageNotReadHasBegun() throws Exception {
    broker =
        new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_QOS1_THEN_KEPT_THEN_SMALL_AGAIN);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(63 * 1024); // room for the small message only
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    MqttReadGate.ownRoomWaitMillis = 300;
    var begun = new java.util.concurrent.CountDownLatch(1);
    var queuedAfterTheClose = new java.util.concurrent.atomic.AtomicBoolean();
    firstTake =
        () -> {
          // the read gate's step before it closes: what the node does there, then "begun", and
          // 300 ms before the gate closes the connection
          try {
            var gate = (MqttReadGate) field(onlyConnection(), "gate");
            Runnable own = gate.beforeNotRead;
            gate.beforeNotRead =
                () -> {
                  if (own != null) {
                    own.run();
                  }
                  begun.countDown();
                  try {
                    Thread.sleep(300);
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                };
          } catch (Exception e) {
            throw new AssertionError(e);
          }
        };
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.beforeAck =
        () -> {
          if (first.compareAndSet(false, true)) {
            try {
              begun.await(10, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };
    MqttShared.betweenAckCheckAndQueue =
        () -> {
          if (begun.getCount() == 0 && waitFor(this::pahoDisconnected, 1_000)) {
            queuedAfterTheClose.set(true);
          }
        };
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubacks.stream().anyMatch(p -> p.endsWith(":8")), 30_000);
    Thread.sleep(3_500); // a socket that sends nothing is counted after 3 s
    String what =
        "taken " + host.emitted.size() + ", levels " + broker.levels + ", strays " + broker.strays
            + ", pubacks " + broker.pubacks + ", log " + host.logLines;
    assertThat(begun.getCount()).as("the close began during the acknowledgement: " + what).isZero();
    assertThat(queuedAfterTheClose.get())
        .as("no acknowledgement queued after its connection closed: " + what)
        .isFalse();
    assertThat(broker.strays.get()).as("every connect writes its CONNECT: " + what).isZero();
    assertThat(broker.levels).as("MQTT 3.1.1 at every connect: " + what).containsOnly(4);
    assertThat(host.emitted).as("handed over once: " + what).hasSize(1);
    assertThat(broker.pubacks).as("acknowledged: " + what).anyMatch(p -> p.endsWith(":8"));
  }

  /**
   * The broker sends the message again (dup) on the next connection while the flow is still
   * taking it from the connection before: it is not handed over again, and once taken it is
   * acknowledged on the new connection.
   */
  @Test
  void aMessageSentAgainWhileStillBeingTakenIsAcknowledgedOnTheNewConnection() throws Exception {
    broker = new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_THEN_SMALL_AGAIN);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    firstTake =
        () -> {
          broker.cut();
          waitFor(() -> broker.levels.size() >= 2, 10_000);
          try {
            Thread.sleep(500); // the message sent again has come
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubacks.stream().anyMatch(p -> p.startsWith("2:")), 20_000);
    Thread.sleep(1_000);
    String what =
        "taken " + host.emitted.size() + ", levels " + broker.levels + ", pubacks "
            + broker.pubacks + ", log " + host.logLines;
    assertThat(host.emitted).as("handed over once: " + what).hasSize(1);
    assertThat(broker.pubacks).as("acknowledged on the new connection: " + what).contains("2:8");
  }

  /**
   * As above, but the flow refuses it until that next connection is lost too: it was not taken
   * there, so it is not acknowledged there; it is taken and acknowledged on a later one, once.
   */
  @Test
  void aMessageSentAgainAndNotTakenOnThatConnectionIsNotAcknowledgedThere() throws Exception {
    broker = new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_THEN_SMALL_AGAIN);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    host.emitRefusal = new com.modcron.node.Overloaded("busy");
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> broker.levels.size() >= 1, 10_000)).isTrue();
    Thread.sleep(500); // offered, refused
    broker.cut();
    assertThat(waitFor(() -> broker.levels.size() >= 2, 10_000)).isTrue();
    Thread.sleep(500); // sent again, still refused
    broker.cut();
    assertThat(waitFor(() -> broker.levels.size() >= 3, 10_000)).isTrue();
    Thread.sleep(300);
    host.emitRefusal = null;
    waitFor(() -> broker.pubacks.stream().anyMatch(p -> p.endsWith(":8")), 20_000);
    Thread.sleep(1_000);
    String what =
        "taken " + host.emitted.size() + ", levels " + broker.levels + ", pubacks "
            + broker.pubacks + ", log " + host.logLines;
    assertThat(host.emitted).as("handed over once: " + what).hasSize(1);
    assertThat(broker.pubacks).as("not acknowledged where it was not taken: " + what)
        .noneMatch(p -> p.startsWith("1:") || p.startsWith("2:"));
    assertThat(broker.pubacks).as("acknowledged once taken: " + what).anyMatch(p -> p.endsWith(":8"));
  }

  /**
   * QoS 2: the connection is lost (cut) after the acknowledgement's checks, before its PUBCOMP is
   * queued. The message is handed over once; the broker's PUBREL sent again on the next
   * connection is answered (Paho itself, it has forgotten the message) and the next CONNECT is
   * written. A new message the broker then sends with the same packet id is handed over: a PUBCOMP
   * taken out before a connect is not remembered as a message taken.
   */
  @Test
  void aQos2MessageWhosePubcompWasLostIsHandedOverOnceAndItsIdIsFreeAgain() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.QOS2);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.betweenAckCheckAndQueue =
        () -> {
          if (first.compareAndSet(false, true)) {
            broker.cut();
            waitFor(this::pahoDisconnected, 5_000);
          }
        };
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubcomps.stream().anyMatch(p -> p.startsWith("2:")), 30_000);
    Thread.sleep(1_000);
    String what =
        "taken " + host.emitted.size() + ", levels " + broker.levels + ", strays " + broker.strays
            + ", pubcomps " + broker.pubcomps + ", log " + host.logLines;
    assertThat(broker.pubcomps).as("the PUBREL sent again is answered: " + what).contains("2:9");
    assertThat(host.emitted).as("handed over once: " + what).hasSize(1);
    broker.cut(); // the broker had the PUBCOMP: it may use id 9 again, for a new message
    waitFor(() -> host.emitted.size() >= 2, 20_000);
    Thread.sleep(500);
    what =
        "taken " + host.emitted.size() + ", levels " + broker.levels + ", strays " + broker.strays
            + ", pubcomps " + broker.pubcomps + ", log " + host.logLines;
    assertThat(host.emitted).as("the new message with that id is handed over: " + what).hasSize(2);
    assertThat(broker.strays.get()).as("every connect writes its CONNECT: " + what).isZero();
    assertThat(broker.levels).as("MQTT 3.1.1 at every connect: " + what).containsOnly(4);
  }

  /**
   * The broker no longer had the session at the connect after the message was taken (the CONNACK
   * says it is not present), and on the session it starts a message with that packet id comes
   * later, flagged dup: not the one taken on the session before, so it is handed over. What was taken on the session before is forgotten at that connect.
   */
  @Test
  void aSessionTheBrokerNoLongerHadForgetsWhatWasTakenOnIt() throws Exception {
    broker = new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_THEN_SMALL_AGAIN);
    broker.sessionPresentAt = n -> n != 2; // the broker lost the session once
    broker.smallAgainAt = n -> n >= 3; // nothing at the connect that had no session
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.betweenAckCheckAndQueue =
        () -> {
          if (first.compareAndSet(false, true)) {
            broker.cut(); // its PUBACK left, taken out before the next connect
            waitFor(this::pahoDisconnected, 5_000);
          }
        };
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> broker.levels.size() >= 2 && !broker.open.isEmpty(), 20_000)).isTrue();
    Thread.sleep(500); // connected without the session; nothing comes
    broker.cut();
    waitFor(() -> host.emitted.size() >= 2, 20_000);
    Thread.sleep(500);
    String what =
        "taken " + host.emitted.size() + ", levels " + broker.levels + ", pubacks "
            + broker.pubacks + ", log " + host.logLines;
    assertThat(broker.levels).as("a third connect: " + what).hasSizeGreaterThanOrEqualTo(3);
    assertThat(host.emitted).as("the message of the new session is handed over: " + what).hasSize(2);
  }

  /**
   * A message with the dup flag on a connection whose CONNACK says the session is not present: the
   * broker has no session, so it is not the one taken before (whatever its flag says), and is
   * handed over.
   */
  @Test
  void aMessageWithTheDupFlagWithoutTheSessionIsHandedOver() throws Exception {
    broker = new AtOnceBroker(20 * 1024, AtOnceBroker.Order.SMALL_THEN_SMALL_AGAIN);
    broker.sessionPresentAt = n -> n == 1;
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    firstTake =
        () -> {
          broker.cut();
          waitFor(() -> broker.levels.size() >= 2, 10_000);
          try {
            Thread.sleep(500); // the message with dup has come on the connection without session
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    node = new MqttIn();
    node.start(host);
    waitFor(() -> host.emitted.size() >= 2, 20_000);
    Thread.sleep(500);
    String what =
        "taken " + host.emitted.size() + ", levels " + broker.levels + ", pubacks "
            + broker.pubacks + ", log " + host.logLines;
    assertThat(host.emitted).as("handed over, not taken as the one before: " + what).hasSize(2);
  }

  /**
   * QoS 2: the message is taken after its connection was lost, so its PUBCOMP could not go; the
   * broker's PUBREL on the next connection of the session gives it to the node again from the
   * client's own store, without the dup flag. Only its id says it is the same: it is completed
   * there and not handed over again.
   */
  @Test
  void aQos2MessageTakenAfterItsConnectionWasLostIsNotHandedOverAgainAtThePubrel() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.QOS2);
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.beforeAck =
        () -> {
          if (first.compareAndSet(false, true)) {
            broker.cut(); // before the checks: not connected, nothing queued, the store keeps it
            waitFor(this::pahoDisconnected, 5_000);
          }
        };
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubcomps.stream().anyMatch(p -> p.startsWith("2:")), 30_000);
    Thread.sleep(1_000);
    String what =
        "taken " + host.emitted.size() + ", levels " + broker.levels + ", pubcomps "
            + broker.pubcomps + ", log " + host.logLines;
    assertThat(broker.pubcomps).as("completed on the next connection: " + what).contains("2:9");
    assertThat(host.emitted).as("handed over once: " + what).hasSize(1);
  }

  /** A broker slower to answer the CONNECT than a second, and well within the bound: connected. */
  @Test
  void aConnectAnsweredAfterThreeSecondsIsMade() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.OUT_IN_FLIGHT);
    broker.connackDelayMillis = 3_000;
    host = hostWith(new MqttNotReadLossTest.CountedShare(64 * 1024), 0);
    node = new MqttIn();
    node.start(host);
    waitFor(() -> host.logLines.stream().anyMatch(l -> l.contains("Connected to ")), 12_000);
    String what = "levels " + broker.levels + ", log " + host.logLines;
    assertThat(host.logLines).as("connected: " + what).anyMatch(l -> l.contains("Connected to "));
    assertThat(host.logLines).as("no try failed: " + what).noneMatch(l -> l.contains("No connection to "));
    assertThat(broker.levels).as("one connect: " + what).hasSize(1);
  }

  /**
   * A broker that answers the CONNECT only after the node's bound (15 s): the next connect finds
   * that one still being made and waits for it (not a broker not reached, no second connect), and
   * once it got through the node is connected on it.
   */
  @Test
  void aConnectStillBeingMadePastTheBoundIsWaitedForAndThenUsed() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.OUT_IN_FLIGHT);
    broker.connackDelayMillis = 16_500;
    host = hostWith(new MqttNotReadLossTest.CountedShare(64 * 1024), 0);
    MqttShared.unitMillis = 200;
    node = new MqttIn();
    node.start(host);
    waitFor(() -> host.logLines.stream().anyMatch(l -> l.contains("Connected to ")), 40_000);
    Thread.sleep(500);
    String what = "levels " + broker.levels + ", log " + host.logLines;
    assertThat(host.logLines).as("connected: " + what).anyMatch(l -> l.contains("Connected to "));
    assertThat(host.logLines)
        .as("the connect in progress waited for, not said as a failure: " + what)
        .noneMatch(l -> l.contains("already in progress"));
    assertThat(broker.levels).as("one connect, the one made: " + what).hasSize(1);
  }

  /** Ends the connection open now and waits until connect number n is open, and 300 ms more. */
  private void cutTo(int n) throws Exception {
    broker.cut();
    assertThat(waitFor(() -> broker.levels.size() >= n && !broker.open.isEmpty(), 15_000))
        .as("connect " + n + ": levels " + broker.levels)
        .isTrue();
    Thread.sleep(300);
  }

  /** The first acknowledgement is lost: the connection is cut after its checks, before it is queued. */
  private void loseTheFirstAcknowledgement() {
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.betweenAckCheckAndQueue =
        () -> {
          if (first.compareAndSet(false, true)) {
            broker.cut();
            waitFor(this::pahoDisconnected, 5_000);
          }
        };
  }

  private String seen() {
    return "taken " + host.emitted.size() + ", levels " + broker.levels + ", strays "
        + broker.strays + ", pubacks " + broker.pubacks + ", used " + share.used + ", log "
        + host.logLines;
  }

  MqttNotReadLossTest.CountedShare share;

  /**
   * An id matched as sent again on one connection, and acknowledged there: the broker had that
   * PUBACK and uses the id for a new message, whose first send is lost with its connection; sent
   * again (dup) on a later connection, it is handed over. What matched on a connection does not
   * carry to the next one.
   */
  @Test
  void anIdMatchedOnOneConnectionAndUsedForANewMessageLaterIsHandedOver() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> {
          try {
            return switch (n) {
              case 1 -> List.of(AtOnceBroker.publish("plant/s", 8, false, 8));
              case 2 -> List.of(AtOnceBroker.publish("plant/s", 8, true, 8)); // matched, acknowledged
              case 4 -> List.of(AtOnceBroker.publish("plant/n", 8, true, 8)); // the new one, again
              default -> List.of(); // 3: the new one's first send, lost with the connection
            };
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        };
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    loseTheFirstAcknowledgement();
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> broker.pubacks.contains("2:8"), 15_000)).as(seen()).isTrue();
    cutTo(3);
    cutTo(4);
    waitFor(() -> host.emitted.size() >= 2, 10_000);
    Thread.sleep(500);
    assertThat(host.emitted).as("the old one once, the new one once: " + seen()).hasSize(2);
    assertThat(broker.pubacks).as(seen()).contains("4:8");
  }

  /**
   * A new message (no dup flag) with an id left from the connection before is handed over and the
   * id forgotten: when that new message comes again later (dup), it is handed over, not taken for
   * the old one.
   */
  @Test
  void aNewMessageWithAnIdLeftFromBeforeIsHandedOverAndTheIdForgotten() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> {
          try {
            return switch (n) {
              case 1 -> List.of(AtOnceBroker.publish("plant/s", 8, false, 8));
              case 2 -> List.of(AtOnceBroker.publish("plant/n", 8, false, 8)); // new, the id again
              case 4 -> List.of(AtOnceBroker.publish("plant/m", 8, true, 8)); // another, again
              default -> List.of();
            };
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        };
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    loseTheFirstAcknowledgement();
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> host.emitted.size() >= 2, 15_000)).as(seen()).isTrue();
    Thread.sleep(300);
    cutTo(3);
    cutTo(4);
    waitFor(() -> host.emitted.size() >= 3, 10_000);
    Thread.sleep(500);
    assertThat(host.emitted).as("each of the three once: " + seen()).hasSize(3);
  }

  /**
   * A clean session: nothing taken is remembered across connections, so a message with the dup
   * flag and an id the node is still taking from the connection before is a message of the new
   * session, handed over (even from a broker that says the session is present).
   */
  @Test
  void withACleanSessionAMessageWithTheDupFlagIsHandedOver() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> {
          try {
            return List.of(AtOnceBroker.publish("plant/s", 8, n > 1, 8));
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        };
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0, false);
    MqttShared.unitMillis = 200;
    firstTake =
        () -> {
          broker.cut();
          waitFor(() -> broker.levels.size() >= 2, 10_000);
          try {
            Thread.sleep(500); // the message with dup has come
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    node = new MqttIn();
    node.start(host);
    waitFor(() -> host.emitted.size() >= 2, 15_000);
    Thread.sleep(300);
    assertThat(host.emitted).as("handed over: " + seen()).hasSizeGreaterThanOrEqualTo(2);
  }

  /**
   * A large message (it holds room in the connections share) taken, its acknowledgement lost, and
   * sent again on the next connection: acknowledged and not handed over, and the room it took
   * there is given back.
   */
  @Test
  void aLargeMessageSentAgainAfterItWasTakenGivesItsRoomBack() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> {
          try {
            return List.of(AtOnceBroker.publish("plant/s", 8, n > 1, 20 * 1024));
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        };
    share = new MqttNotReadLossTest.CountedShare(256 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    loseTheFirstAcknowledgement();
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> broker.pubacks.contains("2:8"), 15_000)).as(seen()).isTrue();
    waitFor(() -> share.used.get() == 0, 3_000);
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
    assertThat(share.used.get()).as("nothing held once it was acknowledged: " + seen()).isZero();
  }

  /**
   * As above, sent again while the node is still taking it from the connection before: the room
   * the second copy took is given back at once, and none is left once it is taken.
   */
  @Test
  void aLargeMessageSentAgainWhileStillBeingTakenGivesTheSecondCopysRoomBack() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> {
          try {
            return List.of(AtOnceBroker.publish("plant/s", 8, n > 1, 20 * 1024));
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        };
    share = new MqttNotReadLossTest.CountedShare(256 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    firstTake =
        () -> {
          broker.cut();
          waitFor(() -> broker.levels.size() >= 2, 10_000);
          try {
            Thread.sleep(500); // the second copy has come
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> broker.pubacks.contains("2:8"), 15_000)).as(seen()).isTrue();
    waitFor(() -> share.used.get() == 0, 3_000);
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
    assertThat(share.used.get()).as("nothing held once it was taken: " + seen()).isZero();
  }

  /**
   * Sent again while the node is still taking it from the connection before, then once more on
   * that connection without the dup flag (a broker resending on a timer): the id is the one
   * still being taken (MQTT 3.1.1 4.3.2), so it is handed over once and acknowledged once there.
   */
  @Test
  void aMessageSentAgainTwiceWhileStillBeingTakenIsHandedOverOnce() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> {
          try {
            return n == 1
                ? List.of(AtOnceBroker.publish("plant/s", 8, false, 8))
                : List.of(
                    AtOnceBroker.publish("plant/s", 8, true, 8),
                    AtOnceBroker.publish("plant/s", 8, false, 8));
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        };
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    firstTake =
        () -> {
          broker.cut();
          waitFor(() -> broker.levels.size() >= 2, 10_000);
          try {
            Thread.sleep(500); // both copies have come
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> broker.pubacks.contains("2:8"), 15_000)).as(seen()).isTrue();
    Thread.sleep(1_000);
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
  }

  /**
   * Sent again while the node is still being offered it from the connection before, and the flow
   * refuses it a while: it is still offered (its acknowledgement now belongs to the new
   * connection), taken once, and acknowledged there.
   */
  @Test
  void aMessageSentAgainWhileRefusedIsStillOfferedAndAcknowledgedOnTheNewConnection()
      throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> {
          try {
            return List.of(AtOnceBroker.publish("plant/s", 8, n > 1, 8));
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        };
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    firstTake =
        () -> {
          broker.cut();
          waitFor(() -> broker.levels.size() >= 2, 10_000);
          try {
            Thread.sleep(500); // sent again: its acknowledgement moves to this connection
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          host.emitRefusal = new com.modcron.node.Overloaded("busy"); // this offer is refused
        };
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> host.emitRefusal != null, 15_000)).isTrue();
    Thread.sleep(1_000); // offered again, refused
    host.emitRefusal = null;
    waitFor(() -> broker.pubacks.contains("2:8"), 10_000);
    Thread.sleep(300);
    assertThat(host.emitted).as("taken once: " + seen()).hasSize(1);
    assertThat(broker.pubacks).as("acknowledged on the new connection: " + seen()).contains("2:8");
    assertThat(broker.levels).as("no further connect needed: " + seen()).hasSize(2);
  }

  /**
   * With a kept session a small message that finds no room is not read, at any number of connects,
   * and never acknowledged: once there is room the broker's resend is handed over, once.
   */
  @Test
  void aSmallMessageNotReadForWantOfRoomIsHandedOverOnceThereIsRoom() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> {
          try {
            return broker.pubacks.isEmpty()
                ? List.of(AtOnceBroker.publish("plant/s", 8, n > 1, 8))
                : List.of();
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        };
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(64 * 1024); // other connections hold it all
    host = hostWith(share, 0);
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> broker.levels.size() >= 3, 15_000)).as(seen()).isTrue();
    assertThat(broker.pubacks).as("not acknowledged: " + seen()).isEmpty();
    share.used.set(0);
    assertThat(waitFor(() -> broker.pubacks.size() == 1, 15_000)).as(seen()).isTrue();
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
  }

  /** Whether a PUBACK waits in the one connection's Paho queue of flows now. */
  private boolean pubackQueued() {
    try {
      var flows = MqttShared.pahoPendingFlows(
          (org.eclipse.paho.client.mqttv3.MqttAsyncClient) field(onlyConnection(), "client"));
      if (flows == null) {
        return false;
      }
      synchronized (flows) {
        return flows.stream()
            .anyMatch(f -> f instanceof org.eclipse.paho.client.mqttv3.internal.wire.MqttPubAck);
      }
    } catch (Exception e) {
      return false;
    }
  }

  /** Watches the queue of flows for {@code millis} on its own thread; true in the flag if a PUBACK waited. */
  private void watchForAQueuedPuback(java.util.concurrent.atomic.AtomicBoolean seen, long millis) {
    Thread.ofVirtual()
        .start(
            () -> {
              long until = System.currentTimeMillis() + millis;
              while (System.currentTimeMillis() < until) {
                if (pubackQueued()) {
                  seen.set(true);
                }
                try {
                  Thread.sleep(2);
                } catch (InterruptedException e) {
                  return;
                }
              }
            });
  }

  /**
   * The client's acknowledgements fail for {@code millis} (Paho's internal callback taken away, so
   * the acknowledgement throws), as a client being closed does; then they work again.
   */
  private void acknowledgementsFailFor(long millis) {
    try {
      Object client = field(onlyConnection(), "client");
      var commsField = org.eclipse.paho.client.mqttv3.MqttAsyncClient.class.getDeclaredField("comms");
      commsField.setAccessible(true);
      Object comms = commsField.get(client);
      var callback = comms.getClass().getDeclaredField("callback");
      callback.setAccessible(true);
      Object kept = callback.get(comms);
      callback.set(comms, null);
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  Thread.sleep(millis);
                  callback.set(comms, kept);
                } catch (Exception e) {
                  throw new AssertionError(e);
                }
              });
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  /**
   * As {@link #sentAgainLater}, the message 150 ms after the CONNACK: the node's subscribe on that
   * connection is done by then (the client's acknowledgements are made to fail only around the
   * message, not while the connection's own thread uses the client).
   */
  private static List<byte[]> sentAgainLaterAfterTheSubscribe(int n) {
    List<byte[]> p = new java.util.ArrayList<>(List.of(new byte[0], new byte[0], new byte[0]));
    p.addAll(sentAgainLater(n));
    return p;
  }

  /** The packets of a message 8 taken on connect 1 and sent again (dup) at every later connect. */
  private static List<byte[]> sentAgainLater(int n) {
    try {
      return List.of(AtOnceBroker.publish("plant/s", 8, n > 1, 8));
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  /**
   * The client is not connected when a taken message is acknowledged (the connection was lost
   * just before): nothing is queued in Paho's queue of flows (there it would stop the next
   * connect's CONNECT), and the message, sent again on the next connection, is acknowledged there
   * and not handed over again.
   */
  @Test
  void noAcknowledgementIsQueuedWhileTheClientIsNotConnected() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script = MqttConnectNotReadTest::sentAgainLater;
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 1000; // the next connect at least a second after the loss
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    var queued = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.beforeAck =
        () -> {
          if (first.compareAndSet(false, true)) {
            broker.cut();
            waitFor(this::pahoDisconnected, 5_000);
          }
        };
    var after = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.afterAck =
        () -> {
          if (after.compareAndSet(false, true) && pubackQueued()) {
            queued.set(true);
          }
        };
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubacks.stream().anyMatch(p -> p.startsWith("2:")), 20_000);
    Thread.sleep(500);
    MqttShared.afterAck = null;
    assertThat(after.get()).as("acknowledged once: " + seen()).isTrue();
    assertThat(queued.get()).as("no PUBACK queued while not connected: " + seen()).isFalse();
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
    assertThat(broker.pubacks).as("acknowledged on the next connection: " + seen()).contains("2:8");
  }

  /**
   * A message taken on a connection that was lost while it was taken, with the next connection
   * already up: it is not acknowledged on that connection (it never came there); the broker sends
   * it again on a later one, where it is acknowledged and not handed over again.
   */
  @Test
  void aMessageOfAConnectionBeforeIsNotAcknowledgedOnTheNextOne() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script = n -> n == 2 ? List.of() : sentAgainLater(n);
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    firstTake =
        () -> {
          broker.cut();
          waitFor(() -> broker.levels.size() >= 2 && !broker.open.isEmpty(), 10_000);
          try {
            Thread.sleep(500); // the next connection is up
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> host.emitted.size() >= 1, 15_000)).as(seen()).isTrue();
    Thread.sleep(500);
    assertThat(broker.pubacks).as("not acknowledged where it did not come: " + seen()).isEmpty();
    cutTo(3);
    waitFor(() -> broker.pubacks.contains("3:8"), 10_000);
    Thread.sleep(300);
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
    assertThat(broker.pubacks).as(seen()).containsExactly("3:8");
  }

  /**
   * A taken message whose acknowledgement fails (the client throws): remembered, so when the
   * broker sends it again on the next connection it is acknowledged there and not handed over.
   */
  @Test
  void aTakenMessageWhoseAcknowledgementFailedIsAcknowledgedWhenSentAgain() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script = MqttConnectNotReadTest::sentAgainLaterAfterTheSubscribe;
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.beforeAck =
        () -> {
          if (first.compareAndSet(false, true)) {
            acknowledgementsFailFor(30);
          }
        };
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> host.emitted.size() >= 1 && first.get(), 15_000)).as(seen()).isTrue();
    Thread.sleep(600); // the acknowledgement failed; the client works again
    assertThat(broker.pubacks).as("the acknowledgement did not go: " + seen()).isEmpty();
    cutTo(2);
    waitFor(() -> broker.pubacks.contains("2:8"), 10_000);
    Thread.sleep(300);
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
    assertThat(broker.pubacks).as("acknowledged when sent again: " + seen()).contains("2:8");
  }

  /**
   * A message sent again, matched as taken, while the client is not connected (the connection
   * lost as it came): no PUBACK is queued, the id is remembered again, and the next resend is
   * acknowledged and not handed over.
   */
  @Test
  void aMessageSentAgainAndMatchedWhileNotConnectedIsRememberedNotQueued() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script = MqttConnectNotReadTest::sentAgainLater;
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 1000;
    loseTheFirstAcknowledgement();
    var arrivals = new java.util.concurrent.atomic.AtomicInteger();
    var queued = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.onArrived =
        m -> {
          if (arrivals.incrementAndGet() == 2) { // the first resend
            broker.cut();
            waitFor(this::pahoDisconnected, 5_000);
            watchForAQueuedPuback(queued, 800);
          }
        };
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubacks.stream().anyMatch(p -> p.endsWith(":8")), 30_000);
    Thread.sleep(500);
    MqttShared.onArrived = null;
    assertThat(arrivals.get()).as("sent again twice: " + seen()).isGreaterThanOrEqualTo(3);
    assertThat(queued.get()).as("no PUBACK queued while not connected: " + seen()).isFalse();
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
    assertThat(broker.pubacks).as("acknowledged at the next resend: " + seen()).contains("3:8");
  }

  /**
   * A message sent again, matched as taken, but the acknowledgement fails: the id is remembered
   * again, and the next resend is acknowledged and not handed over.
   */
  @Test
  void aMessageSentAgainWhoseAcknowledgementFailedIsRememberedAgain() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script = MqttConnectNotReadTest::sentAgainLaterAfterTheSubscribe;
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    loseTheFirstAcknowledgement();
    var arrivals = new java.util.concurrent.atomic.AtomicInteger();
    MqttShared.onArrived =
        m -> {
          if (arrivals.incrementAndGet() == 2) {
            acknowledgementsFailFor(30);
          }
        };
    node = new MqttIn();
    node.start(host);
    assertThat(waitFor(() -> arrivals.get() >= 2, 20_000)).as(seen()).isTrue();
    Thread.sleep(700);
    assertThat(broker.pubacks).as("the acknowledgement did not go: " + seen()).isEmpty();
    cutTo(3);
    waitFor(() -> broker.pubacks.contains("3:8"), 10_000);
    Thread.sleep(300);
    MqttShared.onArrived = null;
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
    assertThat(broker.pubacks).as("acknowledged at the next resend: " + seen()).contains("3:8");
  }

  /**
   * A message sent again, matched as taken, after the close for a message not read has begun on
   * that connection: no PUBACK goes (it would be queued after Paho ended the connection), and the
   * next resend is acknowledged and not handed over.
   */
  @Test
  void aMessageSentAgainOnceTheCloseForAMessageNotReadHasBegunIsNotAcknowledgedThere()
      throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.script =
        n -> {
          try {
            return switch (n) {
              case 1 -> List.of(AtOnceBroker.publish("plant/s", 8, false, 8));
              case 2 -> List.of(
                  AtOnceBroker.publish("plant/s", 8, true, 8),
                  AtOnceBroker.publish("plant/large", 9, false, 20 * 1024)); // not read
              default -> List.of(AtOnceBroker.publish("plant/s", 8, true, 8));
            };
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        };
    share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(63 * 1024); // no room for the large one
    host = hostWith(share, 0);
    MqttShared.unitMillis = 200;
    MqttReadGate.ownRoomWaitMillis = 100;
    loseTheFirstAcknowledgement();
    var begun = new java.util.concurrent.CountDownLatch(1);
    var arrivals = new java.util.concurrent.atomic.AtomicInteger();
    var queued = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.onArrived =
        m -> {
          if (arrivals.incrementAndGet() != 2) {
            return;
          }
          try {
            var gate = (MqttReadGate) field(onlyConnection(), "gate");
            Runnable own = gate.beforeNotRead;
            gate.beforeNotRead =
                () -> {
                  if (own != null) {
                    own.run();
                  }
                  begun.countDown();
                  try {
                    Thread.sleep(300); // the close waits: the client is still connected
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                };
            begun.await(10, java.util.concurrent.TimeUnit.SECONDS); // the resend matched after it
          } catch (Exception e) {
            throw new AssertionError(e);
          }
          watchForAQueuedPuback(queued, 600);
        };
    node = new MqttIn();
    node.start(host);
    waitFor(() -> broker.pubacks.stream().anyMatch(p -> !p.startsWith("1:") && p.endsWith(":8")), 30_000);
    Thread.sleep(500);
    MqttShared.onArrived = null;
    assertThat(begun.getCount()).as("the close began: " + seen()).isZero();
    assertThat(queued.get()).as("no PUBACK queued once the close began: " + seen()).isFalse();
    assertThat(broker.pubacks).as("none on the closing connection: " + seen()).doesNotContain("2:8");
    assertThat(host.emitted).as("handed over once: " + seen()).hasSize(1);
  }

  /**
   * MQTT Out's QoS 1 message lost in flight with its connection: Paho sends it again (dup) on the
   * next connection of the session, once (what takes the left acknowledgements out before a
   * connect leaves an outbound message alone). The publish itself fails, and says the message may
   * have been published, as the broker may still get it.
   */
  @Test
  void anOutboundMessageInFlightAcrossAReconnectIsDeliveredOnce() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.OUT_IN_FLIGHT);
    MqttShared.unitMillis = 200;
    var out = new MqttOut();
    var outHost = new TestHost<>(new MqttOut.Config("b", "out/x", 1, false, null, null, 20));
    outHost.services.put("b", new MqttBroker(broker.url(), "out-once", null, null, null, null, true));
    out.start(outHost);
    try {
      com.modcron.node.NodeError failed = null;
      try {
        out.onMessage(TestMessage.of("\"x\""), outHost);
      } catch (com.modcron.node.NodeError e) {
        failed = e;
      }
      assertThat(failed).as("the publish fails with the connection lost").isNotNull();
      assertThat(failed)
          .hasMessageStartingWith("Not confirmed")
          .hasMessageContaining("It may have been published, and with 'Keep messages while away'")
          .hasMessageContaining("Connection lost");
      waitFor(() -> broker.publishes.size() >= 2, 20_000);
      Thread.sleep(1_000); // a third would come now
      String what = "publishes " + broker.publishes + ", levels " + broker.levels + ", log " + outHost.logLines;
      assertThat(broker.publishes).as("sent, lost in flight, sent again once: " + what)
          .containsExactly("1:0", "2:1");
      assertThat(broker.levels).as("MQTT 3.1.1 at every connect: " + what).containsOnly(4);
    } finally {
      out.stop(outHost);
    }
  }

  /** The one connection open now (MqttShared keeps them by key, privately). */
  static Object onlyConnection() throws Exception {
    var f = MqttShared.class.getDeclaredField("CONNECTIONS");
    f.setAccessible(true);
    var map = (java.util.Map<?, ?>) f.get(null);
    synchronized (map) {
      assertThat(map).hasSize(1);
      return map.values().iterator().next();
    }
  }

  static Object field(Object o, String name) throws Exception {
    var f = o.getClass().getDeclaredField(name);
    f.setAccessible(true);
    return f.get(o);
  }

  /** How long the flow takes per message (0: at once, and nothing is ever taken). */
  long slowMillis;

  /** A host whose connections share is {@code share} and whose flow takes slowMillis per message. */
  private TestHost<MqttIn.Config> hostWith(MqttNotReadLossTest.CountedShare share, long slow) {
    return hostWith(share, slow, true);
  }

  /** As above; {@code keep}: the service's 'Keep messages while away' (false: a clean session). */
  private TestHost<MqttIn.Config> hostWith(
      MqttNotReadLossTest.CountedShare share, long slow, boolean keep) {
    slowMillis = slow;
    TestHost<MqttIn.Config> h =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }

          @Override
          public void emit(String output, com.modcron.node.Message message) {
            if (slow > 0) {
              try {
                Thread.sleep(slow); // on Paho's callback thread
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            }
            Runnable once = firstTake;
            if (once != null) {
              firstTake = null;
              once.run(); // on the deliverer, as the flow takes it
            }
            super.emit(output, message);
          }

          @Override
          public void clearAlarm() {
            // who ends the alarm, for a failure's words
            var at = new StringBuilder();
            for (StackTraceElement e : new Throwable().getStackTrace()) {
              if (e.getClassName().startsWith("com.modcron.nodes.standard.Mqtt")) {
                at.append(e.getMethodName()).append(':').append(e.getLineNumber()).append(' ');
              }
            }
            cleared.add(at.toString().trim());
            super.clearAlarm();
          }
        };
    h.services.put("b", new MqttBroker(broker.url(), "at-once", null, null, null, null, keep));
    return h;
  }

  /** Where the alarm was cleared, in order (each a short call chain). */
  final List<String> cleared = new CopyOnWriteArrayList<>();

  private void assertSaidAsNotRead(boolean only311) throws Exception {
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue("connected 5 times", () -> broker.levels.size() >= 5);
    String what =
        "levels " + broker.levels + ", alarms " + host.alarms + ", cleared " + cleared
            + ", taken " + host.emitted.size() + ", log " + host.logLines;
    if (only311) {
      assertThat(broker.levels).as("MQTT 3.1.1 at every connect: " + what).containsOnly(4);
    }
    assertThat(host.alarms).as("not a broker not reached: " + what).noneMatch(a -> a.startsWith("Not connected"));
    assertThat(host.logLines).as("no second connect in progress: " + what).noneMatch(l -> l.contains("already in progress"));
    assertThat(host.alarms).as("said as not read: " + what).anyMatch(a -> a.contains("was not read"));
    if (slowMillis == 0) {
      // nothing taken: nothing ends it
      assertThat(host.alarm).as("still up: " + what).contains("was not read");
      assertThat(host.logLines)
          .as("said once, not at every connection: " + what)
          .filteredOn(l -> l.contains("was not read"))
          .hasSize(1);
    }
    // the waits between the connections are the not-read ones (1, 2, 4 ... units of 50 ms, at most 60
    // units), not a broker's back-off of seconds after a connect that "timed out"
    List<Long> t = broker.connectTimes;
    long longest = 0;
    for (int i = 1; i < t.size(); i++) {
      longest = Math.max(longest, (t.get(i) - t.get(i - 1)) / 1_000_000);
    }
    assertThat(longest).as("the longest wait between connections (ms): " + what).isLessThan(5_000);
  }
}
