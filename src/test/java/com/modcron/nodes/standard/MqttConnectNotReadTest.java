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
   * A broker stand-in: every CONNECT gets an accepted CONNACK with the session present and, at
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
      KEPT_THEN_CONNACK
    }

    final ServerSocket server;
    final int bodyBytes;
    final Order order;
    final List<Integer> levels = new CopyOnWriteArrayList<>();
    final List<Long> connectTimes = new CopyOnWriteArrayList<>();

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
      try (s) {
        InputStream in = s.getInputStream();
        OutputStream out = s.getOutputStream();
        if (in.read() < 0) {
          return; // CONNECT
        }
        byte[] connect = body(in);
        // variable header: protocol name (2 + n bytes), then the protocol level
        int nameLength = (connect[0] & 0xff) << 8 | connect[1] & 0xff;
        levels.add(connect[2 + nameLength] & 0xff);
        connectTimes.add(System.nanoTime());
        byte[] connack = {0x20, 0x02, 0x01, 0x00}; // session present, accepted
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
        }
        out.write(all.toByteArray()); // at once, in one write
        out.flush();
        while (true) {
          int first = in.read();
          if (first < 0) {
            return;
          }
          int type = first >> 4;
          byte[] b = body(in);
          if (type == 8) { // SUBSCRIBE: grant one filter at QoS 1
            out.write(new byte[] {(byte) 0x90, 0x03, b[0], b[1], 0x01});
            out.flush();
          } else if (type == 12) { // PINGREQ
            out.write(new byte[] {(byte) 0xd0, 0x00});
            out.flush();
          }
        }
      } catch (IOException e) {
        // the connection ended
      }
    }

    @Override
    public void close() throws IOException {
      server.close();
    }
  }

  DoubleSupplier savedJitter;
  AtOnceBroker broker;
  MqttIn node;
  TestHost<MqttIn.Config> host;

  @BeforeEach
  void start() throws Exception {
    savedJitter = MqttShared.jitter;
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
    MqttNodesTest.awaitTrue("the connection ended", () -> MqttShared.openConnections() == 0);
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

  /** The one connection open now (MqttShared keeps them by key, privately). */
  private static Object onlyConnection() throws Exception {
    var f = MqttShared.class.getDeclaredField("CONNECTIONS");
    f.setAccessible(true);
    var map = (java.util.Map<?, ?>) f.get(null);
    synchronized (map) {
      assertThat(map).hasSize(1);
      return map.values().iterator().next();
    }
  }

  private static Object field(Object o, String name) throws Exception {
    var f = o.getClass().getDeclaredField(name);
    f.setAccessible(true);
    return f.get(o);
  }

  /** A host whose connections share is {@code share} and whose flow takes slowMillis per message. */
  /** How long the flow takes per message (0: at once, and nothing is ever taken). */
  long slowMillis;

  private TestHost<MqttIn.Config> hostWith(MqttNotReadLossTest.CountedShare share, long slow) {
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
    h.services.put("b", new MqttBroker(broker.url(), "at-once", null, null, null, null, true));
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
