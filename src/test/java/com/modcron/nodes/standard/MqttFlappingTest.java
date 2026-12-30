// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.IntToLongFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A broker that accepts the connection and drops it again (a client id used twice is one
 * cause) must get a growing wait, not a retry at the shortest wait every time. The wait starts
 * again from 1 s only once a connection has stayed up 30 s. The seconds are shortened here: a
 * "second" is 2 ms, and "30 s up" is whatever {@link MqttShared#stableMillis} says.
 */
class MqttFlappingTest {

  /** "At once": long enough for the client to finish connecting, far below a stay. */
  static final long AT_ONCE = 30;

  /**
   * A broker that answers every connect with an accepted CONNACK and then drops the connection
   * after the time {@code holdMillis} gives for that connection (its index from 0; 0 drops at once,
   * below 0 keeps it open until the client closes it).
   */
  static final class DroppingBroker implements AutoCloseable {
    final ServerSocket server;
    final AtomicInteger accepted = new AtomicInteger();
    final IntToLongFunction holdMillis;

    DroppingBroker(IntToLongFunction holdMillis) throws IOException {
      this.server = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
      this.holdMillis = holdMillis;
      Thread.ofVirtual().start(this::acceptLoop);
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    private void acceptLoop() {
      try {
        while (!server.isClosed()) {
          Socket s = server.accept();
          int index = accepted.getAndIncrement();
          Thread.ofVirtual().start(() -> serve(s, index));
        }
      } catch (IOException e) {
        // closed
      }
    }

    /** Reads one packet's remaining length, then the packet's bytes after it. */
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

    private void serve(Socket s, int index) {
      try (s) {
        InputStream in = s.getInputStream();
        OutputStream out = s.getOutputStream();
        in.read(); // CONNECT
        body(in);
        out.write(new byte[] {0x20, 0x02, 0x00, 0x00}); // CONNACK, accepted
        out.flush();
        long hold = holdMillis.applyAsLong(index);
        long until = hold < 0 ? Long.MAX_VALUE : System.currentTimeMillis() + hold;
        while (true) {
          long left = until - System.currentTimeMillis();
          if (left <= 0) {
            return; // drops the connection
          }
          s.setSoTimeout((int) Math.min(left, Integer.MAX_VALUE));
          int first = in.read();
          if (first < 0) {
            return; // the client closed
          }
          int type = first >> 4;
          byte[] b = body(in);
          if (type == 8) { // SUBSCRIBE: grant every filter
            int filters = 0;
            for (int at = 2;
                at < b.length;
                at += 2 + ((b[at] & 0xff) << 8 | b[at + 1] & 0xff) + 1) {
              filters++;
            }
            byte[] ack = new byte[4 + filters];
            ack[0] = (byte) 0x90;
            ack[1] = (byte) (2 + filters);
            ack[2] = b[0];
            ack[3] = b[1];
            out.write(ack);
            out.flush();
          } else if (type == 12) { // PINGREQ
            out.write(new byte[] {(byte) 0xd0, 0x00});
            out.flush();
          }
        }
      } catch (java.net.SocketTimeoutException e) {
        // held long enough: the connection is dropped
      } catch (IOException e) {
        // the connection ended
      }
    }

    @Override
    public void close() throws IOException {
      server.close();
    }
  }

  /** What the connection told its link, in order, as short words. */
  static final class Log implements MqttShared.Events {
    final List<String> lines = new CopyOnWriteArrayList<>();

    @Override
    public void connected(boolean again) {
      lines.add("connected");
    }

    @Override
    public void retrying(MqttShared.Retry r) {
      lines.add("retry " + r.dropsInARow() + " " + r.waitMillis() / MqttShared.unitMillis);
    }

    @Override
    public void stayedUp() {
      lines.add("stayed");
      stayedAt = System.nanoTime();
    }

    volatile long stayedAt;
    volatile long failedAt;
    final AtomicInteger failures = new AtomicInteger();

    @Override
    public void failed(String why, Throwable cause) {
      failedAt = System.nanoTime();
      failures.incrementAndGet();
      lines.add("failed");
    }

    List<String> retries() {
      return lines.stream().filter(l -> l.startsWith("retry")).toList();
    }
  }

  java.util.function.DoubleSupplier savedJitter;
  final List<AutoCloseable> cleanups = new ArrayList<>();

  @BeforeEach
  void shortSeconds() {
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 2;
    MqttShared.stableMillis = 10_000;
    MqttShared.jitter = () -> 1.0;
  }

  @AfterEach
  void normalSeconds() throws Exception {
    for (AutoCloseable c : cleanups) {
      c.close();
    }
    MqttShared.unitMillis = 1000;
    MqttShared.stableMillis = MqttShared.STABLE_SECONDS * 1000;
    MqttShared.jitter = savedJitter;
  }

  <T extends AutoCloseable> T later(T c) {
    cleanups.add(c);
    return c;
  }

  static void await(String what, BooleanSupplier condition) throws Exception {
    long end = System.currentTimeMillis() + 20_000;
    while (!condition.getAsBoolean() && System.currentTimeMillis() < end) {
      Thread.sleep(5);
    }
    assertThat(condition.getAsBoolean()).as(what).isTrue();
  }

  static MqttShared.Settings settings(DroppingBroker b, String clientId) {
    return new MqttShared.Settings(b.url(), clientId, null, null);
  }

  @Test
  void aBrokerThatAcceptsAndDropsTwentyTimesGetsAGrowingWait() throws Exception {
    var broker = later(new DroppingBroker(i -> AT_ONCE));
    var log = new Log();
    var link = later(MqttShared.open(settings(broker, "c-grow"), 0, log));
    await("20 drops", () -> log.retries().size() >= 20);
    link.close();

    List<String> r = log.retries().subList(0, 20);
    // drops in a row, then the wait in seconds: 1, 2, 4 ... up to 60 and staying there
    List<Integer> waits = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      String[] parts = r.get(i).split(" ");
      assertThat(Integer.parseInt(parts[1])).as("drops in a row at try " + i).isEqualTo(i + 1);
      waits.add(Integer.parseInt(parts[2]));
    }
    assertThat(waits.subList(0, 7)).containsExactly(1, 2, 4, 8, 16, 32, 60);
    assertThat(waits.subList(6, 20)).allMatch(w -> w == 60);
    assertThat(log.lines).as("never stayed up").doesNotContain("stayed");
  }

  @Test
  void aConnectionThatStaysUpLongEnoughStartsTheWaitAgainFromOneSecond() throws Exception {
    MqttShared.stableMillis = 300;
    // three at once, one that stays 1.2 s (past 300 ms), one at once, then one that stays up
    var broker =
        later(
            new DroppingBroker(i ->
                switch (i) {
                  case 0, 1, 2, 4 -> AT_ONCE;
                  case 3 -> 1200;
                  default -> -1;
                }));
    var log = new Log();
    later(MqttShared.open(settings(broker, "c-stay"), 0, log));
    await("the second stay", () -> log.lines.stream().filter(l -> l.equals("stayed")).count() == 2);
    assertThat(log.lines.stream().filter(l -> !l.equals("connected")))
        .containsExactly(
            "retry 1 1", "retry 2 2", "retry 3 4", "stayed", "retry 0 1", "retry 1 2", "stayed");
  }

  @Test
  void closingTheLinkWhileItIsUpCancelsTheStayUpTimer() throws Exception {
    MqttShared.stableMillis = 400;
    var broker = later(new DroppingBroker(i -> i == 0 ? AT_ONCE : -1));
    var log = new Log();
    int before = MqttShared.openConnections();
    var link = later(MqttShared.open(settings(broker, "c-stop-up"), 0, log));
    await("a drop and the second connection", () -> broker.accepted.get() == 2 && link.connected());
    link.close();
    await("the connection's thread ends", link::ended);
    Thread.sleep(900); // well past the 400 ms a stay needs
    assertThat(log.lines).doesNotContain("stayed");
    assertThat(broker.accepted.get()).as("no more tries").isEqualTo(2);
    assertThat(MqttShared.openConnections()).as("no connection left").isEqualTo(before);
  }

  @Test
  void closingTheLinkDuringTheWaitEndsItAtOnce() throws Exception {
    MqttShared.unitMillis = 60_000; // the first wait is a minute
    var broker = later(new DroppingBroker(i -> AT_ONCE));
    var log = new Log();
    int before = MqttShared.openConnections();
    var link = later(MqttShared.open(settings(broker, "c-stop-wait"), 0, log));
    await("the first wait", () -> !log.retries().isEmpty());
    link.close();
    await("the connection's thread ends", link::ended);
    assertThat(broker.accepted.get()).isEqualTo(1);
    assertThat(MqttShared.openConnections()).as("no connection left").isEqualTo(before);
  }

  /** "Give up after" counts a broker that keeps accepting and dropping as down. */
  @Test
  void aBrokerThatKeepsDroppingIsGivenUpOnAfterTheGiveUpTime() throws Exception {
    var broker = later(new DroppingBroker(i -> AT_ONCE));
    var log = new Log();
    later(MqttShared.open(settings(broker, "c-giveup"), 600, log));
    await("given up", () -> log.failures.get() > 0);
    assertThat(log.lines).as("it never stayed up").doesNotContain("stayed");
    assertThat(log.failures.get()).as("told once").isEqualTo(1);
  }

  @Test
  void aConnectionThatStaysUpLongEnoughStartsTheGiveUpClockAgain() throws Exception {
    MqttShared.stableMillis = 300;
    long giveUpMillis = 3_000;
    // one drop, one stay of 700 ms (past 300 ms), then drops for good
    var broker =
        later(
            new DroppingBroker(i ->
                switch (i) {
                  case 1 -> 700;
                  default -> AT_ONCE;
                }));
    var log = new Log();
    later(MqttShared.open(settings(broker, "c-clock"), giveUpMillis, log));
    await("given up", () -> log.failures.get() > 0);
    assertThat(log.stayedAt).as("it stayed up once").isGreaterThan(0);
    assertThat((log.failedAt - log.stayedAt) / 1_000_000)
        .as("the clock started again after the stay, not at the first drop")
        .isGreaterThanOrEqualTo(giveUpMillis);
  }

  /** The alarm's main words say what the last attempt was. */
  @Test
  void theAlarmDescribesTheLastAttempt() {
    var drop = new MqttShared.Retry(3, 4000, "Connection lost", 0, null);
    assertThat(MqttShared.retryAlarm("tcp://b:1883", drop))
        .startsWith("tcp://b:1883 accepts the connection and drops it again")
        .contains("3 times in a row")
        .contains("Trying again in 4 seconds.")
        .contains("Last: Connection lost");
    var since = java.time.Instant.parse("2026-12-05T10:52:30Z");
    var down = new MqttShared.Retry(3, 8000, "Connection refused", 2, since);
    assertThat(MqttShared.retryAlarm("tcp://b:1883", down))
        .isEqualTo(
            "Could not connect to tcp://b:1883 since 10:52 UTC (2 tries): Connection refused."
                + " Trying again in 8 seconds.")
        .doesNotContain("accepts");
    assertThat(MqttShared.retryAlarm("tcp://b:1883", new MqttShared.Retry(1, 1000, "x", 1, since)))
        .contains("(1 try)");
    assertThat(
            MqttShared.retryAlarm(
                "tcp://b:1883", new MqttShared.Retry(1, 1000, "x".repeat(500), 1, since)))
        .hasSizeLessThanOrEqualTo(200);
  }

  /** After a flap, a broker that is gone: the alarm stops saying it accepts and drops. */
  @Test
  void theAlarmSwitchesToCouldNotConnectWhenTheBrokerIsGone() throws Exception {
    var broker = later(new DroppingBroker(i -> AT_ONCE));
    var host = new TestHost<>(new MqttIn.Config("b", "plant/#", 0, "auto", 0));
    host.services.put("b", new MqttBroker(broker.url(), "c-gone", null, null, false, false));
    var in = new MqttIn();
    in.start(host);
    later(() -> in.stop(host));
    await("a drop", () -> host.alarms.stream().anyMatch(a -> a.contains("accepts the connection")));
    broker.close();
    await("two tries", () -> host.alarms.stream().anyMatch(a -> a.contains(" tries): ")));
    String last = host.alarms.getLast();
    assertThat(last)
        .startsWith("Could not connect to ")
        .contains("Connection refused")
        .doesNotContain("accepts");
    assertThat(host.alarm).as("still up").isNotNull();
  }

  @Test
  void theWaitsAreTwentyPercentEarlierOrLaterAtRandom() {
    MqttShared.jitter = savedJitter;
    MqttShared.unitMillis = 1000;
    java.util.Set<Long> seen = new java.util.HashSet<>();
    for (int attempt = 0; attempt < 12; attempt++) {
      long base = Math.min(60, 1L << attempt) * 1000;
      for (int i = 0; i < 50; i++) {
        long v = MqttShared.backoffMillis(attempt);
        assertThat(v).isBetween(Math.round(base * 0.8), Math.round(base * 1.2));
        seen.add(v);
      }
    }
    assertThat(seen.size()).as("it varies").isGreaterThan(100);
    MqttShared.jitter = () -> 0.8;
    assertThat(MqttShared.backoffMillis(3)).isEqualTo(6400);
    MqttShared.jitter = () -> 1.2;
    assertThat(MqttShared.backoffMillis(3)).isEqualTo(9600);
    assertThat(MqttShared.backoffMillis(1000)).isEqualTo(72_000);
  }

  /** The MQTT nodes keep their alarm up while the broker flaps, and end it once it stays up. */
  @Test
  void theNodesAlarmStaysUpWhileTheBrokerFlapsAndEndsWhenItStaysUp() throws Exception {
    MqttShared.stableMillis = 600;
    var broker = later(new DroppingBroker(i -> i < 3 ? AT_ONCE : -1));
    var broker1 = new MqttBroker(broker.url(), "c-node", null, null, false, false);
    var in = new MqttIn();
    var inHost = new TestHost<>(new MqttIn.Config("b", "plant/#", 0, "auto", 0));
    inHost.services.put("b", broker1);
    var out = new MqttOut();
    var outHost = new TestHost<>(new MqttOut.Config("b", "t", 0, false, null, null, 5));
    outHost.services.put("b", broker1);
    in.start(inHost);
    out.start(outHost);
    later(() -> in.stop(inHost));
    later(() -> out.stop(outHost));

    await(
        "the third drop is in both alarms",
        () ->
            inHost.alarms.stream().anyMatch(a -> a.contains("3 times in a row"))
                && outHost.alarms.stream().anyMatch(a -> a.contains("3 times in a row")));
    assertThat(inHost.alarms.getFirst())
        .contains("accepts the connection and drops it again within 30 seconds")
        .contains("Trying again in ")
        .hasSizeLessThanOrEqualTo(200);
    assertThat(inHost.alarmsCleared.get()).as("not cleared by a connect").isZero();
    assertThat(inHost.alarm).isNotNull();

    await("it stayed up", () -> inHost.alarm == null && outHost.alarm == null);
    assertThat(inHost.alarmsCleared.get()).isEqualTo(1);
    assertThat(broker.accepted.get()).isEqualTo(4);
  }
}
