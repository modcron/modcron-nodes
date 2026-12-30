// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.MqttFlappingTest.AT_ONCE;
import static com.modcron.nodes.standard.MqttFlappingTest.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.ConnectionLease;
import com.modcron.node.ConnectionsFull;
import com.modcron.nodes.standard.MqttFlappingTest.DroppingBroker;
import com.modcron.nodes.standard.MqttFlappingTest.Log;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * An MQTT client takes its place in the server's connections share before
 * it connects, one place per shared connection however many nodes use it, and gives it back
 * whenever it is not connected: a drop, a flapping drop, a failed connect, a stop. When the server
 * has no room the node is never failed: it raises the alarm naming the setting and tries again at
 * the growing wait. The seconds are shortened as in {@link MqttFlappingTest}.
 */
class MqttLeaseTest {

  /** The server's side, faked: counts places, and refuses while {@link #full} says so. */
  static final class Share implements MqttShared.Leases {
    final AtomicInteger open = new AtomicInteger(); // client places open
    final AtomicInteger opened = new AtomicInteger();
    final AtomicInteger mostOpen = new AtomicInteger();
    final AtomicInteger filtersOpen = new AtomicInteger();
    final AtomicInteger refusals = new AtomicInteger();
    final List<String> lastFilters = new CopyOnWriteArrayList<>();
    volatile int full; // how many more client opens to refuse

    @Override
    public ConnectionLease client() {
      if (full > 0) {
        full--;
        refusals.incrementAndGet();
        throw new ConnectionsFull(
            "too many connections for this server's memory: MQTT client refused, 40 open hold"
                + " 5120 KB of 5120 KB (set modcron.connections.memory)");
      }
      opened.incrementAndGet();
      lastFilters.clear();
      mostOpen.accumulateAndGet(open.incrementAndGet(), Math::max);
      return lease(open);
    }

    @Override
    public ConnectionLease filter(String filter) {
      lastFilters.add(filter);
      filtersOpen.incrementAndGet();
      return lease(filtersOpen);
    }

    private static ConnectionLease lease(AtomicInteger count) {
      return new ConnectionLease() {
        boolean closed;

        @Override
        public boolean take(long more) {
          return true;
        }

        @Override
        public void give(long less) {}

        @Override
        public synchronized void close() {
          if (!closed) {
            closed = true;
            count.decrementAndGet();
          }
        }
      };
    }
  }

  /** What the connection told its link, keeping each retry whole. */
  static final class RefusalLog implements MqttShared.Events {
    final List<String> lines = new CopyOnWriteArrayList<>();
    final List<MqttShared.Retry> all = new CopyOnWriteArrayList<>();
    final AtomicInteger failures = new AtomicInteger();

    @Override
    public void connected(boolean again) {
      lines.add("connected");
    }

    @Override
    public void retrying(MqttShared.Retry r) {
      all.add(r);
    }

    @Override
    public void stayedUp() {
      lines.add("stayed");
    }

    @Override
    public void failed(String why, Throwable cause) {
      failures.incrementAndGet();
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

  @Test
  void twoNodesOnOneConnectionHoldOnePlaceGivenBackAtEveryDropAndAtTheEnd() throws Exception {
    // drops at once three times (a flapping broker), then stays up
    var broker = later(new DroppingBroker(i -> i < 3 ? AT_ONCE : -1));
    var share = new Share();
    var settings = MqttFlappingTest.settings(broker, "c-lease");
    var first = new Log();
    var a = MqttShared.open(settings, 0, first, share);
    a.subscribe("a/#", 0, in -> {});
    a.subscribe("b/#", 0, in -> {});
    var b = MqttShared.open(settings, 0, new Log(), share);
    await("connected after the drops", () -> broker.accepted.get() >= 4 && a.connected());

    assertThat(share.mostOpen.get()).as("one place per connection, not per node").isEqualTo(1);
    assertThat(share.open.get()).as("held while connected").isEqualTo(1);
    assertThat(share.opened.get()).as("taken again for each connect").isEqualTo(4);
    assertThat(share.lastFilters)
        .as("the client and its two filters")
        .containsExactlyInAnyOrder("a/#", "b/#");
    assertThat(share.filtersOpen.get()).isEqualTo(2);

    a.close();
    assertThat(share.open.get()).as("the other node still uses it").isEqualTo(1);
    b.close();
    await(
        "given back once the connection ends",
        () -> share.open.get() == 0 && share.filtersOpen.get() == 0 && b.ended());
  }

  @Test
  void aConnectThatFailsGivesItsPlaceBack() throws Exception {
    // port 1 on the loopback: nothing listens and it is outside the ephemeral range. A port
    // freed a moment ago is inside it, and the client's own outgoing socket can take it and
    // connect to itself (TCP self-connect): a CONNECT nobody answers, 10 s a try. That is what
    // timed out here 2 times in 10 runs
    String url = "tcp://127.0.0.1:1";
    var share = new Share();
    var log = new Log();
    var link =
        later(MqttShared.open(new MqttShared.Settings(url, "c-nobody", null, null), 0, log, share));
    await("three tries", () -> log.retries().size() >= 3);
    assertThat(share.opened.get()).as("taken for each try").isGreaterThanOrEqualTo(3);
    // never more than one held, and none once stopped (sampling "none between tries" while the
    // tries go on every few ms could miss the gap under load: a 20 s timeout)
    assertThat(share.mostOpen.get()).isEqualTo(1);
    link.close();
    await("its thread ends", link::ended);
    assertThat(share.open.get()).as("nothing held after the failed tries").isZero();
  }

  @Test
  void noRoomOnTheServerRaisesTheAlarmAndWaitsLongerButNeverFailsTheNode() throws Exception {
    MqttShared.stableMillis = 200;
    var broker = later(new DroppingBroker(i -> -1));
    var share = new Share();
    share.full = 4;
    var log = new RefusalLog();
    // "Give up after" a millisecond: a refusal by this server must not count towards it
    var link = later(MqttShared.open(MqttFlappingTest.settings(broker, "c-full"), 1, log, share));
    await("connected once there is room", link::connected);
    await("the alarm ends once it stays up", () -> log.lines.contains("stayed"));

    List<MqttShared.Retry> refused =
        log.all.stream().filter(MqttShared.Retry::serverRefused).toList();
    assertThat(refused).hasSize(4);
    assertThat(refused.stream().map(r -> r.waitMillis() / MqttShared.unitMillis))
        .as("the growing wait")
        .containsExactly(1L, 2L, 4L, 8L);
    assertThat(broker.accepted.get()).as("the broker was not asked while refused").isEqualTo(1);
    assertThat(log.failures.get()).as("never a failure of the node").isZero();
    String alarm = MqttShared.retryAlarm("tcp://127.0.0.1:1883", refused.get(0));
    assertThat(alarm)
        .startsWith("This server has no room for the connection to tcp://127.0.0.1:1883")
        .contains("modcron.connections.memory")
        .hasSizeLessThanOrEqualTo(200);
    assertThat(share.open.get()).isEqualTo(1);
  }

  @Test
  void aNodeStoppedWhileTheServerHasNoRoomHoldsNothing() throws Exception {
    var broker = later(new DroppingBroker(i -> -1));
    var share = new Share();
    share.full = Integer.MAX_VALUE;
    var log = new RefusalLog();
    var link = MqttShared.open(MqttFlappingTest.settings(broker, "c-stop"), 0, log, share);
    await("refused twice", () -> share.refusals.get() >= 2);
    link.close();
    await("its thread ends", link::ended);
    assertThat(share.opened.get()).isZero();
    assertThat(broker.accepted.get()).isZero();
  }

  /**
   * A server that refused the connection's place counts: while no place is held, what the client
   * may still read is not read past the bound (the place given back), never read as on a server
   * that cannot count.
   */
  @Test
  void aServerThatRefusedThePlaceIsStillOneThatCounts() throws Exception {
    var broker = later(new DroppingBroker(i -> -1));
    var share = new Share();
    share.full = Integer.MAX_VALUE;
    var link =
        later(MqttShared.open(MqttFlappingTest.settings(broker, "c-counts"), 0, new RefusalLog(), share));
    await("refused", () -> share.refusals.get() >= 1);
    Object connection = field(link, "connection");
    Object gate = field(connection, "gate");
    @SuppressWarnings("unchecked")
    var place = (java.util.function.Supplier<ConnectionLease>) field(gate, "share");
    assertThat(place.get())
        .as("no place held on a server that counts: given back, not uncounted")
        .isSameAs(MqttReadGate.GIVEN_BACK);
  }

  static Object field(Object o, String name) throws Exception {
    var f = o.getClass().getDeclaredField(name);
    f.setAccessible(true);
    return f.get(o);
  }

  /** A broker that accepts the connection and then never answers a SUBSCRIBE. */
  static final class SilentOnSubscribe implements AutoCloseable {
    final java.net.ServerSocket server =
        new java.net.ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
    final AtomicInteger subscribes = new AtomicInteger();

    SilentOnSubscribe() throws java.io.IOException {
      Thread.ofVirtual()
          .start(() -> {
            try {
              while (!server.isClosed()) {
                java.net.Socket s = server.accept();
                Thread.ofVirtual().start(() -> serve(s));
              }
            } catch (java.io.IOException e) {
              // closed
            }
          });
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    private void serve(java.net.Socket s) {
      try (s) {
        var in = s.getInputStream();
        var out = s.getOutputStream();
        while (true) {
          int type = in.read();
          if (type < 0) return;
          int length = 0, shift = 0, b;
          do {
            b = in.read();
            if (b < 0) return;
            length |= (b & 0x7f) << shift;
            shift += 7;
          } while ((b & 0x80) != 0);
          in.readNBytes(length);
          switch (type >> 4) {
            case 1 -> out.write(new byte[] {0x20, 0x02, 0x00, 0x00}); // CONNACK
            case 8 -> subscribes.incrementAndGet(); // SUBSCRIBE: no SUBACK, ever
            case 12 -> out.write(new byte[] {(byte) 0xd0, 0x00}); // PINGRESP
            default -> {}
          }
          out.flush();
        }
      } catch (java.io.IOException e) {
        // the client went
      }
    }

    @Override
    public void close() throws java.io.IOException {
      server.close();
    }
  }

  @Test
  void aNodeStoppedWhileItsSubscribeWaitsEndsTheConnectionAndHoldsNothing() throws Exception {
    // the flake loop (22:2x): stopped while a subscribe waited for its answer, the connection's
    // thread lost the interrupt to Paho and waited for ever, its client and place kept
    var broker = later(new SilentOnSubscribe());
    var share = new Share();
    var link =
        MqttShared.open(
            new MqttShared.Settings(broker.url(), "c-silent", null, null), 0, new Log(), share);
    link.subscribe("a/#", 0, in -> {});
    MqttFlappingTest.await("subscribing", () -> broker.subscribes.get() >= 1);
    long t0 = System.nanoTime();
    link.close();
    MqttFlappingTest.await("its thread ends", link::ended);
    assertThat((System.nanoTime() - t0) / 1_000_000)
        .as("well before the subscribe's 15 s")
        .isLessThan(5_000);
    assertThat(share.open.get()).as("the client's place given back").isZero();
    assertThat(share.filtersOpen.get()).isZero();
  }

  @Test
  void theNeedsAreHashesOfTheBrokersSettingsNeverTheSettingsThemselves() {
    var settings = new MqttShared.Settings("tcp://broker:1883", "c", "u", "pw");
    var a = MqttShared.clientNeed(settings);
    assertThat(a)
        .isEqualTo(
            MqttShared.clientNeed(new MqttShared.Settings("tcp://broker:1883", "c", "u", "pw")));
    assertThat(a.key()).hasSize(64).doesNotContain("broker").doesNotContain("pw");
    assertThat(a.what()).isEqualTo("mqtt");
    assertThat(a.bytes()).isEqualTo(MqttShared.CLIENT_BYTES);
    assertThat(a.platformThreads()).isEqualTo(MqttShared.CLIENT_THREADS);
    assertThat(MqttShared.filterNeed(settings, "a/#"))
        .isNotEqualTo(MqttShared.filterNeed(settings, "b/#"));
    assertThat(MqttShared.filterNeed(settings, "a/#").bytes())
        .isEqualTo(MqttShared.SUBSCRIPTION_BYTES);
  }

  @Test
  void theThreadBoundIsNamedWhenThatIsWhatIsFull() {
    var r =
        new MqttShared.Retry(
            0,
            4000,
            "this server refused it: too many connections for this server: MQTT client refused,"
                + " the connections already hold 256 platform threads of 256 (set"
                + " modcron.connections.threads)",
            0,
            null,
            true);
    assertThat(MqttShared.retryAlarm("tcp://broker:1883", r))
        .contains("modcron.connections.threads")
        .contains("Trying again in 4 seconds.");
  }
}
