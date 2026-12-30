// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A stopped client leaves none of Paho's threads behind (MQTT Con, Rec, Snd, Call, Ping and Disc),
 * counted by client id: after a stop while its broker has gone silent in the middle of a session
 * (connections open, nothing read or answered), and after quick disable/enable rounds. Before,
 * such a stop could keep a client's sender, callback and ping threads for good: the stop's
 * interrupt, coming late on a busy server, cut short the disconnect's wait, and Paho's close
 * during a disconnect skips stopping them. Run with busy threads on every core ({@link CpuLoad}):
 * that is what widens the race enough to show it.
 */
class MqttTeardownThreadsTest {

  /** Paho's thread kinds, as named in Paho 1.2.5 ("MQTT Snd: client-id" and so on). */
  static final List<String> KINDS = List.of("Con", "Rec", "Snd", "Call", "Ping", "Disc");

  /** Live Paho threads of client ids starting with this, by kind (kinds with none left out). */
  static Map<String, Integer> pahoThreads(String idPrefix) {
    Map<String, Integer> byKind = new TreeMap<>();
    for (Thread t : Thread.getAllStackTraces().keySet()) {
      if (!t.isAlive()) continue;
      for (String kind : KINDS) {
        if (t.getName().startsWith("MQTT " + kind + ": " + idPrefix)) {
          byKind.merge(kind, 1, Integer::sum);
        }
      }
    }
    return byKind;
  }

  static int total(Map<String, Integer> byKind) {
    return byKind.values().stream().mapToInt(Integer::intValue).sum();
  }

  /** Waits, at most this long, until no Paho thread of these ids is left; what is left. */
  static Map<String, Integer> awaitNoPahoThreads(String idPrefix, long millis) throws Exception {
    long end = System.nanoTime() + millis * 1_000_000;
    Map<String, Integer> left = pahoThreads(idPrefix);
    while (!left.isEmpty() && System.nanoTime() < end) {
      Thread.sleep(20);
      left = pahoThreads(idPrefix);
    }
    return left;
  }

  /**
   * A TCP proxy in front of the broker that can go silent: paused, it keeps every connection open
   * and neither reads nor forwards a byte, either way (as a broker process that is stopped).
   */
  static final class SilentProxy implements AutoCloseable {
    final ServerSocket server = new ServerSocket(0, 100, InetAddress.getLoopbackAddress());
    final int target;
    final List<Socket> sockets = new CopyOnWriteArrayList<>();
    final AtomicInteger accepted = new AtomicInteger();
    private final Object gate = new Object();
    private volatile boolean paused;

    SilentProxy(int target) throws IOException {
      this.target = target;
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  while (!server.isClosed()) {
                    Socket client = server.accept();
                    accepted.incrementAndGet();
                    Socket broker = new Socket(InetAddress.getLoopbackAddress(), target);
                    sockets.add(client);
                    sockets.add(broker);
                    Thread.ofVirtual().start(() -> pump(client, broker));
                    Thread.ofVirtual().start(() -> pump(broker, client));
                  }
                } catch (IOException e) {
                  // closed
                }
              });
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    void pause() {
      paused = true;
    }

    void resume() {
      synchronized (gate) {
        paused = false;
        gate.notifyAll();
      }
    }

    private void pump(Socket from, Socket to) {
      byte[] buf = new byte[8192];
      try {
        InputStream in = from.getInputStream();
        OutputStream out = to.getOutputStream();
        while (true) {
          awaitResumed();
          int n = in.read(buf);
          if (n < 0) break;
          // bytes read just as the pause began wait too, until resumed
          awaitResumed();
          out.write(buf, 0, n);
          out.flush();
        }
      } catch (IOException | InterruptedException e) {
        // either side went
      } finally {
        closeQuietly(from);
        closeQuietly(to);
      }
    }

    private void awaitResumed() throws InterruptedException {
      synchronized (gate) {
        while (paused) gate.wait();
      }
    }

    private static void closeQuietly(Socket s) {
      try {
        s.close();
      } catch (IOException e) {
        // closing anyway
      }
    }

    @Override
    public void close() throws IOException {
      server.close();
      resume();
      for (Socket s : sockets) closeQuietly(s);
    }
  }

  /** Busy threads on every core while it runs: on a loaded server the stop's races widen. */
  static final class CpuLoad implements AutoCloseable {
    final AtomicBoolean on = new AtomicBoolean(true);
    final List<Thread> threads = new ArrayList<>();

    CpuLoad() {
      for (int i = 0; i < Runtime.getRuntime().availableProcessors(); i++) {
        threads.add(
            Thread.ofPlatform()
                .daemon()
                .name("cpu-load-" + i)
                .start(
                    () -> {
                      long x = 0;
                      while (on.get()) x += System.nanoTime() % 7;
                      if (x == 42) System.out.print("");
                    }));
      }
    }

    @Override
    public void close() throws InterruptedException {
      on.set(false);
      for (Thread t : threads) t.join();
    }
  }

  EmbeddedBroker broker;
  MqttClient publisher;
  final AtomicBoolean publishing = new AtomicBoolean();
  Thread publishLoop;

  @BeforeEach
  void start() throws Exception {
    broker = new EmbeddedBroker();
    publisher = new MqttClient(broker.url(), "teardown-publisher", new MemoryPersistence());
    publisher.connect();
  }

  @AfterEach
  void stop() throws Exception {
    publishing.set(false);
    if (publishLoop != null) publishLoop.join(2_000);
    publisher.disconnect();
    publisher.close();
    broker.close();
  }

  /** Publishes a message to t/0 ... t/(topics - 1) every 20 ms until stopped. */
  void publishEvery20Ms(int topics) {
    publishing.set(true);
    publishLoop =
        Thread.ofVirtual()
            .start(
                () -> {
                  int n = 0;
                  while (publishing.get()) {
                    try {
                      for (int i = 0; i < topics; i++) {
                        publisher.publish(
                            "t/" + i, ("m" + n).getBytes(StandardCharsets.UTF_8), 0, false);
                      }
                      n++;
                      Thread.sleep(20);
                    } catch (Exception e) {
                      return;
                    }
                  }
                });
  }

  @Test
  void clientsStoppedWhileTheirBrokerIsSilentMidSessionLeaveNoThreadsRoundAfterRound()
      throws Exception {
    int clients = 20;
    publishEvery20Ms(clients);
    int unclosed = MqttShared.UNCLOSED.get();
    try (var load = new CpuLoad(); var proxy = new SilentProxy(broker.port)) {
      for (int round = 1; round <= 5; round++) {
        String prefix = "silent-" + round + "-";
        // odd rounds: the stop's interrupt comes late, as on a busy server (the loop already
        // shutting its client down when it lands)
        proxy.resume();
        List<MqttShared.Link> links = new ArrayList<>();
        AtomicInteger[] received = new AtomicInteger[clients];
        for (int i = 0; i < clients; i++) {
          var got = received[i] = new AtomicInteger();
          var l =
              MqttShared.open(
                  new MqttShared.Settings(proxy.url(), prefix + i, null, null),
                  0,
                  new MqttFlappingTest.Log());
          l.subscribe("t/" + i, 0, in -> got.incrementAndGet());
          links.add(l);
        }
        int r = round;
        MqttFlappingTest.await(
            "round " + r + ": every client connected and receiving",
            () -> java.util.Arrays.stream(received).allMatch(g -> g.get() > 2));
        assertThat(total(pahoThreads(prefix)))
            .as("round %d: Paho's threads while connected (Rec, Snd, Call, Ping each)", r)
            .isGreaterThanOrEqualTo(4 * clients);

        proxy.pause(); // the session is up; the broker now answers nothing
        Thread.sleep(200);
        long took = MqttStopTimingTest.stopAllMillis(links);
        assertThat(took)
            .as("round %d: no stop waits out its bound", r)
            .isLessThan(MqttShared.END_WAIT_MILLIS);
        for (var l : links) assertThat(l.ended()).as("round %d: connection ended", r).isTrue();

        Map<String, Integer> left = awaitNoPahoThreads(prefix, 3_000);
        assertThat(left)
            .as("round %d: Paho threads left by kind after the stop (silent broker)", r)
            .isEmpty();
      }
      assertThat(total(pahoThreads("silent-"))).as("none over five rounds").isZero();
      // the broker comes back: nothing reappears either
      proxy.resume();
      Thread.sleep(300);
      assertThat(pahoThreads("silent-")).as("after the broker resumed").isEmpty();
      assertThat(MqttShared.UNCLOSED.get()).as("every client closed, none said unclosed").isEqualTo(unclosed);
    }
  }

  /** Connects these clients through the proxy, each subscribed to its own topic and receiving. */
  List<MqttShared.Link> connectedThrough(SilentProxy proxy, String prefix, int clients)
      throws Exception {
    List<MqttShared.Link> links = new ArrayList<>();
    AtomicInteger[] received = new AtomicInteger[clients];
    for (int i = 0; i < clients; i++) {
      var got = received[i] = new AtomicInteger();
      var l =
          MqttShared.open(
              new MqttShared.Settings(proxy.url(), prefix + i, null, null),
              0,
              new MqttFlappingTest.Log());
      l.subscribe("t/" + i, 0, in -> got.incrementAndGet());
      links.add(l);
    }
    MqttFlappingTest.await(
        prefix + ": every client connected and receiving",
        () -> java.util.Arrays.stream(received).allMatch(g -> g.get() > 0));
    return links;
  }

  /**
   * Stops every link at once and counts the stops begun by the time the first one ended. Each client
   * takes its time to leave, so a stop that held up the others would end with none begun after it.
   */
  static int stopsBegunWhenTheFirstEnded(List<MqttShared.Link> links) throws Exception {
    var begun = new AtomicInteger();
    var atFirstEnd = new AtomicInteger();
    MqttShared.slowDisconnectMillis = 2_000;
    MqttShared.betweenStopSteps = begun::incrementAndGet;
    try {
      List<Thread> threads = new ArrayList<>();
      for (var l : links)
        threads.add(
            Thread.ofVirtual()
                .start(
                    () -> {
                      l.close();
                      atFirstEnd.compareAndSet(0, begun.get());
                    }));
      for (Thread t : threads) t.join();
    } finally {
      MqttShared.slowDisconnectMillis = 0;
      MqttShared.betweenStopSteps = null;
    }
    assertThat(begun.get()).as("every stop begun").isEqualTo(links.size());
    return atFirstEnd.get();
  }

  @Test
  void fiftyClientsStoppedTogetherOnASilentBrokerLeaveNoThreads() throws Exception {
    publishEvery20Ms(50);
    try (var proxy = new SilentProxy(broker.port)) {
      var one = connectedThrough(proxy, "single-", 1);
      proxy.pause();
      MqttStopTimingTest.stopAllMillis(one);
      proxy.resume();
      var fifty = connectedThrough(proxy, "fifty-", 50);
      proxy.pause();
      assertThat(stopsBegunWhenTheFirstEnded(fifty))
          .as("stops under way together, as in a deploy, not one after the other")
          .isGreaterThanOrEqualTo(2);
      assertThat(awaitNoPahoThreads("fifty-", 3_000)).isEmpty();
      assertThat(awaitNoPahoThreads("single-", 0)).isEmpty();
    }
  }

  @Test
  void aPahoClientClosedDuringItsDisconnectKeepsItsThreadsAndTheTeardownEndsThem()
      throws Exception {
    String id = "pending-close";
    try (var proxy = new SilentProxy(broker.port)) {
      var c = new org.eclipse.paho.client.mqttv3.MqttAsyncClient(proxy.url(), id, new MemoryPersistence());
      c.connect().waitForCompletion(5_000);
      c.subscribe("t/0", 0).waitForCompletion(5_000);
      proxy.pause();
      c.unsubscribe("t/0"); // never answered: the disconnect waits out its quiesce on it
      c.disconnect(500);
      var parts = PahoTeardown.of(c);
      c.close(true); // while disconnecting: Paho only marks it closing, and returns
      Thread.sleep(2_500); // past the quiesce and the receiver's read timeout
      assertThat(pahoThreads(id))
          .as("Paho 1.2.5 alone: the disconnect's shutdown was skipped; this is what is ended")
          .containsKeys("Snd", "Call", "Ping");
      assertThat(PahoTeardown.end(parts, 1_000)).as("kinds left after the teardown").isEmpty();
      assertThat(awaitNoPahoThreads(id, 1_000)).as("Paho threads of the client").isEmpty();
      assertThat(PahoTeardown.end(parts, 1_000)).as("ending again costs nothing").isEmpty();
    }
  }

  @Test
  void aThreadThatWillNotEndIsReportedByKind() throws Exception {
    String id = "stuck-callback";
    var release = new java.util.concurrent.CountDownLatch(1);
    var inCallback = new java.util.concurrent.CountDownLatch(1);
    var c = new org.eclipse.paho.client.mqttv3.MqttAsyncClient(broker.url(), id, new MemoryPersistence());
    c.setCallback(
        new org.eclipse.paho.client.mqttv3.MqttCallback() {
          @Override
          public void connectionLost(Throwable cause) {}

          @Override
          public void messageArrived(String topic, org.eclipse.paho.client.mqttv3.MqttMessage m) {
            inCallback.countDown();
            while (true) { // a callback that never returns, whatever the interrupt
              try {
                if (release.await(10, java.util.concurrent.TimeUnit.SECONDS)) return;
              } catch (InterruptedException e) {
                // not this one
              }
            }
          }

          @Override
          public void deliveryComplete(org.eclipse.paho.client.mqttv3.IMqttDeliveryToken t) {}
        });
    try {
      c.connect().waitForCompletion(5_000);
      c.subscribe("t/0", 0).waitForCompletion(5_000);
      publisher.publish("t/0", "x".getBytes(StandardCharsets.UTF_8), 0, false);
      assertThat(inCallback.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      c.disconnectForcibly(0, 0, false);
      var parts = PahoTeardown.of(c);
      c.close(true);
      assertThat(PahoTeardown.end(parts, 200)).as("what did not end, by kind").containsExactly("Call");
    } finally {
      release.countDown();
    }
    assertThat(awaitNoPahoThreads(id, 3_000)).as("once its callback returned").isEmpty();
  }

  @Test
  void aHundredQuickDisableEnableRoundsLeaveOneClientsThreadsAndNoneAfterTheLastDisable()
      throws Exception {
    String id = "quick-teardown";
    publishEvery20Ms(1);
    try (var load = new CpuLoad(); NodeHarness h =
        NodeHarness.of(MqttIn.class)
            .service("broker", new MqttBroker(broker.url(), id, null, null, null, null))
            .config(new MqttIn.Config("broker", "t/0", 0, "text", null))
            .start()) {
      MqttNodesTest.awaitTrue("receiving", () -> h.received("out").size() > 2);
      int baseline = total(pahoThreads(id));
      int unclosed = MqttShared.UNCLOSED.get();
      List<Integer> counts = new ArrayList<>();
      // 100 rounds in a full run, 25 in the quick run (FullRun)
      for (int round = 1; round <= FullRun.rounds(100); round++) {
        // every other round the stop's interrupt comes late, as on a busy server: 1 to 3 ms, while
        // the client's disconnect from a broker that answers at once is on its way
        h.disable();
        Thread.sleep(ThreadLocalRandom.current().nextInt(0, 31));
        int before = h.received("out").size();
        h.enable();
        int r = round;
        MqttNodesTest.awaitTrue(
            "round " + r + ": receiving again", () -> h.received("out").size() > before);
        if (round % 10 == 0) {
          // settled: the predecessors' threads have had their bounded time to end
          long end = System.nanoTime() + 3_000_000_000L;
          while (total(pahoThreads(id)) > baseline && System.nanoTime() < end) Thread.sleep(20);
          counts.add(total(pahoThreads(id)));
        }
      }
      assertThat(counts)
          .as("Paho threads of the client id every 10 rounds: flat, one live client's")
          .allMatch(n -> n <= baseline);
      h.disable();
      assertThat(awaitNoPahoThreads(id, 3_000)).as("none after the last disable").isEmpty();
      assertThat(MqttShared.UNCLOSED.get()).as("every client closed, none said unclosed").isEqualTo(unclosed);
    }
  }
}
