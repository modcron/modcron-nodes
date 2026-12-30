// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/**
 * A stop waits for its client to leave only when there is a client to leave.
 * With the broker unreachable or hanging, a node's stop does not sit out the 3 s wait, and nodes
 * sharing one client wait once, not once each: a deploy replacing 50 MQTT nodes on a dead broker
 * takes about as long as before.
 */
class MqttStopTimingTest {

  /** Stops every link at once, as a deploy does (EngineCore.stopAll: a thread a node). */
  static long stopAllMillis(List<MqttShared.Link> links) throws Exception {
    long t0 = System.nanoTime();
    List<Thread> threads = new ArrayList<>();
    for (var l : links) threads.add(Thread.ofVirtual().start(l::close));
    for (Thread t : threads) t.join();
    return (System.nanoTime() - t0) / 1_000_000;
  }

  @Test
  void fiftyNodesOnAnUnreachableBrokerStopWithoutTheWaitForAConnect() throws Exception {
    // 25 clients of their own and 25 nodes sharing one client
    List<MqttShared.Link> links = new ArrayList<>();
    for (int i = 0; i < 25; i++)
      links.add(
          MqttShared.open(
              new MqttShared.Settings("tcp://127.0.0.1:1", "dead-" + i, null, null),
              0,
              new MqttFlappingTest.Log()));
    for (int i = 0; i < 25; i++)
      links.add(
          MqttShared.open(
              new MqttShared.Settings("tcp://127.0.0.1:1", "dead-shared", null, null),
              0,
              new MqttFlappingTest.Log()));
    Thread.sleep(300); // trying and backing off
    long took = stopAllMillis(links);
    assertThat(took).as("no 3 s wait without a client to leave").isLessThan(MqttShared.CONNECT_RESOLVE_MILLIS);
    // a connection caught mid-connect (refused at once here) ends on its own thread just after
    // the stop returns (stops do not wait for a connect in flight)
    MqttFlappingTest.await(
        "every connection ended", () -> links.stream().allMatch(MqttShared.Link::ended));
    assertThat(MqttShared.openConnections()).isZero();
  }

  /** A broker that accepts the TCP connection and never answers anything. */
  static final class Hanging implements AutoCloseable {
    final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    final List<Socket> held = new CopyOnWriteArrayList<>();

    Hanging() throws IOException {
      Thread.ofVirtual()
          .start(() -> {
            try {
              while (!server.isClosed()) held.add(server.accept());
            } catch (IOException e) {
              // closed
            }
          });
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    @Override
    public void close() throws IOException {
      server.close();
      for (Socket s : held) s.close();
    }
  }

  @Test
  void nodesWhoseBrokerHangsAtConnectStopWithoutTheWaitForAConnect() throws Exception {
    try (var broker = new Hanging()) {
      List<MqttShared.Link> links = new ArrayList<>();
      for (int i = 0; i < 20; i++)
        links.add(
            MqttShared.open(
                new MqttShared.Settings(broker.url(), "hang-" + i, null, null),
                0,
                new MqttFlappingTest.Log()));
      MqttFlappingTest.await("all connecting", () -> broker.held.size() >= 20);
      long took = stopAllMillis(links);
      // the stop does not wait for a connect in flight: the connection's own thread lets it resolve
      // (stops stay instant)
      assertThat(took).as("a connect in flight is not waited for by the stop").isLessThan(MqttShared.CONNECT_RESOLVE_MILLIS);
      // and the connections end once their connects have had their bound, forced closed
      MqttFlappingTest.await(
          "every connection ended", () -> links.stream().allMatch(MqttShared.Link::ended));
    }
  }

  @Test
  void nodesConnectedToABrokerThatThenStopsAnsweringStopWithoutTheWaitForAConnect() throws Exception {
    // the broker accepts the connection and then answers nothing at all (no SUBACK, no PINGRESP)
    try (var broker = new MqttCloseTest.SilentOnSubscribe()) {
      List<MqttShared.Link> links = new ArrayList<>();
      for (int i = 0; i < 20; i++) {
        var l =
            MqttShared.open(
                new MqttShared.Settings(broker.url(), "silent-" + i, null, null),
                0,
                new MqttFlappingTest.Log());
        l.subscribe("a/#", 0, in -> {});
        links.add(l);
      }
      MqttFlappingTest.await("all connected and subscribing", () -> broker.subscribes.get() >= 20);
      long took = stopAllMillis(links);
      assertThat(took).as("a connected client's disconnect is not a 3 s wait").isLessThan(MqttShared.CONNECT_RESOLVE_MILLIS);
      for (var l : links) assertThat(l.ended()).isTrue();
    }
  }

  /** Paho's threads of these client ids now ("MQTT Call: id", "MQTT Rec: id", "MQTT Snd: id"). */
  static long pahoThreads(String idPrefix) {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t ->
            t.isAlive() && t.getName().startsWith("MQTT ") && t.getName().contains(": " + idPrefix))
        .count();
  }

  /** Whether the client side of this accepted socket has let go (end of stream or reset). */
  static boolean letGo(Socket s) {
    try {
      s.setSoTimeout(50);
      while (true) {
        if (s.getInputStream().read() < 0) return true;
      }
    } catch (java.net.SocketTimeoutException e) {
      return false;
    } catch (IOException e) {
      return true;
    }
  }

  @Test
  void nodesStoppedWhileTheirClientsConnectLeaveNoThreadsOrSocketsRoundAfterRound()
      throws Exception {
    // Stopped mid-CONNECT to a broker that accepts TCP and never answers,
    // each client kept Paho's three threads (Call, Rec, Snd) and its socket for good: close()
    // refuses while a connect is in progress, and nothing else stopped them
    try (var broker = new Hanging()) {
      for (int round = 1; round <= FullRun.rounds(5); round++) { // 5 in a full run, 1 in the quick run
        int from = broker.held.size();
        List<MqttShared.Link> links = new ArrayList<>();
        for (int i = 0; i < 10; i++)
          links.add(
              MqttShared.open(
                  new MqttShared.Settings(broker.url(), "conn-" + round + "-" + i, null, null),
                  0,
                  new MqttFlappingTest.Log()));
        int r = round;
        MqttFlappingTest.await("round " + r + " connecting", () -> broker.held.size() >= from + 10);
        MqttFlappingTest.await(
            "round " + r + ": Paho's threads running", () -> pahoThreads("conn-" + r + "-") >= 20);
        stopAllMillis(links);
        long end = System.nanoTime() + 6_000_000_000L;
        while (pahoThreads("conn-") > 0 && System.nanoTime() < end) Thread.sleep(20);
        assertThat(pahoThreads("conn-")).as("round %d: no Paho thread left", r).isZero();
        for (Socket s : broker.held.subList(from, broker.held.size()))
          assertThat(letGo(s)).as("round %d: every socket let go", r).isTrue();
      }
    }
  }

  @Test
  void nodesStoppedTheMomentTheyOpenLeaveNoThreadsOrSocketsRoundAfterRound() throws Exception {
    // stopped at once after open(), while Paho's connect thread (MQTT Con)
    // may still be starting the receiver, and with the stop's interrupt on the closing thread
    try (var broker = new Hanging()) {
      for (int round = 1; round <= FullRun.rounds(5); round++) { // 5 in a full run, 1 in the quick run
        List<MqttShared.Link> links = new ArrayList<>();
        for (int i = 0; i < 10; i++)
          links.add(
              MqttShared.open(
                  new MqttShared.Settings(broker.url(), "now-" + round + "-" + i, null, null),
                  0,
                  new MqttFlappingTest.Log()));
        stopAllMillis(links); // no wait at all
        int r = round;
        // the connection threads first: until they end, one may still be making its Paho client,
        // so a count of Paho threads taken before that can be zero and then grow
        MqttFlappingTest.await(
            "round " + r + ": every connection ended",
            () -> links.stream().allMatch(MqttShared.Link::ended));
        long end = System.nanoTime() + 8_000_000_000L;
        while (pahoThreads("now-") > 0 && System.nanoTime() < end) Thread.sleep(20);
        assertThat(pahoThreads("now-"))
            .as("round %d: no MQTT Con, Call, Rec or Snd thread left", r)
            .isZero();
      }
      long open = broker.held.stream().filter(s -> !letGo(s)).count();
      assertThat(open).as("every socket the broker took was let go").isZero();
    }
  }
}
