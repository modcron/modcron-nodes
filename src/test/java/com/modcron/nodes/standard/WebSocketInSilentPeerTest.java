// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Alarm;
import com.modcron.engine.EngineLimits;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * WebSocket In in connect mode, at a remote that takes the TCP connection and never answers the
 * upgrade. The server bounds an opening (setting {@code modcron.http.websocket-opening}, 1.5 s
 * here): the node is told it could not connect, in those words, tries again as after any failed
 * connect, and raises its 'Not connected' alarm after the usual failed tries in a row. A real
 * engine, so the bound can be set low.
 */
class WebSocketInSilentPeerTest {
  ServerSocket remote;
  final List<Socket> taken = new CopyOnWriteArrayList<>();
  final AtomicInteger accepted = new AtomicInteger();

  @BeforeEach
  void listen() throws Exception {
    remote = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
    Thread.ofVirtual()
        .start(
            () -> {
              while (!remote.isClosed()) {
                try {
                  taken.add(remote.accept()); // takes the connection, never answers
                  accepted.incrementAndGet();
                } catch (Exception e) {
                  return;
                }
              }
            });
  }

  @AfterEach
  void close() throws Exception {
    for (Socket s : taken) s.close();
    remote.close();
  }

  static final String WORDS =
      "could not connect: the opening was not answered within 1.5 seconds"
          + " (modcron.http.websocket-opening)";

  @Test
  void aRemoteThatNeverAnswersTheUpgradeEndsTheOpeningInWordsTriesAgainAndRaisesTheAlarm(
      @TempDir Path area) throws Exception {
    EngineLimits limits = EngineLimits.DEFAULTS.withOutboundOpening(Duration.ofMillis(1500));
    try (StreamFlows f = new StreamFlows(area, b -> b.nodeTypes(WebSocketIn.class).limits(limits))) {
      long t0 = System.nanoTime();
      f.node(
              "ws",
              "websocket-in",
              Map.of(
                  "mode", "connect",
                  "url", "ws://127.0.0.1:" + remote.getLocalPort() + "/feed",
                  "reconnect", true))
          .deploy();

      MqttNodesTest.awaitTrue("the 'Not connected' alarm", () -> alarm(f) != null);
      long took = (System.nanoTime() - t0) / 1_000_000;
      String text = alarm(f).text();
      assertThat(text).as(text).startsWith("Not connected since ").contains(": " + WORDS + ". Trying again in ");
      // three openings ran out (1.5 s each) before it: the server's bound, not a wait of the node's
      assertThat(accepted.get()).as("tries of the remote").isGreaterThanOrEqualTo(3);
      assertThat(took).as(text).isGreaterThanOrEqualTo(3 * 1500L).isLessThan(30_000L);

      MqttNodesTest.awaitTrue("one more try after the alarm", () -> accepted.get() >= 4);
    }
  }

  static Alarm alarm(StreamFlows f) {
    return f.engine.monitor().alarms().stream()
        .filter(a -> "ws".equals(a.nodeId()))
        .findFirst()
        .orElse(null);
  }
}
