// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Alarm;
import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * With 1,800 refused nodes, no connection is seen for minutes: are they waiting for a place, or parked? Against the real engine and its outbound share: with the
 * share full and twenty nodes waiting, ten connections go; within a refused node's longest wait ten
 * of the waiting take their places and the "connections" alarm's count ("outbound"
 * before) drops by ten. Nobody stampedes: the waiting never reach the endpoint while refused (the
 * share refuses before the handshake), and the ten come in spread over the wait, not at once.
 */
class RefusedGetInTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** A WebSocket endpoint that accepts and holds every connection; records when each arrived. */
  static final class Endpoint implements AutoCloseable {
    final ServerSocket server = new ServerSocket(0);
    final List<Long> arrivedNanos = new CopyOnWriteArrayList<>();
    final Map<String, Socket> byNode = new ConcurrentHashMap<>();
    final List<Socket> all = new CopyOnWriteArrayList<>();

    Endpoint() throws Exception {
      Thread t = new Thread(this::accept, "endpoint");
      t.setDaemon(true);
      t.start();
    }

    void accept() {
      while (!server.isClosed()) {
        try {
          Socket s = server.accept();
          all.add(s);
          Thread h = new Thread(() -> handshake(s), "endpoint-conn");
          h.setDaemon(true);
          h.start();
        } catch (Exception e) {
          return;
        }
      }
    }

    void handshake(Socket s) {
      try {
        InputStream in = s.getInputStream();
        StringBuilder head = new StringBuilder();
        while (!head.toString().endsWith("\r\n\r\n")) {
          int c = in.read();
          if (c < 0) return;
          head.append((char) c);
        }
        Matcher key = Pattern.compile("(?i)Sec-WebSocket-Key: *(\\S+)").matcher(head);
        Matcher node = Pattern.compile("GET /feed\\?n=(\\w+)").matcher(head);
        if (!key.find() || !node.find()) return;
        String accept =
            Base64.getEncoder()
                .encodeToString(
                    MessageDigest.getInstance("SHA-1")
                        .digest(
                            (key.group(1) + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
                                .getBytes(StandardCharsets.US_ASCII)));
        s.getOutputStream()
            .write(
                ("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        + "Sec-WebSocket-Accept: "
                        + accept
                        + "\r\n\r\n")
                    .getBytes(StandardCharsets.US_ASCII));
        arrivedNanos.add(System.nanoTime());
        byNode.put(node.group(1), s);
        while (in.read() >= 0) {} // holds it; frames are read and dropped
      } catch (Exception e) {
        // closed
      }
    }

    @Override
    public void close() throws Exception {
      server.close();
      for (Socket s : all) s.close();
    }
  }

  Engine engine;
  Endpoint endpoint;
  long unit;

  @AfterEach
  void stop() throws Exception {
    WebSocketIn.defaultWaitUnitMillis = unit;
    if (engine != null) engine.shutdown(Duration.ZERO);
    if (endpoint != null) endpoint.close();
  }

  static void await(BooleanSupplier condition, Duration within, String what)
      throws InterruptedException {
    long end = System.nanoTime() + within.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) throw new AssertionError(what + ": not within " + within);
      Thread.sleep(10);
    }
  }

  Flow flowOf(int i) throws Exception {
    return new Flow(
        "f" + i,
        "default",
        "f" + i,
        "",
        List.of(
            new Node(
                "n" + i,
                null,
                "n" + i,
                "websocket-in",
                JSON.readTree(
                    "{\"mode\":\"connect\",\"url\":\"ws://127.0.0.1:"
                        + endpoint.server.getLocalPort()
                        + "/feed?n=n"
                        + i
                        + "\",\"reconnect\":true}"),
                null,
                null)),
        List.of(),
        List.of());
  }

  int waitingCount() {
    for (Alarm a : engine.monitor().alarms())
      if (a.kind().equals("connections")) {
        Matcher m = Pattern.compile("^(\\d+) nodes? (is|are) refused").matcher(a.text());
        if (m.find()) return Integer.parseInt(m.group(1));
      }
    return 0;
  }

  @Test
  void whenPlacesFreeTheWaitingTakeThemSpreadOutAndTheAlarmCountDrops() throws Exception {
    unit = WebSocketIn.defaultWaitUnitMillis;
    WebSocketIn.defaultWaitUnitMillis = 10; // a "second" of waiting is 10 ms: the cap is 3-3.6 s
    long longestWaitMillis = Math.round(WebSocketIn.REFUSED_MAX_SECONDS * 10 * 1.2);
    endpoint = new Endpoint();
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(WebSocketIn.class)
            .outboundWebSocketBytes(2176L * 1024) // fifteen places beside the streams reserve
            .build();
    engine.start();
    // find the places: more nodes than the share holds
    int nodes = 40;
    for (int i = 0; i < nodes; i++) engine.configure().putFlow(flowOf(i));
    engine.configure().deploy("test");
    await(() -> waitingCount() > 0, Duration.ofSeconds(20), "the share fills");
    // settled: the waiting are at their longest wait, the places all taken
    Thread.sleep(12_000);
    int places = endpoint.byNode.size();
    int waiting = waitingCount();
    assertThat(places + waiting).as("each node is in or waiting").isEqualTo(nodes);
    assertThat(waiting).as("enough waiting for the test").isGreaterThanOrEqualTo(20);
    assertThat(endpoint.arrivedNanos)
        .as("the waiting never reached the endpoint while refused")
        .hasSize(places);

    // ten connections go: their nodes are removed (a deploy changing only those flows)
    List<String> gone = new ArrayList<>(endpoint.byNode.keySet()).subList(0, 10);
    for (String n : gone) engine.configure().deleteFlow("f" + n.substring(1));
    long freed = System.nanoTime();
    engine.configure().deploy("test");
    for (String n : gone) endpoint.byNode.remove(n);

    await(
        () -> endpoint.byNode.size() == places,
        Duration.ofMillis(longestWaitMillis + 2_000),
        "ten of the waiting in");
    long tookMillis = (System.nanoTime() - freed) / 1_000_000;
    assertThat(tookMillis)
        .as("within a refused node's longest wait")
        .isLessThan(longestWaitMillis + 1_000);
    await(() -> waitingCount() == waiting - 10, Duration.ofSeconds(2), "the alarm's count drops");
    // exactly ten more handshakes: nobody refused touched the endpoint, nobody came twice
    assertThat(endpoint.arrivedNanos).hasSize(places + 10);
    List<Long> newcomers =
        endpoint.arrivedNanos.stream().sorted().toList().subList(places, places + 10);
    long spreadMillis = (newcomers.getLast() - newcomers.getFirst()) / 1_000_000;
    assertThat(spreadMillis)
        .as("the ten came in spread over the wait, not all at once")
        .isGreaterThan(longestWaitMillis / 20); // at once would be a few ms; seen 500-750
    System.out.printf(
        "refused-get-in: places %d, waiting %d, ten in after %d ms, spread %d ms, longest wait %d"
            + " ms%n",
        places, waiting, tookMillis, spreadMillis, longestWaitMillis);
    // and no more get in: the share is full again
    Thread.sleep(longestWaitMillis);
    assertThat(endpoint.arrivedNanos).hasSize(places + 10);
  }
}
