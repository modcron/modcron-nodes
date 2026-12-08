// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Alarm;
import com.modcron.engine.Engine;
import com.modcron.engine.SocketFigures;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.NamedSocket;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import tools.jackson.databind.json.JsonMapper;

/**
 * A real engine with one socket, a trigger on it and a gate behind the trigger that holds every
 * message until it is opened: a flow that is behind. The engine's memory gauge is a number the test
 * sets, so "the flow cannot take more" is exact and the heap is the JVM's own.
 */
public final class BehindFlow implements AutoCloseable {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Holds each message until released; remembers what it was given, in order. */
  @NodeType(id = "behind-gate", name = "Behind gate", category = "functions")
  public static class Gate implements ProcessNode<NoConfig> {
    static final Semaphore OPEN = new Semaphore(0);

    /**
     * What each message started with, up to the first "x" (the tests' padding); never the padding.
     */
    static final List<String> TAKEN = new CopyOnWriteArrayList<>();

    static final java.util.concurrent.atomic.AtomicLong BYTES =
        new java.util.concurrent.atomic.AtomicLong();

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws Exception {
      OPEN.acquire();
      var text = in.payload().get("payload");
      String t = text == null ? "" : text.asString();
      BYTES.addAndGet(t.length());
      int pad = t.indexOf('x');
      TAKEN.add(pad < 0 ? t : t.substring(0, pad));
      return Outputs.none();
    }
  }

  final AtomicLong used = new AtomicLong(10);
  final Engine engine;
  final String socket;

  /**
   * @param trigger the trigger type under test
   * @param socketName the socket's name
   * @param protocol tcp or udp
   * @param maxConnections the socket's limit (the operator's default is 100)
   * @param config the trigger's config as JSON
   */
  BehindFlow(
      Class<?> trigger, String socketName, String protocol, int maxConnections, String config)
      throws Exception {
    this(trigger, socketName, protocol, maxConnections, config, 1 << 20);
  }

  /** As above, with the most bytes an inbox may hold. */
  BehindFlow(
      Class<?> trigger,
      String socketName,
      String protocol,
      int maxConnections,
      String config,
      long inboxBytes)
      throws Exception {
    Gate.OPEN.drainPermits();
    Gate.TAKEN.clear();
    Gate.BYTES.set(0);
    this.socket = socketName;
    String type = trigger.getAnnotation(NodeType.class).id();
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(trigger, Gate.class)
            .sockets(
                List.of(
                    new NamedSocket(
                        socketName,
                        protocol,
                        freePort(protocol),
                        "127.0.0.1",
                        java.util.Set.of(),
                        maxConnections)))
            .memoryHighWater(0.8)
            .memoryGauge(used::get, () -> 100)
            .memoryCalm(Duration.ofSeconds(1))
            .inboxBytes(inboxBytes)
            .build();
    engine.start();
    engine
        .configure()
        .putFlow(
            new Flow(
                "f1",
                "default",
                "f1",
                "",
                List.of(
                    new Node("t", null, "t", type, JSON.readTree(config), null, null),
                    new Node("g", null, "g", "behind-gate", JSON.readTree("{}"), null, null)),
                List.of(
                    new Connection("c1", new Connection.From("t", "out"), new Connection.To("g"))),
                List.of()));
    engine.configure().deploy("test");
    await(() -> figures().listening() != null, Duration.ofSeconds(10));
  }

  private static int freePort(String protocol) throws java.io.IOException {
    var lo = java.net.InetAddress.getByName("127.0.0.1");
    if ("udp".equals(protocol)) {
      try (var d = new java.net.DatagramSocket(0, lo)) {
        return d.getLocalPort();
      }
    }
    try (var s = new java.net.ServerSocket(0, 1, lo)) {
      return s.getLocalPort();
    }
  }

  SocketFigures figures() {
    return engine.monitor().sockets().stream()
        .filter(f -> f.name().equals(socket))
        .findFirst()
        .orElseThrow();
  }

  /** How many of the trigger's emits the engine has refused. */
  long refused() {
    return engine.monitor().status(null, null).stream()
        .filter(n -> n.nodeId().equals("t"))
        .mapToLong(n -> n.refused())
        .sum();
  }

  int port() {
    return figures().port();
  }

  /** The node's own alarm now, or null. */
  Alarm nodeAlarm() {
    return engine.monitor().alarms().stream()
        .filter(a -> "node".equals(a.kind()))
        .findFirst()
        .orElse(null);
  }

  /**
   * The gate holds what it has; the memory gauge says the server has no room: the gate's inbox
   * shuts.
   */
  void behind() throws InterruptedException {
    used.set(90);
    await(() -> !engine.monitor().alarms().isEmpty(), Duration.ofSeconds(10));
  }

  /** The gate takes what is waiting, and the memory is free again. */
  void relieve() {
    used.set(10);
    Gate.OPEN.release(1_000_000);
  }

  static void await(BooleanSupplier condition, Duration within) throws InterruptedException {
    long end = System.nanoTime() + within.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) throw new AssertionError("not within " + within);
      Thread.sleep(10);
    }
  }

  @Override
  public void close() {
    Gate.OPEN.release(1_000_000);
    engine.close();
  }
}
