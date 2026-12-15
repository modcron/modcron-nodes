// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Field;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * A node that sends a large result "as the flow behind has room", in a real engine: a start, the
 * node under test, a slow node (or a gate that lets messages through when the test says), and
 * sinks. Used in-process by {@link RoomAllowsFlowTest} and, at the smallest server's heap, as a
 * main by {@link RoomAllowsSmallHeapTest}.
 *
 * <p>The engine side of such a result (shares, the wait for room, the words when a later share
 * gets none) comes with the engine's all-or-nothing delivery; these runs need an engine that has
 * it.
 */
final class RoomAllowsRun implements AutoCloseable {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Starts a flow when the test says. */
  @NodeType(id = "room-test-start", name = "Start", category = "triggers")
  public static class Start implements TriggerNode<NoConfig> {
    static final AtomicReference<TriggerHost<NoConfig>> HOST = new AtomicReference<>();

    @Override
    public void start(TriggerHost<NoConfig> host) {
      HOST.set(host);
    }
  }

  /** Passes a message on after a pause (config {@code micros}). */
  @NodeType(id = "room-test-slow", name = "Slow")
  public static class Slow implements ProcessNode<Slow.Config> {
    public record Config(@Field Integer micros) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) throws InterruptedException {
      TimeUnit.MICROSECONDS.sleep(host.config().micros() == null ? 100 : host.config().micros());
      return Outputs.to("out", in);
    }
  }

  static final Map<String, Semaphore> GATES = new ConcurrentHashMap<>();

  static Semaphore gate(String id) {
    return GATES.computeIfAbsent(id, k -> new Semaphore(0));
  }

  /** Passes a message on once the test has given it a permit. */
  @NodeType(id = "room-test-gate", name = "Gate")
  public static class Gate implements ProcessNode<NoConfig> {
    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws InterruptedException {
      gate(host.node().id()).acquire();
      return Outputs.to("out", in);
    }
  }

  static final Map<String, List<Message>> GOT = new ConcurrentHashMap<>();

  static List<Message> got(String key) {
    return GOT.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>());
  }

  /** Keeps what reaches it, by its key. */
  @NodeType(id = "room-test-sink", name = "Sink", outputs = {})
  public static class Sink implements ProcessNode<Sink.Config> {
    public record Config(@Field String key) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      got(host.config().key()).add(in);
      return Outputs.none();
    }
  }

  final Engine engine;

  /**
   * Starts a flow {@code start -> under test ("under") -> behind -> sink "out"}; the node under
   * test's error output goes to sink "error". {@code behind} is "room-test-slow" or
   * "room-test-gate".
   */
  RoomAllowsRun(
      Class<?> nodeClass,
      String type,
      Map<String, ?> config,
      String behind,
      long inboxBytes,
      Duration resultWait)
      throws Exception {
    GOT.clear();
    GATES.clear();
    Start.HOST.set(null);
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Start.class, Slow.class, Gate.class, Sink.class, nodeClass)
            .inboxBytes(inboxBytes)
            .resultWait(resultWait)
            .build();
    engine.start();
    List<Node> nodes =
        List.of(
            node("start", "room-test-start", Map.of()),
            node("under", type, config),
            node("behind", behind, Map.of()),
            node("sink-out", "room-test-sink", Map.of("key", "out")),
            node("sink-error", "room-test-sink", Map.of("key", "error")));
    List<Connection> wires =
        List.of(
            wire("start", "out", "under"),
            wire("under", "out", "behind"),
            wire("behind", "out", "sink-out"),
            wire("under", "error", "sink-error"));
    engine.configure().putFlow(new Flow("f", "default", "f", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (Start.HOST.get() == null && System.nanoTime() < end) Thread.sleep(10);
  }

  static Node node(String id, String type, Map<String, ?> config) {
    return new Node(id, null, id, type, JSON.valueToTree(config), null, null);
  }

  static Connection wire(String from, String output, String to) {
    return new Connection(
        from + "-" + output + "-" + to, new Connection.From(from, output), new Connection.To(to));
  }

  /** Sends the input in. */
  void send(JsonNode payload) {
    Start.HOST.get().emit("out", Start.HOST.get().newMessage(payload));
  }

  static void await(BooleanSupplier c, String what, Duration within) throws InterruptedException {
    long until = System.nanoTime() + within.toNanos();
    while (!c.getAsBoolean()) {
      if (System.nanoTime() > until) throw new AssertionError("not in time: " + what);
      Thread.sleep(10);
    }
  }

  @Override
  public void close() {
    engine.close();
    Start.HOST.set(null);
  }

  // ---------------------------------------------------------------- the inputs

  /** The node types under test: how to configure each, what to send it, and how a part is told. */
  enum Case {
    SPLIT(Split.class, "split", Map.of("mode", "array")) {
      @Override
      JsonNode input(int n, int pad) {
        var items = JSON.createArrayNode();
        String p = "p".repeat(pad);
        for (int i = 0; i < n; i++) items.add(i + ":" + p);
        return items;
      }

      @Override
      int index(Message part) {
        String s = part.payload().asString();
        return Integer.parseInt(s.substring(0, s.indexOf(':')));
      }
    },
    HTML_EXTRACT(
        HtmlExtract.class,
        "html-extract",
        Map.of(
            "extractions",
            List.of(
                Map.of("name", "t", "selector", "li", "what", "text", "many", false, "required", false)),
            "splitOn",
            "li",
            "mostMessages",
            100_000,
            "maxMib",
            8)) {
      @Override
      JsonNode input(int n, int pad) {
        StringBuilder html = new StringBuilder("<ul>");
        String p = "p".repeat(pad);
        for (int i = 0; i < n; i++) html.append("<li>").append(i).append(':').append(p).append("</li>");
        return JSON.valueToTree(html.append("</ul>").toString());
      }

      @Override
      int index(Message part) {
        String s = part.payload().path("t").asString();
        return Integer.parseInt(s.substring(0, s.indexOf(':')));
      }
    },
    JS_FUNCTION(
        JsFunction.class,
        "js-function",
        Map.of(
            "code",
            "var r = []; for (var i = 0; i < message.payload.n; i++) {"
                + " r.push(['out', {payload: {i: i, pad: message.payload.pad}}]); } return r;",
            "timeoutMillis",
            120_000)) {
      @Override
      JsonNode input(int n, int pad) {
        return JSON.createObjectNode().put("n", n).put("pad", "p".repeat(pad));
      }

      @Override
      int index(Message part) {
        return part.payload().path("i").asInt(-1);
      }
    },
    DELAY(Delay.class, "delay", Map.of("mode", "path", "delayPath", "payload.wait", "maxSeconds", 60.0)) {
      /** One message each, all waiting for the same two seconds: they fall due together. */
      @Override
      JsonNode input(int n, int pad) {
        return message(0, pad);
      }

      JsonNode message(int i, int pad) {
        return JSON.createObjectNode().put("i", i).put("wait", 2).put("pad", "p".repeat(pad));
      }

      @Override
      int count(int n) {
        return Math.min(n, 1_500);
      }

      @Override
      void feed(RoomAllowsRun run, int n, int pad) {
        for (int i = 0; i < n; i++) run.send(message(i, pad));
      }

      @Override
      int index(Message part) {
        return part.payload().path("i").asInt(-1);
      }
    };

    final Class<?> nodeClass;
    final String type;
    final Map<String, ?> config;

    Case(Class<?> nodeClass, String type, Map<String, ?> config) {
      this.nodeClass = nodeClass;
      this.type = type;
      this.config = config;
    }

    /** The message payload that gives {@code n} parts, each about {@code pad} characters. */
    abstract JsonNode input(int n, int pad);

    /** How many parts to ask for: Delay's result is bounded by what its inbox holds. */
    int count(int n) {
      return n;
    }

    /** Sends what gives {@code n} parts (by default one input; Delay is fed {@code n} messages). */
    void feed(RoomAllowsRun run, int n, int pad) {
      run.send(input(n, pad));
    }

    /** Which part (from 0) a message is, from what it holds. */
    abstract int index(Message part);
  }

  /** The indexes of what a sink got, in arrival order. */
  static List<Integer> indexes(Case c, String key) {
    List<Integer> out = new ArrayList<>();
    for (Message m : got(key)) out.add(c.index(m));
    return out;
  }

  // ---------------------------------------------------------------- the smallest server

  /** {@code <split|html> <n> <pad>}: prints {@code arrived <n> in-order <true|false> errors <n>}. */
  public static void main(String[] args) throws Exception {
    Case c =
        switch (args[0]) {
          case "html" -> Case.HTML_EXTRACT;
          case "js" -> Case.JS_FUNCTION;
          case "delay" -> Case.DELAY;
          default -> Case.SPLIT;
        };
    int n = c.count(Integer.parseInt(args[1]));
    int pad = Integer.parseInt(args[2]);
    try (RoomAllowsRun run =
        new RoomAllowsRun(
            c.nodeClass, c.type, c.config, "room-test-slow", 4L << 20, Duration.ofSeconds(60))) {
      c.feed(run, n, pad);
      await(() -> got("out").size() >= n || !got("error").isEmpty(), "all parts", Duration.ofMinutes(4));
      List<Integer> seen = indexes(c, "out");
      boolean inOrder = seen.size() == n;
      for (int i = 0; inOrder && i < n; i++) inOrder = seen.get(i) == i;
      System.out.println(
          "arrived " + seen.size() + " in-order " + inOrder + " errors " + got("error").size());
    }
    System.exit(0);
  }
}
