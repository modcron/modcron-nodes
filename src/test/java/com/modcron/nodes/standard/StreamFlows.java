// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Engine;
import com.modcron.engine.EngineBuilder;
import com.modcron.engine.EngineLimits;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.configuration.StreamConnection;
import com.modcron.engine.spi.FileAreas;
import com.modcron.node.Field;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamNode;
import com.modcron.node.StreamOuts;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import tools.jackson.databind.json.JsonMapper;

/**
 * A real engine for flows with streams: a file area, a trigger the test fires, and test node types
 * that collect messages, read streams slowly, hold a stream at a gate, or fail part-way.
 */
final class StreamFlows implements AutoCloseable {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Starts a flow when the test says. */
  @NodeType(id = "streams-test-start", name = "Start", category = "triggers")
  public static class Start implements TriggerNode<NoConfig> {
    static final AtomicReference<TriggerHost<NoConfig>> HOST = new AtomicReference<>();

    @Override
    public void start(TriggerHost<NoConfig> host) {
      HOST.set(host);
    }
  }

  /** Collects what reaches it, by its key; sleeps that many milliseconds on each first. */
  @NodeType(id = "streams-test-sink", name = "Sink")
  public static class Sink implements ProcessNode<Sink.Config> {
    static final Map<String, LinkedBlockingQueue<Message>> GOT = new ConcurrentHashMap<>();
    static final Map<String, AtomicLong> COUNTED = new ConcurrentHashMap<>();

    public record Config(@Field String key, @Field Integer sleepMs, @Field Boolean countOnly) {}

    static LinkedBlockingQueue<Message> of(String key) {
      return GOT.computeIfAbsent(key, k -> new LinkedBlockingQueue<>());
    }

    static AtomicLong count(String key) {
      return COUNTED.computeIfAbsent(key, k -> new AtomicLong());
    }

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
      Config c = host.config();
      if (c.sleepMs() != null && c.sleepMs() > 0) Thread.sleep(c.sleepMs());
      if (!Boolean.TRUE.equals(c.countOnly())) of(c.key()).add(in);
      count(c.key()).incrementAndGet();
      return Outputs.none();
    }
  }

  /** Passes each message on by 'out', sleeping a millisecond every 100 messages: slower than a reader. */
  @NodeType(id = "streams-test-slow", name = "Slow")
  public static class Slow implements ProcessNode<NoConfig> {
    final AtomicLong n = new AtomicLong();

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws Exception {
      if (n.incrementAndGet() % 100 == 0) host.sleep(java.time.Duration.ofMillis(1));
      return Outputs.to("out", in);
    }
  }

  /** Passes each message on by 'out', except one with the end-of-stream tag, which it drops. */
  @NodeType(id = "streams-test-drop-last", name = "Drop last")
  public static class DropLast implements ProcessNode<NoConfig> {
    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) {
      return in.tags().contains(StreamBuffer.END_TAG) ? Outputs.none() : Outputs.to("out", in);
    }
  }

  /** Reads a mebibyte of its stream, then waits at the gate until the test opens it; then reads on. */
  @NodeType(id = "streams-test-gate", name = "Gate", outputs = {}, streamInputs = {"in"})
  public static class Gate implements ProcessNode<NoConfig>, StreamNode<NoConfig> {
    static volatile CountDownLatch reached = new CountDownLatch(1);
    static volatile CountDownLatch open = new CountDownLatch(1);

    static void reset() {
      reached = new CountDownLatch(1);
      open = new CountDownLatch(1);
    }

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) {
      return Outputs.none();
    }

    @Override
    public void onStream(StreamIn in, StreamOuts outs, StreamHost<NoConfig> host) throws Exception {
      in.body().readNBytes(1 << 20);
      reached.countDown();
      open.await();
      in.body().transferTo(java.io.OutputStream.nullOutputStream());
    }
  }

  /** Reads a mebibyte of its stream, then fails. */
  @NodeType(id = "streams-test-failing", name = "Failing", outputs = {}, streamInputs = {"in"})
  public static class Failing implements ProcessNode<NoConfig>, StreamNode<NoConfig> {
    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) {
      return Outputs.none();
    }

    @Override
    public void onStream(StreamIn in, StreamOuts outs, StreamHost<NoConfig> host) throws Exception {
      in.body().readNBytes(1 << 20);
      throw new NodeError("the test fails this stream");
    }
  }

  final Engine engine;
  final List<Node> nodes = new ArrayList<>();
  final List<Connection> wires = new ArrayList<>();
  final List<StreamConnection> pipes = new ArrayList<>();

  StreamFlows(Path area, Consumer<EngineBuilder> more) {
    Sink.GOT.clear();
    Sink.COUNTED.clear();
    Start.HOST.set(null);
    Gate.reset();
    EngineBuilder b =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(
                Start.class,
                Sink.class,
                Gate.class,
                Slow.class,
                Failing.class,
                DropLast.class,
                FileRead.class,
                FileWrite.class,
                StreamBuffer.class,
                StreamNodeType.class,
                Csv.class)
            .fileAreas(new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0));
    if (more != null) more.accept(b);
    engine = b.build();
    engine.start();
    node("start", "streams-test-start", Map.of());
  }

  /** Engine limits with this grace for running streams at a deploy or a stop. */
  static EngineLimits grace(Duration grace) {
    return limits(grace, EngineLimits.DEFAULTS.messageLogSize());
  }

  /**
   * Engine limits with this grace, and a message log of this many entries: a server bounds its log
   * by bytes (its share of the heap), the engine alone by entries, 100,000 by default.
   */
  static EngineLimits limits(Duration grace, int messageLogSize) {
    EngineLimits d = EngineLimits.DEFAULTS;
    return new EngineLimits(
        d.timeLimitPerMessage(),
        d.hopLimit(),
        d.crashesBeforeHardFailed(),
        grace,
        d.drainTimeLimit(),
        d.versionsKept(),
        messageLogSize,
        d.nodeLogSize(),
        d.eventLogSize(),
        d.recentMessagesPerNode(),
        d.contextSaveInterval(),
        d.statusInterval(),
        d.pluginHeldAfter(),
        d.listeningWait());
  }

  StreamFlows node(String id, String type, Object config) {
    nodes.add(new Node(id, null, id, type, JSON.valueToTree(config), null, null));
    return this;
  }

  /** A node with engine settings, such as its workers. */
  StreamFlows node(String id, String type, Object config, com.modcron.engine.configuration.EngineSettings settings) {
    nodes.add(new Node(id, null, id, type, JSON.valueToTree(config), settings, null));
    return this;
  }

  /** The draft check's errors, in words. */
  List<String> checkErrors() throws Exception {
    engine.configure().putFlow(flow());
    return engine.configure().check().problems().stream()
        .filter(p -> p.severity().name().equals("ERROR"))
        .map(p -> p.field() + ": " + p.message())
        .toList();
  }

  /** A sink collecting under its own id. */
  StreamFlows sink(String id) {
    return node(id, "streams-test-sink", Map.of("key", id));
  }

  StreamFlows wire(String from, String output, String to) {
    wires.add(
        new Connection(
            from + "-" + output + "-" + to, new Connection.From(from, output), new Connection.To(to)));
    return this;
  }

  StreamFlows pipe(String from, String output, String to, String input) {
    pipes.add(
        new StreamConnection(
            from + "-" + output + "-" + to,
            new StreamConnection.From(from, output),
            new StreamConnection.To(to, input),
            null));
    return this;
  }

  Flow flow() {
    return new Flow("f", "default", "f", "", nodes, wires, List.of(), List.of(), null, null, pipes);
  }

  void deploy() throws Exception {
    engine.configure().putFlow(flow());
    var errors =
        engine.configure().check().problems().stream()
            .filter(p -> p.severity().name().equals("ERROR"))
            .toList();
    if (!errors.isEmpty()) throw new AssertionError(errors.toString());
    engine.configure().deploy("test");
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (Start.HOST.get() == null && System.nanoTime() < end) Thread.sleep(10);
  }

  void fire(Object payload) {
    Start.HOST.get().emit("out", Start.HOST.get().newMessage(JSON.valueToTree(payload)));
  }

  static Message await(String key, Duration within) throws InterruptedException {
    Message m = Sink.of(key).poll(within.toMillis(), TimeUnit.MILLISECONDS);
    if (m == null) throw new AssertionError("nothing reached " + key + " within " + within);
    return m;
  }

  static List<Message> all(String key) {
    return new ArrayList<>(Sink.of(key));
  }

  static void awaitCount(String key, long n, Duration within) throws InterruptedException {
    long end = System.nanoTime() + within.toNanos();
    while (Sink.count(key).get() < n) {
      if (System.nanoTime() > end)
        throw new AssertionError(key + ": " + Sink.count(key).get() + " of " + n + " within " + within);
      Thread.sleep(10);
    }
  }

  /**
   * Ends the test's engine at once. A stream still open when the test is done (a run Stream Collect
   * keeps open, a call that waits) would otherwise be given the stop's full grace, 30 s, each time; a
   * test of what a stop does to a stream stops {@code engine} itself.
   */
  @Override
  public void close() {
    Gate.open.countDown();
    engine.shutdown(com.modcron.engine.ShutdownMode.HARD, java.time.Duration.ZERO);
  }
}
