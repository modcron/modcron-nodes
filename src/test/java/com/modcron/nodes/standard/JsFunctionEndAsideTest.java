// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.LogQuery;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.InMemoryStoreBackend;
import com.modcron.engine.spi.StoreBackend;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.Triggerable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * A script ended (by its time limit or the memory watch) while it stands in a wait of the server,
 * here a store's write on its way to disk that no interrupt ends, leaves that wait only when the
 * wait returns. Its close used to wait for that on the one thread that keeps every script's time
 * limit and the memory watch, so no other script was ended any more: an endless loop beside it ran
 * on past its limit. Now the close runs on a thread of its own, the other scripts are ended on
 * time, and the node says in words that the ended script still waits and, when it is back, how
 * late it ended. Real engine; the disk is a latch.
 */
class JsFunctionEndAsideTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Ten times the short limit and more: a script not ended by then was not ended by its limit. */
  static final Duration SOON = Duration.ofSeconds(10);

  /** Stands in for core's Manual trigger (that node type is not a dependency of this plugin). */
  @NodeType(id = "manual", name = "Manual", category = "triggers")
  public static class Manual implements TriggerNode<NoConfig>, Triggerable<NoConfig> {
    @Override
    public void start(TriggerHost<NoConfig> host) {}
  }

  /** Keeps what reaches it, by the name of the script node before it. */
  @NodeType(id = "end-aside-collect", name = "Collect", category = "functions")
  public static class Collect implements ProcessNode<NoConfig> {
    static final Map<String, String> GOT = new ConcurrentHashMap<>();

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) {
      GOT.put(host.node().name(), in.error() == null ? "no error" : in.error().what());
      return Outputs.none();
    }
  }

  /** The disk: the next write after {@link #arm} stands until {@link #go}, whoever interrupts it. */
  static final class Disk {
    final AtomicBoolean armed = new AtomicBoolean();
    final CountDownLatch stands = new CountDownLatch(1);
    final CountDownLatch go = new CountDownLatch(1);
    final AtomicInteger interrupts = new AtomicInteger();

    void arm() {
      armed.set(true);
    }

    StoreBackend backend() {
      InMemoryStoreBackend real = new InMemoryStoreBackend();
      return (StoreBackend)
          Proxy.newProxyInstance(
              JsFunctionEndAsideTest.class.getClassLoader(),
              new Class<?>[] {StoreBackend.class},
              (p, m, a) -> {
                Object r = call(real, m, a);
                return r instanceof StoreBackend.Files f ? files(f) : r;
              });
    }

    private StoreBackend.Files files(StoreBackend.Files f) {
      return (StoreBackend.Files)
          Proxy.newProxyInstance(
              JsFunctionEndAsideTest.class.getClassLoader(),
              new Class<?>[] {StoreBackend.Files.class},
              (p, m, a) -> {
                if (m.getName().equals("write") && armed.compareAndSet(true, false)) {
                  stands.countDown();
                  boolean interrupted = false;
                  while (true) {
                    try {
                      go.await();
                      break;
                    } catch (InterruptedException e) {
                      interrupts.incrementAndGet();
                      interrupted = true;
                    }
                  }
                  if (interrupted) Thread.currentThread().interrupt();
                }
                return call(f, m, a);
              });
    }

    private static Object call(Object on, java.lang.reflect.Method m, Object[] a)
        throws Throwable {
      try {
        m.setAccessible(true);
        return m.invoke(on, a);
      } catch (InvocationTargetException e) {
        throw e.getCause();
      }
    }
  }

  static final String PUT = "store('s').put('wait', 1); return message;";
  static final String LOOP = "for (;;) {} return message;";

  /** On the shared threads, as a script of a short limit runs by default. */
  static final EngineSettings SHARED =
      new EngineSettings(
          null, null, null, null, null, null, null, null, null, EngineSettings.OWN_THREAD_NEVER);

  final Disk disk = new Disk();
  Engine engine;
  final long stillWaiting = JsFunction.stillWaitingNanos;

  @AfterEach
  void close() throws InterruptedException {
    disk.go.countDown();
    JsFunction.stillWaitingNanos = stillWaiting;
    if (engine != null) engine.shutdown(Duration.ZERO);
    // the next test counts the closes and their threads from none
    assertThat(within(SOON, () -> JsFunction.closesAside.get() == 0)).isTrue();
  }

  /** Script nodes by name, code and time limit; each fed by a Manual "go" + name, both outputs collected. */
  void flow(Object... nameCodeLimit) throws Exception {
    Collect.GOT.clear();
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Manual.class, Collect.class, JsFunction.class)
            .storeBackend(disk.backend())
            .build();
    engine.start();
    List<Node> nodes = new ArrayList<>();
    List<Connection> wires = new ArrayList<>();
    for (int i = 0; i < nameCodeLimit.length; i += 3) {
      String id = (String) nameCodeLimit[i];
      String code = (String) nameCodeLimit[i + 1];
      var config = JSON.createObjectNode().put("code", code).put("timeoutMillis", (Integer) nameCodeLimit[i + 2]);
      if (code.contains("store(")) config.putArray("stores").add("s");
      nodes.add(new Node("go" + id, null, "go" + id, "manual", JSON.createObjectNode(), null, null));
      nodes.add(new Node(id, null, id, "js-function", config, SHARED, null));
      nodes.add(new Node("c" + id, null, id, "end-aside-collect", JSON.createObjectNode(), null, null));
      wires.add(new Connection("w1" + id, new Connection.From("go" + id, "out"), new Connection.To(id)));
      wires.add(new Connection("w2" + id, new Connection.From(id, "out"), new Connection.To("c" + id)));
      wires.add(new Connection("w3" + id, new Connection.From(id, "error"), new Connection.To("c" + id)));
    }
    engine.configure().putFlow(new Flow("f1", "default", "f1", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
  }

  void send(String id, String payload) throws Exception {
    engine.operate().trigger("test", "go" + id, JSON.readTree(payload), null, null);
  }

  static boolean within(Duration d, BooleanSupplier b) throws InterruptedException {
    long end = System.nanoTime() + d.toNanos();
    while (!b.getAsBoolean()) {
      if (System.nanoTime() > end) return false;
      Thread.sleep(10);
    }
    return true;
  }

  /** A's limit runs out while it stands in its store's write, and its close has begun. */
  void aStandsEnded(int limit) throws Exception {
    disk.arm();
    send("A", "{}");
    assertThat(disk.stands.await(SOON.toSeconds(), java.util.concurrent.TimeUnit.SECONDS))
        .as("A stands in its store's write")
        .isTrue();
    // the close interrupts the script's thread: the write sees it, and stands on
    assertThat(within(SOON.plusMillis(limit), () -> disk.interrupts.get() > 0))
        .as("A was ended at its limit and its close began")
        .isTrue();
  }

  List<String> nodeLog(String nodeId) {
    return engine.operate().log(new LogQuery(null, null, null, nodeId, null, 1000, null)).stream()
        .map(l -> l.text())
        .toList();
  }

  @Test
  void aLoopIsEndedAtItsLimitWhileAnEndedScriptStillWaitsForTheServer() throws Exception {
    int limit = JsTestLimits.RUNAWAY_MILLIS;
    flow("A", PUT, limit, "B", LOOP, limit);
    aStandsEnded(limit);
    send("B", "{}");
    assertThat(within(SOON, () -> Collect.GOT.containsKey("B")))
        .as("B's endless loop ended while A still stands in its write")
        .isTrue();
    assertThat(Collect.GOT.get("B"))
        .isEqualTo("The script ran longer than the time limit of " + limit + " ms");
    assertThat(Collect.GOT).doesNotContainKey("A");
    assertThat(
            Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().equals(JsFunction.CLOSER) && t.isAlive()))
        .as("A's close waits on a platform thread of its own")
        .singleElement()
        .matches(t -> !t.isVirtual());

    disk.go.countDown();
    assertThat(within(SOON, () -> Collect.GOT.containsKey("A"))).as("A ends once its write returns").isTrue();
    assertThat(Collect.GOT.get("A")).startsWith("The script ran longer than the time limit of " + limit + " ms");
    assertThat(within(SOON, () -> JsFunction.closesAside.get() == 0))
        .as("no close is left waiting, and no thread for one")
        .isTrue();
    // the worker's own close of the ended realm, beside the one aside, returned: it takes the next
    // message on a new realm
    Collect.GOT.remove("A");
    send("A", "{}");
    assertThat(within(SOON, () -> Collect.GOT.containsKey("A"))).as("A's worker is back").isTrue();
    assertThat(Collect.GOT.get("A")).isEqualTo("no error");
  }

  @Test
  void theMemoryWatchStillEndsAScriptWhileAnEndedScriptStillWaitsForTheServer() throws Exception {
    int limit = JsTestLimits.RUNAWAY_MILLIS;
    flow("A", PUT, limit, "G", "if (!message.payload.grow) return message; " + LOOP, 60_000);
    send("G", "{}"); // a realm, warm
    assertThat(within(SOON, () -> "no error".equals(Collect.GOT.get("G")))).isTrue();
    Collect.GOT.clear();
    aStandsEnded(limit);

    Runnable restore = JsFunctionMemoryWatchTest.heapPastTheBound();
    try {
      send("G", "{\"grow\":true}");
      assertThat(within(SOON, () -> Collect.GOT.containsKey("G")))
          .as("the memory watch ended G (limit 60 s) while A still stands in its write")
          .isTrue();
    } finally {
      restore.run();
    }
    assertThat(Collect.GOT.get("G")).isEqualTo(JsFunction.memoryWords(0));
  }

  /**
   * The memory watch's end goes aside too: a script it ends while that script stands in a wait of
   * the server does not hold up the time limit of another.
   */
  @Test
  void aLoopIsEndedAtItsLimitWhileAScriptTheMemoryWatchEndedStillWaitsForTheServer()
      throws Exception {
    int limit = JsTestLimits.RUNAWAY_MILLIS;
    flow("A", PUT, 60_000, "B", LOOP, limit);
    disk.arm();
    send("A", "{}");
    assertThat(disk.stands.await(SOON.toSeconds(), TimeUnit.SECONDS))
        .as("A stands in its store's write")
        .isTrue();
    long ended = JsFunction.memoryEnded();
    Runnable restore = JsFunctionMemoryWatchTest.heapPastTheBound();
    try {
      assertThat(within(SOON, () -> JsFunction.memoryEnded() > ended && disk.interrupts.get() > 0))
          .as("the memory watch ended A (limit 60 s) in its write, and its close began")
          .isTrue();
    } finally {
      restore.run();
    }

    send("B", "{}");
    assertThat(within(SOON, () -> Collect.GOT.containsKey("B")))
        .as("B's endless loop ended while A, ended by the memory watch, still stands in its write")
        .isTrue();
    assertThat(Collect.GOT.get("B"))
        .isEqualTo("The script ran longer than the time limit of " + limit + " ms");
    assertThat(Collect.GOT).doesNotContainKey("A");

    disk.go.countDown();
    assertThat(within(SOON, () -> Collect.GOT.containsKey("A"))).as("A ends once its write returns").isTrue();
    assertThat(Collect.GOT.get("A")).startsWith("The script was stopped because the server");
  }

  @Test
  void theNodeSaysOnceThatAnEndedScriptStillWaitsAndItsErrorThenSaysHowLateItEnded()
      throws Exception {
    JsFunction.stillWaitingNanos = Duration.ofSeconds(1).toNanos();
    int limit = JsTestLimits.RUNAWAY_MILLIS;
    flow("A", PUT, limit, "B", LOOP, limit);
    String start = "The script for message ";

    // a loop ended on time: its close does not wait, so nothing is said of it
    send("B", "{}");
    assertThat(within(SOON, () -> Collect.GOT.containsKey("B"))).isTrue();
    // its close has returned, which cancels the look that would say it
    assertThat(within(SOON, () -> JsFunction.closesAside.get() == 0)).isTrue();
    assertThat(nodeLog("B")).noneMatch(l -> l.startsWith(start));
    assertThat(Collect.GOT.get("B")).doesNotContain(" It ended ");

    long endedBefore = System.nanoTime();
    aStandsEnded(limit);
    assertThat(within(SOON, () -> nodeLog("A").stream().anyMatch(l -> l.startsWith(start))))
        .as("the node log says A still waits")
        .isTrue();
    String line = nodeLog("A").stream().filter(l -> l.startsWith(start)).findFirst().orElseThrow();
    String id = line.substring(start.length(), line.indexOf(' ', start.length()));
    assertThat(id).isNotBlank();
    assertThat(line)
        .isEqualTo(
            "The script for message "
                + id
                + " passed its time limit of "
                + limit
                + " ms 1 second ago while it was waiting for the server (for example for a store),"
                + " and ends as soon as that wait returns. The time limits of other scripts go on"
                + " meanwhile.");

    // the close stands a while longer: the words then count from the end, not from anything else
    long standing = System.nanoTime() + Duration.ofSeconds(3).toNanos();
    while (System.nanoTime() < standing) Thread.sleep(50);
    disk.go.countDown();
    assertThat(within(SOON, () -> Collect.GOT.containsKey("A"))).isTrue();
    long sinceEnded = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - endedBefore) + 1;
    String words = Collect.GOT.get("A");
    String head = "The script ran longer than the time limit of " + limit + " ms. It ended ";
    String tail =
        " seconds after that: it was waiting for the server (for example for a store) when it was"
            + " stopped.";
    assertThat(words).startsWith(head).endsWith(tail);
    long late = Long.parseLong(words.substring(head.length(), words.length() - tail.length()));
    assertThat(late).as(words).isBetween(4L, sinceEnded);
    assertThat(nodeLog("A").stream().filter(l -> l.startsWith(start))).as("said once").hasSize(1);
  }

  /**
   * When no thread can be started for a close, the watchdog closes the script itself, as before,
   * and the server log says that the time limits of other scripts may wait meanwhile.
   */
  @Test
  void whenNoThreadCanStartTheWatchdogStillEndsTheScriptAndTheServerLogSaysSo() throws Exception {
    List<String> serverLog = new java.util.concurrent.CopyOnWriteArrayList<>();
    var logger = java.util.logging.Logger.getLogger(JsFunction.class.getName());
    var handler =
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord r) {
            serverLog.add(r.getMessage());
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    logger.addHandler(handler);
    JsFunction.closerStarting =
        () -> {
          throw new IllegalStateException("no thread for a test");
        };
    try {
      int limit = JsTestLimits.RUNAWAY_MILLIS;
      flow("B", LOOP, limit);
      send("B", "{}");
      assertThat(within(SOON, () -> Collect.GOT.containsKey("B"))).as("B ended all the same").isTrue();
      assertThat(Collect.GOT.get("B"))
          .isEqualTo("The script ran longer than the time limit of " + limit + " ms");
      assertThat(serverLog)
          .anyMatch(l -> l.startsWith("JS Function could not start a thread to end a script"));
    } finally {
      JsFunction.closerStarting = null;
      logger.removeHandler(handler);
    }
  }

  /** The node's figure is the server's for a late write to disk, so the two speak together. */
  @Test
  void stillWaitingIsTheServersOwnFigureForALateWriteToDisk() throws Exception {
    var field = Class.forName("com.modcron.engine.internal.DiskTasks").getDeclaredField("SLOW_NANOS");
    field.setAccessible(true);
    assertThat(JsFunction.STILL_WAITING_NANOS).isEqualTo(field.getLong(null));
  }
}
