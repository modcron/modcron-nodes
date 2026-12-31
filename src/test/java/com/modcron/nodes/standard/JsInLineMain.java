// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.InMemoryStoreBackend;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run in a JVM of its own by {@link JsFunctionInLineTest}, with two shared threads, so the server
 * gives one turn to compute and scripts on the shared threads wait in line for it. One row a run
 * ({@code args[0]}); it prints {@code RESULT <node> <ms after the row began> <what came out>} for
 * each script node, then {@code DONE}.
 */
public final class JsInLineMain {
  private JsInLineMain() {}

  static final JsonMapper JSON = JsonMapper.builder().build();
  static final Duration SOON = Duration.ofSeconds(30);
  static final String LOOP = "for (;;) {} return message;";
  static final String PUT = "store('s').put('k', 1); return message;";

  record Script(String id, String code, int limit, String ownThread) {}

  static Engine engine;
  static long began;

  public static void main(String[] args) throws Exception {
    began = System.nanoTime();
    try {
      switch (args[0]) {
        case "held-up" -> heldUp();
        case "own-threads-used-up" -> ownThreadsUsedUp();
        case "used-up-at-the-store" -> usedUpAtTheStore();
        case "writes-in-a-loop" -> writesInALoop();
        default -> throw new IllegalArgumentException(args[0]);
      }
      System.out.println("DONE");
    } finally {
      if (engine != null) engine.shutdown(Duration.ZERO);
      System.out.flush();
      Runtime.getRuntime().halt(0);
    }
  }

  /** The store call of the first script to make one: says it began, then stands {@code millis}, whatever interrupts it. */
  static CountDownLatch atTheStore(long millis) {
    CountDownLatch in = new CountDownLatch(1);
    ScriptStores.calling =
        () -> {
          if (in.getCount() == 0) return;
          in.countDown();
          long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
          boolean interrupted = false;
          while (System.nanoTime() < until) {
            try {
              Thread.sleep(Math.max(1, TimeUnit.NANOSECONDS.toMillis(until - System.nanoTime())));
            } catch (InterruptedException e) {
              interrupted = true;
            }
          }
          if (interrupted) Thread.currentThread().interrupt();
        };
    return in;
  }

  /** A script with little computing of its own, held up in line by a loop for longer than its limit. */
  static void heldUp() throws Exception {
    CountDownLatch in = atTheStore(100);
    flow(0, new Script("X", PUT, 300, EngineSettings.OWN_THREAD_NEVER), new Script("H", LOOP, 1000, EngineSettings.OWN_THREAD_NEVER));
    send("X");
    in.await(SOON.toSeconds(), TimeUnit.SECONDS);
    send("H");
    print("X", "H");
  }

  /**
   * A limit above 1,000 ms takes a thread of its own, unless the server's own threads are used
   * up: then it runs on the shared threads, takes turns, and its time in line stays out.
   */
  static void ownThreadsUsedUp() throws Exception {
    CountDownLatch in = atTheStore(100);
    flow(
        1,
        new Script("O", LOOP, 20_000, EngineSettings.OWN_THREAD_ALWAYS),
        new Script("X", PUT, 1500, EngineSettings.OWN_THREAD_AUTO),
        new Script("H", LOOP, 3000, EngineSettings.OWN_THREAD_NEVER));
    send("O");
    Thread.sleep(500); // O has the one thread of its own
    send("X");
    in.await(SOON.toSeconds(), TimeUnit.SECONDS);
    send("H");
    print("X", "H");
  }

  /**
   * X uses up its limit at the store, then would stand in line behind a loop: ended, it leaves the
   * line at once. The loop is ended at its own limit meanwhile.
   */
  static void usedUpAtTheStore() throws Exception {
    CountDownLatch in = atTheStore(600);
    flow(0, new Script("X", PUT, 300, EngineSettings.OWN_THREAD_NEVER), new Script("H", LOOP, 1000, EngineSettings.OWN_THREAD_NEVER));
    send("X");
    in.await(SOON.toSeconds(), TimeUnit.SECONDS);
    send("H");
    print("X", "H");
  }

  /** An endless loop that writes to a store on every round, among loops that keep the line full. */
  static void writesInALoop() throws Exception {
    flow(
        0,
        new Script("W", "for (;;) { store('s').put('k', 1); } return message;", 300, EngineSettings.OWN_THREAD_NEVER),
        new Script("H", LOOP, 2000, EngineSettings.OWN_THREAD_NEVER));
    send("H");
    Thread.sleep(100);
    send("W");
    print("W", "H");
  }

  static void flow(int ownThreads, Script... scripts) throws Exception {
    var b =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(JsFunctionTimeHeldUpTest.Manual.class, JsFunctionTimeHeldUpTest.Collect.class, JsFunction.class)
            .storeBackend(new InMemoryStoreBackend());
    if (ownThreads > 0) b.ownThreads(ownThreads);
    engine = b.build();
    engine.start();
    List<Node> nodes = new ArrayList<>();
    List<Connection> wires = new ArrayList<>();
    for (Script s : scripts) {
      String id = s.id();
      var config = JSON.createObjectNode().put("code", s.code()).put("timeoutMillis", s.limit());
      if (s.code().contains("store(")) config.putArray("stores").add("s");
      var settings = new EngineSettings(null, null, null, null, null, null, null, null, null, s.ownThread());
      nodes.add(new Node("go" + id, null, "go" + id, "manual", JSON.createObjectNode(), null, null));
      nodes.add(new Node(id, null, id, "js-function", config, settings, null));
      nodes.add(new Node("c" + id, null, id, "held-up-collect", JSON.createObjectNode(), null, null));
      wires.add(new Connection("w1" + id, new Connection.From("go" + id, "out"), new Connection.To(id)));
      wires.add(new Connection("w2" + id, new Connection.From(id, "out"), new Connection.To("c" + id)));
      wires.add(new Connection("w3" + id, new Connection.From(id, "error"), new Connection.To("c" + id)));
    }
    engine.configure().putFlow(new Flow("f1", "default", "f1", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
    began = System.nanoTime();
  }

  static void send(String id) throws Exception {
    engine.operate().trigger("test", "go" + id, JSON.readTree("{}"), null, null);
  }

  static void print(String... ids) throws Exception {
    for (String id : ids) {
      within(SOON, () -> JsFunctionTimeHeldUpTest.Collect.GOT.containsKey(id));
      Long at = JsFunctionTimeHeldUpTest.Collect.AT.get(id);
      System.out.println(
          "RESULT "
              + id
              + " "
              + (at == null ? -1 : TimeUnit.NANOSECONDS.toMillis(at - began))
              + " "
              + JsFunctionTimeHeldUpTest.Collect.GOT.getOrDefault(id, "nothing came out"));
    }
  }

  static void within(Duration d, BooleanSupplier b) throws InterruptedException {
    long end = System.nanoTime() + d.toNanos();
    while (!b.getAsBoolean() && System.nanoTime() < end) Thread.sleep(10);
  }
}
