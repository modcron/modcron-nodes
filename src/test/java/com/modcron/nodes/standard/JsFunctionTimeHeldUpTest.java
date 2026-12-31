// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.InMemoryStoreBackend;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.Triggerable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * A script's time limit leaves out the time the server holds it up in line, waiting for its turn to
 * compute ({@code NodeHost.timeHeldUp()}), and counts everything else: the script's own computing
 * and the waits it asked for itself, such as a store's write. The plugin's tests are built for a
 * Node API without that call, so the server's line is a stand-in ({@link TimeHeldUp#standIn}): a
 * store call can be made to wait, counted as time in line or not. Real engine.
 */
class JsFunctionTimeHeldUpTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Far past every limit here: a script not done by then was never ended. */
  static final Duration SOON = Duration.ofSeconds(20);

  static final int LIMIT = JsTestLimits.RUNAWAY_MILLIS;

  static final String GET = "store('s').get('k'); return message;";
  static final String GET_THEN_LOOP = "store('s').get('k'); for (;;) {} return message;";
  static final String LOOP = "for (;;) {} return message;";

  static String limitWords(int limit) {
    return "The script ran longer than the time limit of " + limit + " ms";
  }

  /** Stands in for core's Manual trigger (that node type is not a dependency of this plugin). */
  @NodeType(id = "manual", name = "Manual", category = "triggers")
  public static class Manual implements TriggerNode<NoConfig>, Triggerable<NoConfig> {
    @Override
    public void start(TriggerHost<NoConfig> host) {}
  }

  /** Keeps what reaches it, and when, by the name of the script node before it. */
  @NodeType(id = "held-up-collect", name = "Collect", category = "functions")
  public static class Collect implements ProcessNode<NoConfig> {
    static final Map<String, String> GOT = new ConcurrentHashMap<>();
    static final Map<String, Long> AT = new ConcurrentHashMap<>();

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) {
      AT.put(host.node().name(), System.nanoTime());
      GOT.put(host.node().name(), in.error() == null ? "no error" : in.error().what());
      return Outputs.none();
    }
  }

  /**
   * The time one handler call was held up in line, as the server's call tells it: what it stood in
   * line, and while it stands there, up to the moment of asking. One value, so a look never reads
   * it half old, half new.
   */
  static final class Held implements Supplier<Duration> {
    final long made = System.nanoTime();
    private long sum;
    private long since;

    @Override
    public synchronized Duration get() {
      return Duration.ofNanos(sum + (since == 0 ? 0 : System.nanoTime() - since));
    }

    synchronized void inLine() {
      since = System.nanoTime();
    }

    synchronized void out() {
      sum += System.nanoTime() - since;
      since = 0;
    }
  }

  /**
   * What the next store call does: compute first, if {@code computes}, until {@code leftMillis} of
   * the limit are left (below zero: used up by that much), then wait {@code millis}, counted as
   * time in line or not.
   */
  record Hold(long millis, boolean inLine, boolean computes, long leftMillis) {
    static Hold inLine(long millis) {
      return new Hold(millis, true, false, 0);
    }

    static Hold atTheStore(long millis) {
      return new Hold(millis, false, false, 0);
    }

    static Hold inLineWithLeft(long millis, long leftMillis) {
      return new Hold(millis, true, true, leftMillis);
    }
  }

  final Map<Thread, Held> calls = new ConcurrentHashMap<>();
  final ConcurrentLinkedQueue<Hold> holds = new ConcurrentLinkedQueue<>();

  Engine engine;

  void line() {
    TimeHeldUp.standIn =
        host -> {
          Held h = new Held();
          calls.put(Thread.currentThread(), h);
          return h;
        };
    ScriptStores.calling =
        () -> {
          Hold hold = holds.poll();
          if (hold == null) return;
          Held h = calls.get(Thread.currentThread());
          if (hold.computes()) {
            long left = TimeUnit.MILLISECONDS.toNanos(hold.leftMillis());
            while (TimeUnit.MILLISECONDS.toNanos(LIMIT) + h.get().toNanos() - (System.nanoTime() - h.made) > left) {
              Thread.onSpinWait();
            }
          }
          if (hold.inLine()) h.inLine();
          try {
            Thread.sleep(hold.millis());
          } catch (InterruptedException e) {
            // an ended script leaves the line at once, as a server with the line lets it
            Thread.currentThread().interrupt();
          } finally {
            if (hold.inLine()) h.out();
          }
        };
  }

  @AfterEach
  void close() {
    TimeHeldUp.standIn = null;
    ScriptStores.calling = null;
    if (engine != null) engine.shutdown(Duration.ZERO);
  }

  /** On the shared threads, where a script takes turns. */
  static final EngineSettings SHARED =
      new EngineSettings(
          null, null, null, null, null, null, null, null, null, EngineSettings.OWN_THREAD_NEVER);

  /** Script nodes by name, code and time limit; each fed by a Manual "go" + name, both outputs collected. */
  void flow(Object... nameCodeLimit) throws Exception {
    Collect.GOT.clear();
    Collect.AT.clear();
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Manual.class, Collect.class, JsFunction.class)
            .storeBackend(new InMemoryStoreBackend())
            .build();
    engine.start();
    List<Node> nodes = new ArrayList<>();
    List<Connection> wires = new ArrayList<>();
    for (int i = 0; i < nameCodeLimit.length; i += 3) {
      String id = (String) nameCodeLimit[i];
      String code = (String) nameCodeLimit[i + 1];
      var config =
          JSON.createObjectNode().put("code", code).put("timeoutMillis", (Integer) nameCodeLimit[i + 2]);
      if (code.contains("store(")) config.putArray("stores").add("s");
      nodes.add(new Node("go" + id, null, "go" + id, "manual", JSON.createObjectNode(), null, null));
      nodes.add(new Node(id, null, id, "js-function", config, SHARED, null));
      nodes.add(new Node("c" + id, null, id, "held-up-collect", JSON.createObjectNode(), null, null));
      wires.add(new Connection("w1" + id, new Connection.From("go" + id, "out"), new Connection.To(id)));
      wires.add(new Connection("w2" + id, new Connection.From(id, "out"), new Connection.To("c" + id)));
      wires.add(new Connection("w3" + id, new Connection.From(id, "error"), new Connection.To("c" + id)));
    }
    engine.configure().putFlow(new Flow("f1", "default", "f1", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
  }

  /** Sends to the node and gives back when it was sent. */
  long send(String id) throws Exception {
    long at = System.nanoTime();
    engine.operate().trigger("test", "go" + id, JSON.readTree("{}"), null, null);
    return at;
  }

  /** What came out of the node, once it has. */
  String result(String id) throws InterruptedException {
    assertThat(within(SOON, () -> Collect.GOT.containsKey(id))).as("%s came out", id).isTrue();
    return Collect.GOT.get(id);
  }

  long millisSince(String id, long sent) {
    return TimeUnit.NANOSECONDS.toMillis(Collect.AT.get(id) - sent);
  }

  static boolean within(Duration d, BooleanSupplier b) throws InterruptedException {
    long end = System.nanoTime() + d.toNanos();
    while (!b.getAsBoolean()) {
      if (System.nanoTime() > end) return false;
      Thread.sleep(10);
    }
    return true;
  }

  /** A warm realm, so that the rows time the script and not the realm's first start. */
  void warm(String id) throws Exception {
    send(id);
    result(id);
    Collect.GOT.clear();
    Collect.AT.clear();
  }

  @Test
  void aScriptHeldUpInLineLongerThanItsLimitEndsWell() throws Exception {
    line();
    flow("A", GET, LIMIT);
    warm("A");
    holds.add(Hold.inLine(3L * LIMIT));
    send("A");
    assertThat(result("A")).isEqualTo("no error");
  }

  @Test
  void anEndlessLoopNothingHoldsUpIsEndedAtItsLimitWithOneLook() throws Exception {
    line();
    flow("B", LOOP, LIMIT);
    long looks = JsFunction.timeLimitLooks.get();
    long sent = send("B");
    assertThat(result("B")).isEqualTo(limitWords(LIMIT));
    assertThat(millisSince("B", sent)).isGreaterThanOrEqualTo(LIMIT);
    assertThat(JsFunction.timeLimitLooks.get() - looks).as("looks").isEqualTo(1);
  }

  @Test
  void anEndlessLoopHeldUpInLineIsEndedOnceItHasRunItsWholeLimit() throws Exception {
    line();
    flow("B", GET_THEN_LOOP, LIMIT);
    warm("B");
    long inLine = 2L * LIMIT;
    holds.add(Hold.inLine(inLine));
    long sent = send("B");
    assertThat(result("B")).isEqualTo(limitWords(LIMIT));
    assertThat(millisSince("B", sent)).as("its limit and its time in line").isGreaterThanOrEqualTo(LIMIT + inLine);
  }

  @Test
  void aLongWaitAtAStoreStillCounts() throws Exception {
    line();
    flow("A", GET, LIMIT);
    warm("A");
    holds.add(Hold.atTheStore(10L * LIMIT));
    long sent = send("A");
    assertThat(result("A")).isEqualTo(limitWords(LIMIT));
    assertThat(millisSince("A", sent)).as("ended at its limit, not after the store's wait").isLessThan(10L * LIMIT);
  }

  /**
   * A script that has used up its limit is ended at the next look, also while it stands in line:
   * nothing is left, and that was its own doing. The look comes later than the limit here, as a
   * script that stood in line is looked at no oftener than the margin: the script uses up its limit
   * between two looks and then stands in line.
   */
  @Test
  void aScriptThatUsedUpItsLimitIsEndedThoughItStandsInLine() throws Exception {
    line();
    flow("A", "store('s').get('k'); store('s').get('k'); return message;", LIMIT);
    warm("A");
    holds.add(Hold.inLine(LIMIT + 10));
    holds.add(Hold.inLineWithLeft(30L * LIMIT, -5));
    long sent = send("A");
    assertThat(result("A")).isEqualTo(limitWords(LIMIT));
    assertThat(millisSince("A", sent)).as("not after its time in line").isLessThan(20L * LIMIT);
  }

  @Test
  void aSecondCallHasItsWholeLimitAndNotTheTimeTheFirstStoodInLine() throws Exception {
    line();
    flow("B", "if (message.payload.first) { store('s').get('k'); return message; } " + LOOP, LIMIT);
    warm("B");
    holds.add(Hold.inLine(10L * LIMIT));
    engine.operate().trigger("test", "goB", JSON.readTree("{\"first\":true}"), null, null);
    assertThat(result("B")).isEqualTo("no error");
    Collect.GOT.clear();
    long sent = send("B");
    assertThat(result("B")).isEqualTo(limitWords(LIMIT));
    assertThat(millisSince("B", sent)).as("not given the first call's time in line").isLessThan(8L * LIMIT);
  }

  @Test
  void scriptsInLineWithNearlyNothingLeftAreLookedAtNoOftenerThanTheMargin() throws Exception {
    line();
    int scripts = 3;
    long inLine = 1_000;
    long margin = TimeUnit.NANOSECONDS.toMillis(LargeBlocks.WAIT_MARGIN_NANOS);
    Object[] nodes = new Object[3 * scripts];
    for (int i = 0; i < scripts; i++) {
      nodes[3 * i] = "S" + i;
      nodes[3 * i + 1] = GET;
      nodes[3 * i + 2] = LIMIT;
    }
    flow(nodes);
    for (int i = 0; i < scripts; i++) warm("S" + i);
    for (int i = 0; i < scripts; i++) holds.add(Hold.inLineWithLeft(inLine, 20));
    long looks = JsFunction.timeLimitLooks.get();
    for (int i = 0; i < scripts; i++) send("S" + i);
    for (int i = 0; i < scripts; i++) result("S" + i);
    // each: its first look at its limit, then one a margin while it stands in line, and its last
    long most = scripts * (inLine / margin + 3);
    assertThat(JsFunction.timeLimitLooks.get() - looks).as("looks").isLessThanOrEqualTo(most);
  }

  /**
   * On a server without the call the one timer comes at the limit itself, not later: an endless
   * loop with the default limit ends in the node's words well before twice it. The bound is wide
   * (a busy host is not a fault); it only says the timer is not set past the limit.
   */
  @Test
  void onAServerWithoutTheCallALoopIsEndedAtItsLimitNotLater() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeFalse(
        TimeHeldUp.present(), "this run's Node API has the call: the case is for one without it");
    int limit = 1000;
    flow("B", LOOP, limit);
    warm("B");
    long sent = send("B");
    assertThat(result("B")).isEqualTo(limitWords(limit));
    assertThat(millisSince("B", sent)).as("ended at its limit, not after a later timer").isLessThan(1800);
  }

  @Test
  void onAServerWithoutTheCallTheTimeLimitIsOneTimerAsBefore() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeFalse(
        TimeHeldUp.present(), "this run's Node API has the call: the case is for one without it");
    flow("B", LOOP, LIMIT);
    long looks = JsFunction.timeLimitLooks.get();
    long sent = send("B");
    assertThat(result("B")).isEqualTo(limitWords(LIMIT));
    assertThat(millisSince("B", sent)).isGreaterThanOrEqualTo(LIMIT);
    assertThat(JsFunction.timeLimitLooks.get() - looks).as("no looks: the one timer of before").isZero();
  }
}
