// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.EngineLimits;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.InMemoryConfigurationRepository;
import com.modcron.engine.spi.InMemoryInboxRepository;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * A large page waits for working memory that another node holds, in a real engine with a 16 MiB
 * share (as a server of 128 MB has): it is read when the other gives the memory back, refused in
 * words when the wait runs past the time limit, ended at once by a reset, and ended by a deploy or
 * a stop no later than the stop wait.
 */
class WorkWaitTest {
  static final JsonMapper JSON = JsonMapper.builder().build();
  static final long MIB = 1L << 20;

  /** The engine's stop wait in the deploy and stop tests, short so that the test does not wait. */
  static final Duration STOP_WAIT = Duration.ofSeconds(2);

  /** What a busy test machine may add to the stop wait. */
  static final Duration MARGIN = Duration.ofSeconds(5);

  /** What the Holder holds, until the test lets it go. */
  static volatile CountDownLatch holding = new CountDownLatch(1);

  static volatile CountDownLatch release = new CountDownLatch(1);

  /** Triggers by their node's name. */
  static final Map<String, TriggerHost<NoConfig>> STARTS = new ConcurrentHashMap<>();

  static final Map<String, LinkedBlockingQueue<Message>> GOT = new ConcurrentHashMap<>();

  @NodeType(id = "wait-test-start", name = "Start", category = "triggers")
  public static class Start implements TriggerNode<NoConfig> {
    @Override
    public void start(TriggerHost<NoConfig> host) {
      STARTS.put(host.node().name(), host);
    }
  }

  /** Reserves 12 MiB of working memory and keeps it until released. */
  @NodeType(id = "wait-test-holder", name = "Holder")
  public static class Holder implements ProcessNode<NoConfig> {
    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws Exception {
      try (var lease = host.memory().reserve(12 * MIB)) {
        holding.countDown();
        release.await(60, TimeUnit.SECONDS);
      }
      return Outputs.none();
    }
  }

  @NodeType(id = "wait-test-sink", name = "Sink")
  public static class Sink implements ProcessNode<Sink.Config> {
    public record Config(@Field String key) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      GOT.computeIfAbsent(host.config().key(), k -> new LinkedBlockingQueue<>()).add(in);
      return Outputs.none();
    }
  }

  Engine engine;

  /** Kept from one engine to the next, as a restart keeps the flows and what waits. */
  final InMemoryConfigurationRepository flows = new InMemoryConfigurationRepository();

  final InMemoryInboxRepository waiting = new InMemoryInboxRepository();

  @AfterEach
  void stop() {
    release.countDown();
    if (engine != null) engine.shutdown(Duration.ZERO);
    GOT.clear();
    STARTS.clear();
    holding = new CountDownLatch(1);
    release = new CountDownLatch(1);
    WorkWait.asked = WorkWait.WAIT;
  }

  static Node node(String id, String type, Object config, Integer timeLimitSeconds) {
    return new Node(
        id,
        null,
        id,
        type,
        JSON.valueToTree(config),
        timeLimitSeconds == null
            ? null
            : new EngineSettings(timeLimitSeconds, null, null, null, null, null),
        null,
        null,
        null);
  }

  static Connection wire(String from, String output, String to) {
    return new Connection(
        from + "-" + output + "-" + to, new Connection.From(from, output), new Connection.To(to));
  }

  /** A holder and an HTML Extract, each with a trigger of its own; the share is 16 MiB. */
  void start(Integer htmlTimeLimitSeconds) throws Exception {
    start(htmlTimeLimitSeconds, EngineLimits.DEFAULTS);
  }

  void start(Integer htmlTimeLimitSeconds, EngineLimits limits) throws Exception {
    startEngine(limits);
    putFlow(htmlTimeLimitSeconds);
    engine.configure().deploy("test");
    awaitStarts();
    // the holder has the memory before the page arrives
    STARTS.get("hold-start").emit("out", STARTS.get("hold-start").newMessage(JSON.readTree("{}")));
    assertThat(holding.await(20, TimeUnit.SECONDS)).as("the holder holds").isTrue();
  }

  void startEngine(EngineLimits limits) {
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Start.class, Holder.class, Sink.class, HtmlExtract.class)
            .configurationRepository(flows)
            .inboxRepository(waiting)
            .workBytes(16 * MIB, 0)
            .limits(limits)
            .build();
    engine.start();
  }

  void putFlow(Integer htmlTimeLimitSeconds) {
    Map<String, Object> html =
        Map.of("extractions", List.of(Map.of("name", "title", "selector", "title")));
    engine
        .configure()
        .putFlow(
            new Flow(
                "f",
                "default",
                "f",
                "",
                List.of(
                    node("hold-start", "wait-test-start", Map.of(), null),
                    node("page-start", "wait-test-start", Map.of(), null),
                    node("holder", "wait-test-holder", Map.of(), null),
                    node("page", "html-extract", html, htmlTimeLimitSeconds),
                    node("out", "wait-test-sink", Map.of("key", "out"), null),
                    node("error", "wait-test-sink", Map.of("key", "error"), null)),
                List.of(
                    wire("hold-start", "out", "holder"),
                    wire("page-start", "out", "page"),
                    wire("page", "out", "out"),
                    wire("page", "error", "error")),
                List.of()));
  }

  static void awaitStarts() throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (STARTS.size() < 2 && System.nanoTime() < end) Thread.sleep(10);
    assertThat(STARTS).hasSize(2);
  }

  /** A table page of 2 MiB: about 29 MiB of working memory, given only when nothing else holds. */
  static void sendPage() {
    var host = STARTS.get("page-start");
    host.emit("out", host.newMessage(JSON.valueToTree(SmallHeapMain.htmlTable(2 * MIB))));
  }

  static Message next(String key, Duration within) throws InterruptedException {
    return GOT.computeIfAbsent(key, k -> new LinkedBlockingQueue<>())
        .poll(within.toMillis(), TimeUnit.MILLISECONDS);
  }

  /** A node's thread is inside {@link WorkWait} (worker threads are virtual: a full thread dump shows them). */
  static boolean someoneWaits() throws Exception {
    java.nio.file.Path dump = java.nio.file.Files.createTempFile("threads", ".txt");
    java.nio.file.Files.delete(dump); // the dump makes the file itself
    try {
      java.lang.management.ManagementFactory.getPlatformMXBean(
              com.sun.management.HotSpotDiagnosticMXBean.class)
          .dumpThreads(dump.toString(), com.sun.management.HotSpotDiagnosticMXBean.ThreadDumpFormat.TEXT_PLAIN);
      return java.nio.file.Files.readString(dump).contains(WorkWait.class.getName() + ".reserve");
    } finally {
      java.nio.file.Files.deleteIfExists(dump);
    }
  }

  @Test
  void aPageWaitsForTheMemoryAnotherNodeHoldsAndIsReadWhenItIsGivenBack() throws Exception {
    start(null);
    sendPage();
    // it waits: no answer while the holder holds, and no refusal either
    assertThat(next("out", Duration.ofSeconds(2))).isNull();
    assertThat(next("error", Duration.ofMillis(100))).isNull();
    assertThat(someoneWaits()).isTrue();
    release.countDown();
    Message read = next("out", Duration.ofSeconds(20));
    assertThat(read).as("read after the holder let go").isNotNull();
    assertThat(read.payload().get("title").asString()).isEqualTo("Orders");
    assertThat(next("error", Duration.ofMillis(100))).isNull();
  }

  /**
   * The wait that runs out (a short one here, 1.5 s in place of the node's 30 s) is refused in the
   * server's words, who holds the memory, and then the node's own hint.
   */
  @Test
  void aWaitThatRunsOutIsRefusedInWordsWithTheNodesHint() throws Exception {
    WorkWait.asked = Duration.ofMillis(1500);
    start(null);
    sendPage();
    Message refused = next("error", Duration.ofSeconds(20));
    assertThat(refused).as("refused when the wait ran out").isNotNull();
    String words = refused.error().what();
    // the server's words, then how long it waited, then what the node says about its limit
    assertThat(words)
        .contains("asked for")
        .contains("working memory")
        .contains("is held by")
        .contains("holder")
        .contains("flow")
        .contains("It waited 1 second for room.")
        .endsWith("A lower Largest HTML (MB) asks for less.");
    assertThat(next("out", Duration.ofMillis(100))).isNull();
  }

  /** More than one second waited is said in whole seconds, in full: "2 seconds", not "2 s". */
  @Test
  void aWaitOfSeveralSecondsIsSaidInSecondsInFull() throws Exception {
    WorkWait.asked = Duration.ofMillis(2300);
    start(null);
    sendPage();
    Message refused = next("error", Duration.ofSeconds(20));
    assertThat(refused).as("refused when the wait ran out").isNotNull();
    assertThat(refused.error().what())
        .containsPattern("It waited [2-9] seconds for room\\.")
        .doesNotContain(" s for room");
  }

  /** A reset ends the wait at once: nothing is read, nothing refused, and the page holds nothing. */
  @Test
  void aResetDuringTheWaitEndsItAtOnce() throws Exception {
    start(null);
    sendPage();
    assertThat(next("out", Duration.ofSeconds(1))).isNull();
    assertThat(someoneWaits()).as("the page waits").isTrue();
    long began = System.nanoTime();
    engine.operate().perform("test", "page", "reset", null);
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (someoneWaits() && System.nanoTime() < end) Thread.sleep(20);
    assertThat(someoneWaits()).as("the wait has ended").isFalse();
    assertThat(Duration.ofNanos(System.nanoTime() - began)).isLessThan(Duration.ofSeconds(3));
    // it leaves by the error output, as a message being handled does on a reset, never as a result
    assertThat(next("error", Duration.ofSeconds(5))).isNotNull();
    assertThat(next("out", Duration.ofMillis(200))).isNull();
  }

  /**
   * A short time limit (2 s, under the node's 30 s wait) ends the wait in a refusal in words, not
   * in a crash of the node: the limit counts work, not the wait.
   */
  @Test
  void aShortTimeLimitGivesARefusalInWordsNotACrash() throws Exception {
    start(2);
    sendPage();
    Message refused = next("error", Duration.ofSeconds(20));
    assertThat(refused).isNotNull();
    assertThat(refused.error().what())
        .doesNotContain("crashed")
        .contains("working memory")
        .contains("is held by")
        .contains("holder")
        .contains("flow")
        .endsWith("A lower Largest HTML (MB) asks for less.");
    assertThat(next("out", Duration.ofMillis(100))).isNull();
  }

  /**
   * A deploy that replaces the waiting node is not held up by the wait for longer than the stop
   * wait. Whether the wait ends before that is the engine's choice.
   */
  @Test
  void aDeployDuringTheWaitEndsItWithinTheStopWait() throws Exception {
    start(null, EngineLimits.DEFAULTS.withBusyNodeAtDeploy(STOP_WAIT));
    sendPage();
    assertThat(next("out", Duration.ofSeconds(1))).isNull();
    assertThat(someoneWaits()).as("the page waits").isTrue();
    long began = System.nanoTime();
    putFlow(120); // another time limit: the node is replaced
    engine.configure().deploy("test");
    assertWaitEndedWithinTheStopWait(began);
  }

  /**
   * The same bound for a stop of the engine. And the page is neither lost nor doubled: after the
   * next start it has left once, read or, in words, by the error output.
   */
  @Test
  void aStopDuringTheWaitEndsItWithinTheStopWait() throws Exception {
    start(null, EngineLimits.DEFAULTS.withBusyNodeAtDeploy(STOP_WAIT));
    sendPage();
    assertThat(next("out", Duration.ofSeconds(1))).isNull();
    assertThat(someoneWaits()).as("the page waits").isTrue();
    long began = System.nanoTime();
    // on a thread of its own: the holder is busy, so the stop itself takes a while to return
    Thread stopping = Thread.ofPlatform().start(() -> engine.shutdown(Duration.ZERO));
    assertWaitEndedWithinTheStopWait(began);
    release.countDown();
    assertThat(stopping.join(Duration.ofSeconds(60))).as("the engine has stopped").isTrue();
    startEngine(EngineLimits.DEFAULTS);
    assertThePageLeftOnce();
  }

  static void assertThePageLeftOnce() throws InterruptedException {
    var read = GOT.computeIfAbsent("out", k -> new LinkedBlockingQueue<>());
    var refused = GOT.computeIfAbsent("error", k -> new LinkedBlockingQueue<>());
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (read.isEmpty() && refused.isEmpty() && System.nanoTime() < end) Thread.sleep(20);
    // Bounds how late a second copy is still caught; it does not prove that none comes later.
    Thread.sleep(2000);
    assertThat(read.size() + refused.size()).as("times the page left").isEqualTo(1);
    assertThat(refused).allSatisfy(m -> assertThat(m.error().what()).isNotBlank());
  }

  /** Waits past the bound, so that a red says whether the wait ended late or not at all. */
  static void assertWaitEndedWithinTheStopWait(long began) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
    while (someoneWaits() && System.nanoTime() < end) Thread.sleep(20);
    assertThat(someoneWaits()).as("the wait has ended").isFalse();
    assertThat(Duration.ofNanos(System.nanoTime() - began))
        .isLessThan(STOP_WAIT.plus(MARGIN));
  }

  @Test
  void whatIsLeftOfAWaitIsNeverLessThanNothing() {
    long began = System.nanoTime() - Duration.ofSeconds(2).toNanos();
    WorkWait.asked = Duration.ofMinutes(10);
    assertThat(WorkWait.left(began))
        .isBetween(Duration.ofMinutes(5), Duration.ofMinutes(10).minusSeconds(2));
    WorkWait.asked = Duration.ofSeconds(1);
    assertThat(WorkWait.left(began)).as("used up").isEqualTo(Duration.ZERO);
  }
}
