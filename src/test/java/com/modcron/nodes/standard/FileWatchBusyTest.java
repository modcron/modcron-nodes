// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Alarm;
import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.FileAreas;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

/**
 * File Watch in a real engine whose flow is backed up: the node behind it holds every message, so
 * its inbox fills and the engine refuses further emits (Overloaded). A change refused then is sent
 * once there is room again: not lost, not twice, in order.
 */
class FileWatchBusyTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  @TempDir Path area;
  Engine engine;
  final AtomicLong used = new AtomicLong(10);

  /** Holds each message while {@link #HOLD} is set; remembers the paths it was given, in order. */
  @NodeType(id = "watch-busy-gate", name = "Busy gate", category = "functions")
  public static class Gate implements ProcessNode<NoConfig> {
    static volatile boolean HOLD;
    static final List<String> TAKEN = new CopyOnWriteArrayList<>();

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws Exception {
      while (HOLD) Thread.sleep(5);
      var path = in.payload().get("path");
      if (path != null) TAKEN.add(path.asString()); // the filler's are not changes
      return Outputs.none();
    }
  }

  /** A trigger the test emits through, to fill the gate's inbox with big messages. */
  @NodeType(id = "watch-busy-filler", name = "Busy filler", category = "triggers")
  public static class Filler implements TriggerNode<NoConfig> {
    static final AtomicReference<TriggerHost<NoConfig>> HOST = new AtomicReference<>();

    @Override
    public void start(TriggerHost<NoConfig> host) {
      HOST.set(host);
    }

    @Override
    public void stop(TriggerHost<NoConfig> host) {
      HOST.compareAndSet(host, null);
    }
  }

  @AfterEach
  void stop() {
    Gate.HOLD = false;
    if (engine != null) engine.close();
    Gate.TAKEN.clear();
    Filler.HOST.set(null);
  }

  static void await(String what, BooleanSupplier condition, Duration within) throws Exception {
    long end = System.nanoTime() + within.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) throw new AssertionError(what + ": not within " + within);
      Thread.sleep(10);
    }
  }

  List<Alarm> alarms() {
    return engine.monitor().alarms();
  }

  void start() throws Exception {
    Files.createDirectories(area.resolve("in"));
    Gate.HOLD = false;
    Gate.TAKEN.clear();
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(FileWatch.class, Gate.class, Filler.class)
            .fileAreas(new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0))
            // the memory gauge is a number the test sets: past the mark, the largest inbox closes
            .memoryHighWater(0.8)
            .memoryGauge(used::get, () -> 100)
            .memoryCalm(Duration.ofSeconds(1))
            .inboxBytes(1 << 20)
            .build();
    engine.start();
    engine
        .configure()
        .putFlow(
            new Flow(
                "f",
                "default",
                "f",
                "",
                List.of(
                    new Node(
                        "watch",
                        null,
                        "watch",
                        "file-watch",
                        JSON.valueToTree(
                            Map.of("folder", "files:in", "settleSeconds", 0.2, "pollSeconds", 1)),
                        null,
                        null),
                    new Node("fill", null, "fill", "watch-busy-filler", null, null, null),
                    new Node("g", null, "g", "watch-busy-gate", JSON.readTree("{}"), null, null)),
                List.of(
                    new Connection("c", new Connection.From("watch", "out"), new Connection.To("g")),
                    new Connection(
                        "c2", new Connection.From("fill", "out"), new Connection.To("g"))),
                List.of()));
    engine.configure().deploy("test");
    // the watch takes its baseline some time after the deploy: put files in until one is reported
    long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    for (int i = 0; ; i++) {
      if (System.nanoTime() > end) throw new AssertionError("the File Watch did not open in 30 s");
      Files.writeString(area.resolve("in/ready-" + i + ".txt"), "x");
      Thread.sleep(200);
      if (!Gate.TAKEN.isEmpty()) break;
    }
    Thread.sleep(500); // the last ready-files settle and are taken
    await("the filler started", () -> Filler.HOST.get() != null, Duration.ofSeconds(10));
  }

  List<String> taken() {
    List<String> out = new ArrayList<>();
    for (String p : Gate.TAKEN) if (!p.startsWith("in/ready-")) out.add(p);
    return out;
  }

  /**
   * The gate holds a message and a few wait in its inbox; then memory is short, so the engine
   * closes that inbox and refuses every emit to it (Overloaded).
   */
  void backUp() throws Exception {
    Gate.HOLD = true;
    TriggerHost<NoConfig> filler = Filler.HOST.get();
    for (int i = 0; i < 4; i++) // one in the gate's hands, three in its inbox
      filler.emit(
          "out",
          filler.newMessage(JSON.readTree("{\"i\": " + i + ", \"s\": \"" + "x".repeat(80_000) + "\"}")));
    used.set(90);
    await(
        "the gate's inbox closes",
        () -> alarms().stream().anyMatch(a -> a.text() != null && a.text().contains("closed")),
        Duration.ofSeconds(10));
  }

  /** Memory is fine again and the gate takes messages: room. */
  void room() {
    used.set(10);
    Gate.HOLD = false;
  }

  boolean saysBusy() {
    return alarms().stream()
        .anyMatch(a -> a.text() != null && a.text().contains("the flow is backed up"));
  }

  @Test
  void aRefusedChangeIsSentOnceThereIsRoomNotLostNotTwice() throws Exception {
    start();
    backUp();
    List<String> refused = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      String name = "in/r-" + (10 + i) + ".txt";
      Files.writeString(area.resolve(name), "content " + i);
      refused.add(name);
    }
    Thread.sleep(2000); // seen, settled, offered and refused
    boolean saidBusy = saysBusy();
    room();
    long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (taken().size() < 10 && System.nanoTime() < end) Thread.sleep(20);
    Thread.sleep(2500); // a second send, were there one, would come within a retry or two
    List<String> got = taken();
    assertThat(got).as("each change once, none lost").hasSize(10);
    assertThat(got).containsAll(refused);
    assertThat(saidBusy).as("the node's alarm said the flow was backed up").isTrue();
    await("the busy alarm ends", () -> !saysBusy(), Duration.ofSeconds(10));
  }

  @Test
  void aChangeAfterRefusedOnesComesBehindThem() throws Exception {
    start();
    backUp();
    for (int i = 0; i < 5; i++) Files.writeString(area.resolve("in/r-" + (10 + i) + ".txt"), "x");
    Thread.sleep(1500); // refused, waiting
    Files.writeString(area.resolve("in/z-last.txt"), "x"); // seen while the others wait
    Thread.sleep(1500);
    room();
    long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (taken().size() < 6 && System.nanoTime() < end) Thread.sleep(20);
    Thread.sleep(2500);
    assertThat(taken()).hasSize(6).last().isEqualTo("in/z-last.txt");
  }

  @Test
  void changesWaitingAtADisableAreSentOnceAfterTheEnable() throws Exception {
    start();
    backUp();
    List<String> refused = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      String name = "in/r-" + (10 + i) + ".txt";
      Files.writeString(area.resolve(name), "x");
      refused.add(name);
    }
    Thread.sleep(2000); // refused, waiting
    // the node stops and starts again: its new baseline counts these files as seen
    engine.operate().perform("test", "watch", "disable", null);
    engine.operate().perform("test", "watch", "enable", null);
    room();
    long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (taken().size() < 5 && System.nanoTime() < end) Thread.sleep(20);
    Thread.sleep(2500);
    assertThat(taken()).as("each kept change once, after the enable").hasSize(5).containsAll(refused);
  }
}
