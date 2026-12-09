// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Alarm;
import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * A scheduled run that meets a closed inbox (the server short of memory) is never lost without a
 * trace: it waits for room up to the lesser of a minute and half its period and then runs, late; if
 * it still cannot, it is a missed run, said by the node's alarm (and its event) until a run
 * succeeds. Before, the run was dropped as if the trigger were disabled, and its last run was
 * already kept, so nothing anywhere said it had not happened.
 */
class ScheduleWhileBusyTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Holds each message until released; keeps what it was given. */
  @NodeType(id = "schedule-busy-gate", name = "Busy gate", category = "functions")
  public static class Gate implements ProcessNode<NoConfig> {
    static final Semaphore OPEN = new Semaphore(0);
    static final List<Message> TAKEN = new CopyOnWriteArrayList<>();
    static final AtomicLong HELD = new AtomicLong();

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws Exception {
      HELD.incrementAndGet();
      OPEN.acquire();
      TAKEN.add(in);
      return Outputs.none();
    }
  }

  /** A trigger the test fires, to fill the inboxes. */
  @NodeType(id = "schedule-busy-fill", name = "Fill", category = "triggers")
  public static class Fill implements TriggerNode<NoConfig> {
    static final AtomicReference<TriggerHost<NoConfig>> HOST = new AtomicReference<>();

    @Override
    public void start(TriggerHost<NoConfig> host) {
      HOST.set(host);
    }
  }

  Engine engine;

  @AfterEach
  void close() {
    Gate.OPEN.release(1_000_000);
    if (engine != null) engine.close();
  }

  long refused() {
    return engine.monitor().status(null, null).stream()
        .filter(n -> n.nodeId().equals("s"))
        .mapToLong(n -> n.refused())
        .sum();
  }

  Alarm scheduleAlarm() {
    return engine.monitor().alarms().stream()
        .filter(a -> "node".equals(a.kind()) && "s".equals(a.nodeId()))
        .findFirst()
        .orElse(null);
  }

  static void await(BooleanSupplier condition, Duration within) throws InterruptedException {
    long end = System.nanoTime() + within.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) throw new AssertionError("not within " + within);
      Thread.sleep(10);
    }
  }

  @Test
  void aRunThatMeetsAClosedInboxWaitsThenRunsLateOrIsSaidToBeMissed() throws Exception {
    Gate.OPEN.drainPermits();
    Gate.TAKEN.clear();
    Gate.HELD.set(0);
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Schedule.class, Gate.class, Fill.class)
            .memoryCalm(Duration.ofSeconds(1))
            .inboxBytes(1 << 20)
            .build();
    engine.start();
    // every 6 s: a run waits for room for at most 3 s (half its period, under a minute)
    engine
        .configure()
        .putFlow(
            new Flow(
                "f1",
                "default",
                "f1",
                "",
                List.of(
                    new Node(
                        "s",
                        null,
                        "Nightly",
                        "schedule",
                        JSON.readTree("{\"mode\":\"interval\",\"intervalSeconds\":6}"),
                        null,
                        null),
                    new Node("f", null, "f", "schedule-busy-fill", JSON.readTree("{}"), null, null),
                    new Node(
                        "g", null, "g", "schedule-busy-gate", JSON.readTree("{}"), null, null)),
                List.of(
                    new Connection("c1", new Connection.From("s", "out"), new Connection.To("g")),
                    new Connection("c2", new Connection.From("f", "out"), new Connection.To("g"))),
                List.of()));
    engine.configure().deploy("test");
    // the gate holds the first run; then large messages fill the inboxes: the gate's closes
    await(() -> Gate.HELD.get() == 1, Duration.ofSeconds(10));
    var fill = Fill.HOST.get();
    for (int i = 0; i < 3; i++) {
      try {
        var o = JSON.createObjectNode().put("pad", "x".repeat(450_000));
        fill.emit("out", fill.newMessage(o));
      } catch (com.modcron.node.Overloaded full) {
        break;
      }
    }
    // the third run meets the closed inbox, waits its 3 s and is said to be missed
    await(() -> scheduleAlarm() != null, Duration.ofSeconds(12));
    assertThat(refused()).as("emits refused while it waited").isPositive();
    assertThat(scheduleAlarm().text())
        .contains("run did not start: the server was busy")
        .contains("waited 3 s");

    // the fourth run meets it too; room comes back while it waits: it runs, late, and the alarm
    // ends
    long before = refused();
    await(() -> refused() > before, Duration.ofSeconds(8));
    Thread.sleep(200);
    Gate.OPEN.release(1_000_000);
    await(
        () -> Gate.TAKEN.stream().filter(m -> m.payload().has("scheduledAt")).count() == 2,
        Duration.ofSeconds(5));
    var late =
        Gate.TAKEN.stream().filter(m -> m.payload().has("scheduledAt")).toList().get(1).payload();
    Instant scheduled = Instant.parse(late.get("scheduledAt").asString());
    Instant started = Instant.parse(late.get("startedAt").asString());
    assertThat(Duration.between(scheduled, started)).isGreaterThan(Duration.ofMillis(150));
    await(() -> scheduleAlarm() == null, Duration.ofSeconds(2));
  }
}
