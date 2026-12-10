// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Alarm;
import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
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
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * A run that cannot be handed on because the next node's inbox is at its limit (a limit the node
 * was given) is a missed run, counted and said by the node's alarm, as one the server's memory
 * refuses is. Before, the runs piled up each waiting inside the engine for room: they neither ran
 * nor were counted, and nothing said so.
 */
class ScheduleInboxLimitTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Takes one message at a time and keeps each until released. */
  @NodeType(id = "schedule-limit-slow", name = "Slow", category = "functions")
  public static class Slow implements ProcessNode<NoConfig> {
    static final Semaphore OPEN = new Semaphore(0);
    static final List<Message> TAKEN = new CopyOnWriteArrayList<>();

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws Exception {
      OPEN.acquire();
      TAKEN.add(in);
      return Outputs.none();
    }
  }

  Engine engine;

  @AfterEach
  void close() {
    Slow.OPEN.release(1_000_000);
    if (engine != null) engine.close();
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
      Thread.sleep(20);
    }
  }

  @Test
  void aRunThatMeetsAnInboxAtItsLimitIsAMissedRunWithTheAlarm() throws Exception {
    Slow.OPEN.drainPermits();
    Slow.TAKEN.clear();
    engine = Engine.builder().classPathNodeTypes(false).nodeTypes(Schedule.class, Slow.class).build();
    engine.start();
    // every second into a node that takes none, whose inbox holds 2: the first is being handled,
    // two wait, and every run after that cannot be handed on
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
                        "Every second",
                        "schedule",
                        JSON.readTree("{\"mode\":\"interval\",\"intervalSeconds\":1}"),
                        null,
                        null),
                    new Node(
                        "g",
                        null,
                        "g",
                        "schedule-limit-slow",
                        JSON.readTree("{}"),
                        new EngineSettings(null, null, null, 2),
                        null)),
                List.of(new Connection("c1", new Connection.From("s", "out"), new Connection.To("g"))),
                List.of()));
    engine.configure().deploy("test");

    await(() -> scheduleAlarm() != null, Duration.ofSeconds(15));
    assertThat(scheduleAlarm().text())
        .contains("run did not start")
        .contains("inbox")
        .contains("limit");
    // and each run that cannot be handed on is counted (the alarm's text is cut short, so the
    // count is read from its start)
    java.util.regex.Pattern count = java.util.regex.Pattern.compile("(\\d+) runs mis");
    await(
        () -> {
          var m = count.matcher(scheduleAlarm().text());
          return m.find() && Integer.parseInt(m.group(1)) >= 5;
        },
        Duration.ofSeconds(15));
  }
}
