// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * Against the real engine, not a test host: when the inbox a trigger's message would go to is
 * closed for want of memory, the plugin trigger's own {@code host.emit} throws {@link Overloaded}
 * itself (not wrapped, not a plain {@link TriggerDisabled}), which is what HTTP In, WebSocket In,
 * WhatsApp In and other plugins' triggers catch to answer flow-busy. The unit tests' test hosts throw the
 * same type; this proves the engine does.
 */
class OverloadedInEngineTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** A plugin trigger that keeps its host, so the test can emit through it as a node would. */
  @NodeType(id = "busy-test-trigger", name = "Busy test trigger", category = "triggers")
  public static class Trigger implements TriggerNode<NoConfig> {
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

  /** Holds each message until released, so its inbox fills up behind it. */
  @NodeType(id = "busy-test-gate", name = "Busy test gate", category = "functions")
  public static class Gate implements ProcessNode<NoConfig> {
    static final Semaphore OPEN = new Semaphore(0);

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws Exception {
      OPEN.acquire();
      return Outputs.none();
    }
  }

  static String big(int i) {
    return "{\"i\": " + i + ", \"s\": \"" + "x".repeat(80_000) + "\"}";
  }

  static void await(BooleanSupplier condition, Duration within) throws InterruptedException {
    long end = System.nanoTime() + within.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("not within " + within);
      }
      Thread.sleep(10);
    }
  }

  @Test
  void aTriggersEmitTowardsAnInboxClosedForMemoryThrowsOverloadedItself() throws Exception {
    Gate.OPEN.drainPermits(); // a run before in this JVM may have left permits: the gate must hold
    AtomicLong used = new AtomicLong(10);
    Engine e =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Trigger.class, Gate.class)
            .memoryHighWater(0.8)
            .memoryGauge(used::get, () -> 100)
            .memoryCalm(Duration.ofSeconds(3))
            .inboxBytes(1 << 20)
            .build();
    e.start();
    try {
      e.configure()
          .putFlow(
              new Flow(
                  "f1",
                  "default",
                  "f1",
                  "",
                  List.of(
                      new Node(
                          "t", null, "t", "busy-test-trigger", JSON.readTree("{}"), null, null),
                      new Node("g", null, "g", "busy-test-gate", JSON.readTree("{}"), null, null)),
                  List.of(
                      new Connection(
                          "c1", new Connection.From("t", "out"), new Connection.To("g"))),
                  List.of()));
      e.configure().deploy("test");
      await(() -> Trigger.HOST.get() != null, Duration.ofSeconds(10));
      TriggerHost<NoConfig> host = Trigger.HOST.get();

      for (int i = 0; i < 4; i++) { // one in the gate's hands, three waiting in its inbox
        host.emit("out", host.newMessage(JSON.readTree(big(i))));
      }
      used.set(90); // past the mark: the largest inbox, the gate's, closes
      await(() -> !e.monitor().alarms().isEmpty(), Duration.ofSeconds(10));

      Throwable refused = null;
      try {
        host.emit("out", host.newMessage(JSON.readTree("{\"i\": 9}")));
      } catch (Throwable t) {
        refused = t;
      }
      assertThat(refused)
          .as("the engine's own refusal reaches the plugin trigger as Overloaded")
          .isExactlyInstanceOf(Overloaded.class)
          .isInstanceOf(TriggerDisabled.class) // so triggers written before it still handle it
          .hasMessageContaining("closed for want of memory");
    } finally {
      Gate.OPEN.release(100);
      e.close();
      Trigger.HOST.set(null);
    }
  }
}
