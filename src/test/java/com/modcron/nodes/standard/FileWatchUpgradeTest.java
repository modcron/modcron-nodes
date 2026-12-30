// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeType;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.testing.NodeHarness;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

/**
 * File Watch's saved changes across a restart of the node (as a plugin replace or a server restart
 * does: stop, then a start on the same node context), and a start on the node context the
 * released 0.13.0 left, which keeps nothing for File Watch (that release reads and writes no node
 * context).
 */
class FileWatchUpgradeTest {
  static final JsonMapper JSON = JsonMapper.builder().build();
  static final String COLLECTOR = "harness-output-out";

  @TempDir Path area;

  /** A trigger wired into the harness's flow, to fill the output collector's inbox. */
  @NodeType(id = "watch-upgrade-filler", name = "Filler", category = "triggers")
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

  NodeHarness start() throws Exception {
    Files.createDirectories(area.resolve("in"));
    NodeHarness h =
        NodeHarness.of(FileWatch.class)
            .fileArea("files", area)
            .config(FileWatchTest.config())
            .inboxBytes(1 << 20)
            .nodeTypes(Filler.class)
            .start();
    // the watch takes its baseline some time after the start: files until one is reported
    for (int i = 0; ; i++) {
      Files.writeString(area.resolve("in/ready-" + i + ".txt"), "x");
      if (FileWatchTest.poll(h, Duration.ofMillis(300)) != null) break;
      if (i > 100) throw new AssertionError("the watch did not open");
    }
    while (FileWatchTest.poll(h, Duration.ofMillis(800)) != null) {} // the last ready-files
    return h;
  }

  /** Pauses the output collector and fills its inbox until the engine closes it. */
  static void backUp(NodeHarness h) throws Exception {
    var e = h.engine();
    Flow flow = null;
    for (var ns : e.configure().draft().configuration().namespaces())
      for (Flow f : ns.flows()) if (f.id().equals("harness")) flow = f;
    List<Node> nodes = new ArrayList<>(flow.nodes());
    nodes.add(new Node("fill", null, "fill", "watch-upgrade-filler", null, null, null));
    List<Connection> conns = new ArrayList<>(flow.connections());
    conns.add(new Connection("fc", new Connection.From("fill", "out"), new Connection.To(COLLECTOR)));
    e.configure()
        .putFlow(
            new Flow(
                flow.id(), flow.namespaceId(), flow.name(), flow.description(), nodes, conns,
                flow.inboxPieces()));
    e.configure().deploy("test");
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (Filler.HOST.get() == null) {
      if (System.nanoTime() > end) throw new AssertionError("the filler did not start");
      Thread.sleep(10);
    }
    e.operate().perform("harness", COLLECTOR, "pause", null);
    TriggerHost<NoConfig> f = Filler.HOST.get();
    String big = "x".repeat(60_000);
    for (int i = 0; i < 2_000; i++) { // past the inboxes' share at any heap the tests use
      try {
        f.emit("out", f.newMessage(JSON.readTree("{\"i\": " + i + ", \"s\": \"" + big + "\"}")));
      } catch (TriggerDisabled refused) { // Overloaded: the collector's inbox is closed
        return;
      }
    }
    throw new AssertionError("the inbox did not close");
  }

  /** The collector takes messages again; the engine's look at the inboxes runs on the clock. */
  static void room(NodeHarness h) throws Exception {
    h.engine().operate().perform("harness", COLLECTOR, "resume", null);
    long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (h.engine().monitor().alarms().stream().anyMatch(a -> "memory".equals(a.kind()))) {
      if (System.nanoTime() > end) throw new AssertionError("the inbox did not open again");
      h.advance(Duration.ofSeconds(1));
      Thread.sleep(50);
    }
  }

  /** The changes' paths that came out within the time, the filler's left out. */
  static List<String> changes(NodeHarness h, Duration time) {
    List<String> out = new ArrayList<>();
    long end = System.nanoTime() + time.toNanos();
    while (System.nanoTime() < end) {
      Message m = FileWatchTest.poll(h, Duration.ofMillis(100));
      if (m != null && m.payload().has("path") && !m.payload().get("path").asString().startsWith("in/ready-"))
        out.add(m.payload().get("path").asString());
    }
    return out;
  }

  @Test
  void changesWaitingAtARestartAreOfferedOnceByTheNextStart() throws Exception {
    try (NodeHarness h = start()) {
      backUp(h);
      List<String> written = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        String name = "in/k-" + i + ".txt";
        Files.writeString(area.resolve(name), "kept " + i);
        written.add(name);
      }
      // seen, settled and refused: they wait
      long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
      while (h.log().stream().noneMatch(l -> l.contains("A message was refused: "))
          && System.nanoTime() < end) {
        h.advance(Duration.ofMillis(100));
        Thread.sleep(20);
      }
      h.advance(Duration.ofSeconds(2));
      Thread.sleep(300);
      h.restart(); // stop: saved in node context; start: offered first
      assertThat(h.log()).anyMatch(l -> l.contains("they are kept, and offered again"));
      assertThat(h.log()).anyMatch(l -> l.contains("kept from before the node stopped"));
      assertThat(h.context(Context.Level.NODE)).doesNotContainKey(FileWatch.WAITING_KEY);
      room(h);
      List<String> got = changes(h, Duration.ofSeconds(6));
      // once each (their order is the order the watch saw them in, one scan: not the order written)
      assertThat(got).as("each kept change once").containsExactlyInAnyOrderElementsOf(written);
      h.restart(); // a second restart offers nothing again
      assertThat(changes(h, Duration.ofSeconds(3))).isEmpty();
    }
  }

  @Test
  void aStartOnTheContextOf0130StartsCleanlyAndOffersNothing() throws Exception {
    try (NodeHarness h = start()) {
      // 0.13.0 kept nothing in node context: what it leaves is an empty one
      assertThat(h.context(Context.Level.NODE)).isEmpty();
      Files.writeString(area.resolve("in/a.txt"), "a");
      assertThat(changes(h, Duration.ofSeconds(3))).containsExactly("in/a.txt");
      h.restart();
      assertThat(h.log()).noneMatch(l -> l.contains("kept from before"));
      assertThat(changes(h, Duration.ofSeconds(3))).as("nothing offered twice").isEmpty();
      Files.writeString(area.resolve("in/b.txt"), "b");
      assertThat(changes(h, Duration.ofSeconds(3))).containsExactly("in/b.txt");
      assertThat(h.context(Context.Level.NODE)).doesNotContainKey(FileWatch.WAITING_KEY);
    }
  }
}
