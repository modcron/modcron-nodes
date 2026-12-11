// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Connections;
import com.modcron.node.Field;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.testing.ServerJvm;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Run by {@link WatchdogSmallHeapTest} in a JVM of its own on the smallest server's heap: a real
 * engine with the memory shares a server of that heap gives itself, and {@code args[0]} flows of
 * Start → Make (a text payload of {@code args[1]} characters, or with {@code heap} the heap's size over
 * the number of flows, so that all of them held at once would fill the heap) → Watchdog (one second, after the
 * first message, keeping the last message up to {@code args[2]} KiB), plus one flow fed a small
 * text ({@link #SMALL} characters) → a sink that keeps nothing. Each is fed once, one after another (each once
 * the one before is through); then every Watchdog holds what it kept, at once, and says it is
 * silent. Checks the JVM runs the image's collector, then prints for each Watchdog a line {@code silent
 * <i or small>: kept} (its silent message carries the large payload) or {@code silent <i>: not kept}
 * ({@code lastKept} false, no {@code last}), and {@code done}. A JVM that runs out of memory exits.
 */
public final class WatchdogManyMain {
  private WatchdogManyMain() {}

  /** The text of the one small flow, in characters: well inside what a Watchdog keeps. */
  static final int SMALL = 1024;

  /** Makes a text payload of the size asked, from working memory it waits its turn for. */
  @NodeType(id = "watchdog-test-make", name = "Make")
  public static class Make implements ProcessNode<Make.Config> {
    public record Config(@Field Integer chars, @Field String key) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
      // the start reaches every Make: only the one it names makes its text
      if (!host.config().key().equals(in.payload().path("to").asString())) return Outputs.none();
      int n = host.config().chars();
      // held until the handler returns, so the text is counted until the engine has it
      host.memory().reserve(MemoryEstimate.text(n), Duration.ofSeconds(60));
      // each its own text, as a flow's script would make
      return Outputs.to("out", in.withPayload(StreamFlows.JSON.valueToTree("x".repeat(n))));
    }
  }

  /** What each Watchdog's silent message said: kept, or not kept. */
  static final Map<String, String> SAID = new ConcurrentHashMap<>();

  /** Notes whether the silent message carried the last message; keeps nothing. */
  @NodeType(id = "watchdog-test-note", name = "Note", outputs = {})
  public static class Note implements ProcessNode<Note.Config> {
    public record Config(@Field String key) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      var w = in.payload().get("watchdog");
      boolean kept = in.payload().has("last");
      boolean saysNotKept = w != null && w.has("lastKept") && !w.get("lastKept").asBoolean();
      SAID.put(host.config().key(), kept && !saysNotKept ? "kept" : !kept && saysNotKept ? "not kept" : "unclear: " + w);
      return Outputs.none();
    }
  }

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    int flows = Integer.parseInt(args[0]);
    double keepKiB = Double.parseDouble(args[2]);
    // the server's shares at this heap, as StreamsSmallHeapMain sizes them
    long heap = Runtime.getRuntime().maxMemory();
    // "heap": each text a share of the heap, so that all of them held at once are the whole heap
    int chars = args[1].equals("heap") ? (int) (heap / flows) : Integer.parseInt(args[1]);
    System.out.println("chars: " + chars);
    long a = heap - (20L << 20) - Math.max(32L << 20, heap / 4);
    long log = Math.max(8L << 20, (long) (a * 0.10));
    long connections = Math.max(4L << 20, (long) ((a - log) * 0.09 / 0.90));
    long inboxes = Math.max(10L << 20, (long) (a * 0.55) - log);
    long work = Math.max(32L << 20, heap / 4) / 2;
    Path area = Files.createTempDirectory("watchdog-many");
    try (StreamFlows f =
        new StreamFlows(
            area,
            b ->
                b.inboxBytes(inboxes)
                    .connections(new Connections(connections, Connections.DEFAULT_THREADS))
                    .workBytes(work, work)
                    .limits(StreamFlows.limits(Duration.ofSeconds(30), 5_000))
                    .nodeTypes(Watchdog.class, Make.class, Note.class))) {
      f.node("fed", "streams-test-sink", Map.of("key", "fed", "countOnly", true, "sleepMs", 0));
      f.sink("error");
      // the large ones, and one small one ("small") that fits what a Watchdog keeps
      List<String> ids = new ArrayList<>();
      for (int i = 0; i < flows; i++) ids.add(String.valueOf(i));
      ids.add("small");
      for (String i : ids) {
        int n = i.equals("small") ? SMALL : chars;
        f.node("make-" + i, "watchdog-test-make", Map.of("chars", n, "key", i))
            .node("watchdog-" + i, "watchdog", Map.of("seconds", 1, "start", "after-first-message", "keepKiB", keepKiB))
            .node("note-" + i, "watchdog-test-note", Map.of("key", i))
            .wire("start", "out", "make-" + i)
            .wire("make-" + i, "out", "watchdog-" + i)
            .wire("make-" + i, "error", "error")
            .wire("watchdog-" + i, "out", "fed")
            .wire("watchdog-" + i, "silent", "note-" + i)
            .wire("watchdog-" + i, "error", "error");
      }
      f.deploy();
      // fed one after another, each once its message is through: so that what stays held is what
      // the Watchdogs keep, not messages still on their way
      for (int k = 0; k < ids.size(); k++) {
        f.fire(Map.of("to", ids.get(k)));
        StreamFlows.awaitCount("fed", k + 1, Duration.ofSeconds(60));
      }
      long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
      while (SAID.size() < ids.size() && System.nanoTime() < end) Thread.sleep(50);
      for (String i : ids) System.out.println("silent " + i + ": " + SAID.getOrDefault(i, "none"));
      System.out.println("errors: " + StreamFlows.all("error").stream().map(m -> m.error().what()).toList());
      System.out.println("done");
    }
    System.exit(0);
  }
}
