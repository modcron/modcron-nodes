// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * File Watch in front of a held node whose inbox has a limit of its own: the node after it is
 * paused, so once its inbox holds {@link #LIMIT} messages an emit waits inside the engine for room
 * (no refusal). Then 2,000 new files, a restart of the trigger (its stop and start), room again,
 * and the engine's own stop. Used, each in a JVM of its own, by {@link FileWatchHeldTest} and
 * {@link FileWatchHeldSmallHeapTest}; what happened comes back as lines:
 *
 * <ul>
 *   <li>{@code clock: hung}: the engine's clock could not move on (a look stuck in an emit);
 *   <li>{@code alarm: <text>}: the node's alarm while the changes wait ({@code none}: none);
 *   <li>{@code stop ms: N} or {@code stop: hung}: how long the trigger's restart took;
 *   <li>{@code log: <line>}: what the stop and the start wrote of kept changes;
 *   <li>{@code server: <line>}: what File Watch wrote to the server log (warnings);
 *   <li>{@code alarm after start: <text>}, {@code alarm after kept: <text>}, {@code alarm after
 *       new: <text>}: the node's alarm after the start, once what was kept has arrived, and once a
 *       change seen since the start has arrived ({@code none}: none);
 *   <li>{@code event: <kind> <text>}: the node's alarm events from the restart on;
 *   <li>{@code arrived: N distinct, M twice}: the files' messages that came once there was room;
 *   <li>{@code close ms: N} or {@code close: hung}: how long the engine's stop took.
 * </ul>
 */
final class FileWatchHeld {
  static final String COLLECTOR = "harness-output-out";
  static final int LIMIT = 100;
  static final int FILES = 2_000;

  private FileWatchHeld() {}

  static List<String> run(Path area, boolean smallestServer) throws Exception {
    List<String> out = new ArrayList<>();
    // the server log, as the server takes it: System.Logger, through java.util.logging here
    var serverLog = java.util.logging.Logger.getLogger(FileWatch.class.getName());
    serverLog.addHandler(
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord r) {
            if (r.getLevel().intValue() >= java.util.logging.Level.WARNING.intValue())
              synchronized (out) {
                out.add("server: " + r.getMessage());
              }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        });
    Files.createDirectories(area.resolve("in"));
    NodeHarness.Builder b =
        NodeHarness.of(FileWatch.class).fileArea("files", area).config(FileWatchTest.config());
    if (smallestServer) b = b.serverMemory();
    NodeHarness h = b.start();
    // the watch takes its baseline some time after the start: files until one is reported
    for (int i = 0; ; i++) {
      Files.writeString(area.resolve("in/ready-" + i + ".txt"), "x");
      if (FileWatchTest.poll(h, Duration.ofMillis(300)) != null) break;
      if (i > 100) throw new AssertionError("the watch did not open");
    }
    while (FileWatchTest.poll(h, Duration.ofMillis(800)) != null) {} // the last ready-files
    hold(h);
    for (int i = 0; i < FILES; i++)
      Files.writeString(area.resolve(String.format("in/c-%04d.txt", i)), "c");
    // seen, settled, 100 taken into the held inbox, the 101st inside its emit, the rest waiting
    String want = "the flow is backed up: " + FileWatch.count(FILES - LIMIT) + " changes wait";
    long end = System.nanoTime() + Duration.ofSeconds(90).toNanos();
    while (System.nanoTime() < end) {
      var a = h.alarm();
      if (a != null && a.text().startsWith(want)) break;
      // the engine's clock runs the watch's look on this thread: one stuck inside an emit hangs it
      Thread step = Thread.ofPlatform().daemon().start(() -> h.advance(Duration.ofMillis(500)));
      step.join(Duration.ofSeconds(20));
      if (step.isAlive()) {
        out.add("clock: hung");
        return out;
      }
      Thread.sleep(50);
    }
    var alarm = h.alarm();
    out.add("alarm: " + (alarm == null ? "none" : alarm.text()));
    int before = h.log().size();
    long eventsFrom =
        h.alarmHistory().stream().mapToLong(com.modcron.engine.EngineEvent::seq).max().orElse(0);
    Thread restart = Thread.ofPlatform().daemon().start(h::restart);
    long t0 = System.nanoTime();
    restart.join(Duration.ofSeconds(30));
    if (restart.isAlive()) {
      out.add("stop: hung");
      return out; // the engine cannot be stopped either: the caller ends the JVM or fails
    }
    out.add("stop ms: " + (System.nanoTime() - t0) / 1_000_000);
    out.add("alarm after start: " + alarmText(h));
    List<String> log = h.log();
    for (String l : log.subList(before, log.size()))
      if (l.contains("kept") || l.contains("handed to the flow")) out.add("log: " + l);
    h.engine().operate().perform("harness", COLLECTOR, "resume", null);
    Map<String, Integer> seen = new HashMap<>();
    long quietSince = System.nanoTime();
    end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
    while (System.nanoTime() < end && System.nanoTime() - quietSince < 5_000_000_000L) {
      h.advance(Duration.ofMillis(100));
      Message m = h.poll("out", Duration.ofMillis(20));
      if (m == null) continue;
      quietSince = System.nanoTime();
      String path = m.payload().path("path").asString("");
      if (path.startsWith("in/c-")) seen.merge(path, 1, Integer::sum);
    }
    long twice = seen.values().stream().filter(n -> n > 1).count();
    out.add("arrived: " + seen.size() + " distinct, " + twice + " twice");
    out.add("alarm after kept: " + alarmText(h));
    // a change seen since the start: once the flow has it, the alarm for those not kept ends
    String after = null;
    for (int i = 0; after == null && i < 100; i++) {
      Files.writeString(area.resolve("in/after-" + i + ".txt"), "a");
      for (int j = 0; j < 10 && after == null; j++) {
        h.advance(Duration.ofMillis(500));
        Message m = h.poll("out", Duration.ofMillis(100));
        if (m != null && m.payload().path("path").asString("").startsWith("in/after-")) after = "x";
      }
    }
    // the flow has the change when the node's own sender thread may not yet have noted that the
    // engine took it, which is what ends the alarm: wait for the end, not for a moment after it
    if (after != null) {
      long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (h.alarm() != null && System.nanoTime() < until) {
        h.advance(Duration.ofMillis(50));
        Thread.sleep(10);
      }
    }
    out.add("alarm after new: " + (after == null ? "no new change arrived" : alarmText(h)));
    for (var e : h.alarmHistory())
      if (e.seq() > eventsFrom) out.add("event: " + e.kind() + " " + e.text());
    Thread close = Thread.ofPlatform().daemon().start(h::close);
    t0 = System.nanoTime();
    close.join(Duration.ofSeconds(60));
    out.add(close.isAlive() ? "close: hung" : "close ms: " + (System.nanoTime() - t0) / 1_000_000);
    return out;
  }

  private static String alarmText(NodeHarness h) {
    var a = h.alarm();
    return a == null ? "none" : a.text();
  }

  /** Gives the node after File Watch an inbox limit of its own and pauses it. */
  static void hold(NodeHarness h) throws Exception {
    var e = h.engine();
    Flow flow = null;
    for (var ns : e.configure().draft().configuration().namespaces())
      for (Flow f : ns.flows()) if (f.id().equals("harness")) flow = f;
    List<Node> nodes = new ArrayList<>();
    for (Node n : flow.nodes())
      nodes.add(
          n.id().equals(COLLECTOR)
              ? new Node(
                  n.id(),
                  n.inboxId(),
                  n.name(),
                  n.type(),
                  n.config(),
                  new EngineSettings(null, null, null, LIMIT, null, null, null),
                  n.position(),
                  n.primaryId(),
                  n.createdAt(),
                  n.dismissedHints())
              : n);
    e.configure()
        .putFlow(
            new Flow(
                flow.id(),
                flow.namespaceId(),
                flow.name(),
                flow.description(),
                nodes,
                flow.connections(),
                flow.inboxPieces()));
    e.configure().deploy("test");
    e.operate().perform("harness", COLLECTOR, "pause", null);
  }
}
