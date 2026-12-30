// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Connections;
import com.modcron.node.Message;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Run by {@link StreamsSmallHeapTest} in a JVM of its own with a small heap: a real engine with the
 * budgets a server of that heap gives itself, and TWO flows at once, each reading its own file of
 * the given size as a stream.
 *
 * <ul>
 *   <li>{@code split}: File Read (stream) → Stream Buffer (split on lines) → a slow node, which
 *       sleeps a millisecond every 100 messages, or a Delay (with {@code delay}).
 *   <li>{@code copy}: File Read (stream) → File Write (stream).
 *   <li>{@code collect}: File Read (stream) → Stream Buffer (split on lines) → JS Function (a
 *       pass-through) → Stream (Collect) → File Write: the file written back, byte for byte.
 * </ul>
 *
 * Prints the lines counted (split) or the bytes written (copy) for each flow, the errors, and the
 * live heap after collections: at the start, its peak while the streams ran, and at the end.
 */
public final class StreamsSmallHeapMain {
  static final int LINE = 100;

  public static void main(String[] args) throws Exception {
    String kind = args[0];
    long bytes = Long.parseLong(args[1]);
    long heapMib = Long.parseLong(args[2]);
    Path area = Path.of(args[3]);
    boolean pieces = kind.equals("pieces"); // lines of the largest piece, sent on as attachments
    int line = pieces ? StreamBuffer.MAX_LARGEST_PIECE + 1 : LINE;
    long lines = bytes / line;
    bytes = lines * line;
    for (String n : new String[] {"a.txt", "b.txt"}) {
      Path p = area.resolve(n);
      if (Files.exists(p) && Files.size(p) == bytes) continue;
      if (pieces) {
        byte[] block = new byte[1 << 20];
        Arrays.fill(block, (byte) 'x');
        try (OutputStream out = Files.newOutputStream(p)) {
          for (long i = 0; i < lines; i++) {
            for (long left = line - 1; left > 0; left -= block.length)
              out.write(block, 0, (int) Math.min(block.length, left));
            out.write('\n');
          }
        }
        continue;
      }
      byte[] block = new byte[LINE * 10_000];
      for (int i = 0; i < block.length; i += LINE) {
        Arrays.fill(block, i, i + LINE - 1, (byte) 'x');
        block[i + LINE - 1] = '\n';
      }
      try (OutputStream out = Files.newOutputStream(p)) {
        for (long left = bytes; left > 0; left -= block.length)
          out.write(block, 0, (int) Math.min(block.length, left));
      }
    }
    // the budgets of a server with this heap (HeapShares in the server): A is what is left after
    // the base (20 MiB) and the collector's headroom (a quarter, at least 32 MiB)
    long heap = heapMib << 20;
    long a = heap - (20L << 20) - Math.max(32L << 20, heap / 4);
    long log = Math.max(8L << 20, (long) (a * 0.10));
    long connections = Math.max(4L << 20, (long) ((a - log) * 0.09 / 0.90));
    long inboxes = Math.max(10L << 20, (long) (a * 0.55) - log);
    long work = Math.max(32L << 20, heap / 4) / 2;
    boolean slowByDelay = kind.endsWith("-delay");
    StreamFlows f =
        new StreamFlows(
            area,
            b ->
                b.inboxBytes(inboxes)
                    .connections(new Connections(connections, Connections.DEFAULT_THREADS))
                    .workBytes(work, work)
                    // the server's message log holds its share of the heap, 8 MiB here: about
                    // 5,000 of these messages (the engine alone counts 100,000 by default)
                    .limits(StreamFlows.limits(java.time.Duration.ofSeconds(30), 5_000))
                    .nodeTypes(Delay.class, JsFunction.class));
    f.sink("error").sink("ended");
    for (String x : new String[] {"a", "b"}) {
      f.node("read-" + x, "file-read", Map.of("file", "files:" + x + ".txt", "readAs", "stream"))
          .wire("start", "out", "read-" + x)
          .wire("read-" + x, "error", "error")
          .wire("read-" + x, "ended", "ended");
      if (pieces) {
        f.node(
                "buffer-" + x,
                "stream-buffer",
                Map.of("sendAs", "attachment", "largestPiece", StreamBuffer.MAX_LARGEST_PIECE))
            .node("count-" + x, "streams-test-sink", Map.of("key", "count-" + x, "countOnly", true, "sleepMs", 0))
            .pipe("read-" + x, "stream", "buffer-" + x, "in")
            .wire("buffer-" + x, "out", "count-" + x)
            .wire("buffer-" + x, "error", "error")
            .wire("buffer-" + x, "ended", "ended")
            .wire("count-" + x, "error", "error");
      } else if (kind.startsWith("split")) {
        f.node("buffer-" + x, "stream-buffer", Map.of())
            .node("count-" + x, "streams-test-sink", Map.of("key", "count-" + x, "countOnly", true, "sleepMs", 0))
            .pipe("read-" + x, "stream", "buffer-" + x, "in")
            .wire("buffer-" + x, "error", "error")
            .wire("buffer-" + x, "ended", "ended")
            .wire("count-" + x, "error", "error");
        if (kind.equals("split-count")) {
          f.wire("buffer-" + x, "out", "count-" + x);
        } else if (slowByDelay) {
          f.node("delay-" + x, "delay", Map.of("seconds", 0.001))
              .wire("buffer-" + x, "out", "delay-" + x)
              .wire("delay-" + x, "out", "count-" + x)
              .wire("delay-" + x, "error", "error");
        } else {
          f.node("slow-" + x, "streams-test-slow", Map.of())
              .wire("buffer-" + x, "out", "slow-" + x)
              .wire("slow-" + x, "out", "count-" + x)
              .wire("slow-" + x, "error", "error");
        }
      } else if (kind.equals("collect")) {
        f.node("buffer-" + x, "stream-buffer", Map.of())
            // a hang bound, not the point: under load one call can pass the default second
            .node("function-" + x, "js-function", Map.of("code", "return message;", "timeoutMillis", 30_000))
            .node("collect-" + x, "stream", Map.of("streams", "collect", "textPath", "payload.text"))
            .node("write-" + x, "file-write", Map.of("file", "files:" + x + "-copy.txt"))
            .pipe("read-" + x, "stream", "buffer-" + x, "in")
            .wire("buffer-" + x, "out", "function-" + x)
            .wire("function-" + x, "out", "collect-" + x)
            .pipe("collect-" + x, "stream", "write-" + x, "stream")
            .wire("buffer-" + x, "error", "error")
            .wire("function-" + x, "error", "error")
            .wire("collect-" + x, "error", "error")
            .wire("write-" + x, "out", "out")
            .wire("write-" + x, "error", "error")
            .wire("buffer-" + x, "ended", "ended")
            .wire("collect-" + x, "ended", "ended")
            .wire("write-" + x, "ended", "ended");
      } else {
        f.node("write-" + x, "file-write", Map.of("file", "files:" + x + "-copy.txt"))
            .pipe("read-" + x, "stream", "write-" + x, "stream")
            .wire("write-" + x, "out", "out")
            .wire("write-" + x, "error", "error")
            .wire("write-" + x, "ended", "ended");
      }
    }
    if (!kind.startsWith("split") && !pieces) f.sink("out");
    f.deploy();
    long startLive = live();
    // a full collection every two seconds while the streams run, to see what is live (a young
    // collection's figure holds the old generation's garbage too)
    AtomicLong peakLive = new AtomicLong(startLive);
    Thread watch =
        Thread.ofPlatform()
            .daemon()
            .start(
                () -> {
                  try {
                    while (!Thread.currentThread().isInterrupted()) {
                      Thread.sleep(2_000);
                      peakLive.accumulateAndGet(live(), Math::max);
                    }
                  } catch (InterruptedException e) {
                    // done
                  }
                });
    long t0 = System.nanoTime();
    f.fire(Map.of());
    long until = System.nanoTime() + Duration.ofHours(3).toNanos();
    int expectedEnded = kind.equals("collect") ? 8 : 4;
    while (System.nanoTime() < until) {
      boolean done =
          kind.startsWith("split") || pieces
              ? StreamFlows.Sink.count("count-a").get() >= lines
                  && StreamFlows.Sink.count("count-b").get() >= lines
              : StreamFlows.Sink.count("out").get() >= 2;
      if (done && StreamFlows.Sink.count("ended").get() >= expectedEnded) break;
      if (StreamFlows.Sink.count("error").get() > 0) break;
      Thread.sleep(100);
    }
    double seconds = (System.nanoTime() - t0) / 1e9;
    watch.interrupt();
    watch.join();
    long endLive = live();
    if (System.getenv("STREAMS_DUMP") != null)
      ManagementFactory.getPlatformMXBean(com.sun.management.HotSpotDiagnosticMXBean.class)
          .dumpHeap(System.getenv("STREAMS_DUMP"), true);
    if (kind.startsWith("split") || pieces) {
      System.out.println("lines a: " + StreamFlows.Sink.count("count-a").get() + " of " + lines);
      System.out.println("lines b: " + StreamFlows.Sink.count("count-b").get() + " of " + lines);
    } else {
      for (Message m : StreamFlows.all("out"))
        System.out.println(
            "written " + m.payload().get("file").get("path").asString() + ": "
                + m.payload().get("file").get("written").asLong() + " of " + bytes);
      if (kind.equals("collect"))
        for (String x : new String[] {"a", "b"}) {
          Path copy = area.resolve(x + "-copy.txt");
          System.out.println(
              "identical " + x + ": "
                  + (Files.exists(copy) && Files.mismatch(area.resolve(x + ".txt"), copy) == -1));
        }
    }
    var errors = StreamFlows.all("error");
    System.out.println("errors: " + errors.size());
    for (Message m : errors.subList(0, Math.min(5, errors.size())))
      System.out.println("error: at " + m.history().getLast().nodeName() + ": " + m.error().what());
    for (Message m : StreamFlows.all("ended")) System.out.println("ended: " + m.payload().get("status").asString());
    System.out.printf(
        "live heap MB: start %d, peak %d, end %d; %.1f s; budgets MB: inboxes %d, connections %d, work %d%n",
        startLive >> 20, peakLive.get() >> 20, endLive >> 20, seconds, inboxes >> 20, connections >> 20, work >> 20);
    f.close();
    for (String n : new String[] {"a-copy.txt", "b-copy.txt"}) Files.deleteIfExists(area.resolve(n));
    System.out.println("finished");
  }

  /** The heap in use right after a full collection: what is live. */
  static long live() {
    System.gc();
    return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
  }
}
