// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Connections;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.zip.GZIPOutputStream;

/**
 * Run in a JVM of its own with a small heap by {@link CompressSmallHeapTest}, at the node's
 * default settings and the smallest server's shares, and says what happened, one line each:
 * {@code done} (a result) or {@code refused: <words>}. Modes: {@code decompress} (one message whose
 * gzip decompresses to just under the default Largest result), {@code decompress-two} (the same on
 * two nodes at once), {@code decompress-16} (a 16 MiB result, which such a server delivers), {@code compress} (a 20 MiB attachment that does not compress), {@code
 * stream <bytes> <folder>} (two flows at once, each File Read (stream) → Compress → Compress
 * (decompress) → File Write, then the copy compared byte for byte).
 */
public final class CompressSmallHeapMain {
  private CompressSmallHeapMain() {}

  /** Just under the default Largest result. */
  static final long NEAR_LIMIT = Compress.DEFAULT_LARGEST_MIB * Sizes.MIB - 1024;

  public static void main(String[] args) throws Exception {
    try {
      switch (args[0]) {
        case "decompress" -> System.out.println(one(Map.of("operation", "decompress"), "in.gz", nearLimit()));
        case "decompress-two" -> two(nearLimit());
        case "decompress-16" -> System.out.println(one(Map.of("operation", "decompress"), "in.gz", gzipOf(16 * Sizes.MIB)));
        case "compress" -> System.out.println(one(Map.of(), "in.bin", random(20 * (int) Sizes.MIB)));
        case "stream" -> streams(Long.parseLong(args[1]), Path.of(args[2]));
        default -> throw new IllegalArgumentException(args[0]);
      }
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  /** A gzip of {@link #NEAR_LIMIT} bytes of data that compresses as real data does (not zeros). */
  static byte[] nearLimit() throws IOException {
    return gzipOf(NEAR_LIMIT);
  }

  static byte[] gzipOf(long size) throws IOException {
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    try (GZIPOutputStream z = new GZIPOutputStream(b, 64 * 1024)) {
      plain(z, size);
    }
    return b.toByteArray();
  }

  /** Writes {@code size} bytes as {@link ZipArchives#plain} makes them, a block at a time. */
  static void plain(OutputStream out, long size) throws IOException {
    final int step = 250;
    byte[] block = new byte[30_000];
    new Random(1).nextBytes(block);
    Random changed = new Random(2);
    byte[] piece = new byte[step];
    long i = 0;
    for (long at = 0; at < size; at += step, i++) {
      int k = (int) Math.min(step, size - at);
      System.arraycopy(block, (int) ((i * step) % (block.length - step)), piece, 0, k);
      piece[k - 1] = (byte) changed.nextInt();
      out.write(piece, 0, k);
    }
  }

  static byte[] random(int n) {
    byte[] b = new byte[n];
    new Random(7).nextBytes(b);
    return b;
  }

  static String one(Map<String, Object> config, String name, byte[] data) {
    try (NodeHarness h = NodeHarness.of(Compress.class).smallestServer().config(config).start()) {
      return answer(h, name, data);
    }
  }

  static String answer(NodeHarness h, String name, byte[] data) {
    h.send(h.message("{}").withAttachment(name, "application/octet-stream", data));
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
      Message out = h.poll("out", Duration.ofMillis(100));
      if (out != null) {
        var a = out.attachments().values().iterator().next();
        return "done " + a.name() + " " + a.size();
      }
      Message err = h.poll("error", Duration.ofMillis(100));
      if (err != null) return "refused: " + err.error().what();
    }
    // what everything was waiting on, for the run that shows it
    StringBuilder why = new StringBuilder("refused: nothing came out within 90 s; the node log: ").append(h.log());
    Runtime rt = Runtime.getRuntime();
    why.append("; heap used ").append((rt.totalMemory() - rt.freeMemory()) >> 20).append(" MiB of ").append(rt.maxMemory() >> 20);
    Thread.getAllStackTraces().forEach((t, st) -> {
      why.append("\n--- ").append(t.getName()).append(' ').append(t.getState());
      for (StackTraceElement e : st) why.append("\n    at ").append(e);
    });
    return why.toString();
  }

  /**
   * Two nodes on one server with the smallest server's shares, each given the same message at the
   * same moment.
   */
  static void two(byte[] data) throws Exception {
    StreamFlows f =
        new StreamFlows(
            Files.createTempDirectory("compress-two"),
            b ->
                b.inboxBytes(35_441_868L)
                    .workBytes(16L << 20, 16L << 20)
                    .contextBytes(4L << 20)
                    .nodeTypes(Compress.class));
    f.sink("out").sink("error");
    for (String x : new String[] {"a", "b"})
      f.node(x, "compress", Map.of("operation", "decompress"))
          .wire("start", "out", x)
          .wire(x, "out", "out")
          .wire(x, "error", "error");
    f.deploy();
    var start = StreamFlows.Start.HOST.get();
    start.emit("out", start.newMessage(StreamFlows.JSON.createObjectNode()).withAttachment("in.gz", "application/gzip", data));
    List<String> said = new ArrayList<>();
    for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
        said.size() < 2 && System.nanoTime() < end; ) {
      Message out = StreamFlows.Sink.of("out").poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (out != null) {
        var a = out.attachments().values().iterator().next();
        said.add("done " + a.name() + " " + a.size());
      }
      Message err = StreamFlows.Sink.of("error").poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (err != null) said.add("refused: " + err.error().what());
    }
    System.out.println("two");
    said.forEach(System.out::println);
    f.close();
  }

  /** Two flows at once, each compressing then decompressing a file of this size as a stream. */
  static void streams(long bytes, Path area) throws Exception {
    for (String n : new String[] {"a.bin", "b.bin"}) {
      Path p = area.resolve(n);
      if (Files.exists(p) && Files.size(p) == bytes) continue;
      try (OutputStream out = new java.io.BufferedOutputStream(Files.newOutputStream(p), 1 << 16)) {
        plain(out, bytes);
      }
    }
    // the budgets of a server with a 128 MiB heap, as StreamsSmallHeapMain works them out
    long heap = 128L << 20;
    long a = heap - (20L << 20) - Math.max(32L << 20, heap / 4);
    long log = Math.max(8L << 20, (long) (a * 0.10));
    long connections = Math.max(4L << 20, (long) ((a - log) * 0.09 / 0.90));
    long inboxes = Math.max(10L << 20, (long) (a * 0.55) - log);
    long work = Math.max(32L << 20, heap / 4) / 2;
    StreamFlows f =
        new StreamFlows(
            area,
            b ->
                b.inboxBytes(inboxes)
                    .connections(new Connections(connections, Connections.DEFAULT_THREADS))
                    .workBytes(work, work)
                    .limits(StreamFlows.limits(Duration.ofSeconds(30), 5_000))
                    .nodeTypes(Compress.class));
    f.sink("error").sink("ended").sink("out");
    for (String x : new String[] {"a", "b"}) {
      f.node("read-" + x, "file-read", Map.of("file", "files:" + x + ".bin", "readAs", "stream"))
          .node("pack-" + x, "compress", Map.of())
          .node("unpack-" + x, "compress", Map.of("operation", "decompress"))
          .node("write-" + x, "file-write", Map.of("file", "files:" + x + "-copy.bin"))
          .wire("start", "out", "read-" + x)
          .pipe("read-" + x, "stream", "pack-" + x, "in")
          .pipe("pack-" + x, "stream", "unpack-" + x, "in")
          .pipe("unpack-" + x, "stream", "write-" + x, "stream")
          .wire("write-" + x, "out", "out");
      for (String n : new String[] {"read-", "pack-", "unpack-", "write-"})
        f.wire(n + x, "error", "error").wire(n + x, "ended", "ended");
    }
    f.deploy();
    long t0 = System.nanoTime();
    f.fire(Map.of());
    long until = System.nanoTime() + Duration.ofHours(3).toNanos();
    while (System.nanoTime() < until) {
      if (StreamFlows.Sink.count("out").get() >= 2 && StreamFlows.Sink.count("ended").get() >= 8) break;
      if (StreamFlows.Sink.count("error").get() > 0) break;
      Thread.sleep(100);
    }
    for (Message m : StreamFlows.all("error")) System.out.println("refused: " + m.error().what());
    for (String x : new String[] {"a", "b"}) {
      Path copy = area.resolve(x + "-copy.bin");
      boolean same = Files.exists(copy) && Files.mismatch(area.resolve(x + ".bin"), copy) == -1;
      System.out.println("identical " + x + ": " + same);
      Files.deleteIfExists(copy);
    }
    System.out.printf("%.1f s%n", (System.nanoTime() - t0) / 1e9);
    f.close();
    System.out.println("finished");
  }
}
