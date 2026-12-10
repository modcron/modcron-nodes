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
 * (decompress) → File Write, then the copy compared byte for byte), {@code held <n> [MiB]} (results
 * made while an earlier one is held downstream), {@code error-dropped} (by hand: see {@link
 * #errorDropped}).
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
        case "error-dropped" -> errorDropped();
        case "held" -> held(Integer.parseInt(args[1]), args.length > 2 ? Integer.parseInt(args[2]) : Compress.DEFAULT_LARGEST_MIB);
        case "decompress-16" -> System.out.println(one(Map.of("operation", "decompress"), "in.gz", gzipOf(16 * Sizes.MIB)));
        case "compress" -> System.out.println(oneRandom(Map.of(), "in.bin", 20 * (int) Sizes.MIB));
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

  /**
   * One message with {@code randomBytes} random bytes as its attachment, made inside the send and
   * not kept: on a server nothing but the message holds them, and a test that kept its own copy
   * would use memory the server does not.
   */
  static String oneRandom(Map<String, Object> config, String name, int randomBytes) {
    try (NodeHarness h = NodeHarness.of(Compress.class).smallestServer().config(config).start()) {
      h.send(h.message("{}").withAttachment(name, "application/octet-stream", random(randomBytes)));
      return await(h);
    }
  }

  static String answer(NodeHarness h, String name, byte[] data) {
    h.send(h.message("{}").withAttachment(name, "application/octet-stream", data));
    return await(h);
  }

  private static String await(NodeHarness h) {
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
      Message out = h.poll("out", Duration.ofMillis(100));
      if (out != null) {
        var a = out.attachments().values().iterator().next();
        return "done " + a.name() + " " + a.size();
      }
      Message err = h.poll("error", Duration.ofMillis(100));
      if (err != null) return "refused: " + err.error().what();
      if (h.log().stream().anyMatch(l -> l.startsWith("Unhandled error"))) break;
    }
    // The node refused in words, but the engine had no room to deliver the refused message (with
    // its large attachment) to the error output either, so it said so in the node log only
    // ("Unhandled error: refused: ..."): the refusal is in words there.
    List<String> log = h.log();
    String refusal = log.stream().filter(l -> l.startsWith("Error: ")).findFirst().orElse(null);
    if (refusal != null && log.stream().anyMatch(l -> l.startsWith("Unhandled error")))
      return "refused (said in the node log; the error output had no room for the message): "
          + refusal.substring("Error: ".length());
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

  /** Holds the first message it is given in its handler until the test lets go; then takes the rest. */
  @com.modcron.node.NodeType(id = "compress-test-holder", name = "Holder", outputs = {})
  public static class Holder implements com.modcron.node.ProcessNode<com.modcron.node.NoConfig> {
    static final java.util.concurrent.CountDownLatch HOLDING = new java.util.concurrent.CountDownLatch(1);
    static final java.util.concurrent.CountDownLatch LET_GO = new java.util.concurrent.CountDownLatch(1);
    static final java.util.concurrent.atomic.AtomicInteger TAKEN = new java.util.concurrent.atomic.AtomicInteger();

    @Override
    public com.modcron.node.Outputs onMessage(Message in, com.modcron.node.NodeHost<com.modcron.node.NoConfig> host)
        throws Exception {
      if (TAKEN.incrementAndGet() == 1) {
        HOLDING.countDown();
        LET_GO.await();
      }
      return com.modcron.node.Outputs.none();
    }
  }

  /**
   * The case of a result still held downstream, made to happen: Start → Compress (decompress, at
   * its defaults) → Holder, on one server with the smallest server's shares. The first result is
   * held in Holder's handler, so it stays live; then {@code more} further messages are
   * decompressed one after another while it is held (their results waiting in Holder's inbox, or
   * refused there in words). Each says how it ended; Holder then lets go. Each input decompresses
   * to just under Largest result, the default unless a third argument gives it in MiB.
   */
  /**
   * An engine behaviour seen beside this node, made to happen: a message refused in words whose
   * copy for the error output finds no room in the inboxes is dropped, said only in the node log
   * ("Unhandled error: …"). Start → Compress (decompress) with its error output → Holder, on one
   * server with the smallest server's shares; each message carries 12 MiB that are not gzip, so
   * Compress refuses each in words. The first error copy is held in Holder's handler, the next
   * waits in its inbox; a third finds the inboxes full. Prints what reached Holder and the node
   * log lines that say a message was dropped. Not part of the suite (it shows the engine's
   * behaviour, not this node's): run it by hand, {@code CompressSmallHeapMain error-dropped}; it
   * prints one "node log: Unhandled error: …" line on every run.
   */
  static void errorDropped() throws Exception {
    byte[] notGzip = random(12 << 20);
    StreamFlows f =
        new StreamFlows(
            Files.createTempDirectory("compress-error-dropped"),
            b ->
                b.inboxBytes(35_441_868L)
                    .workBytes(16L << 20, 16L << 20)
                    .contextBytes(4L << 20)
                    .nodeTypes(Compress.class, Holder.class));
    f.node("unpack", "compress", Map.of("operation", "decompress"))
        .node("holder", "compress-test-holder", Map.of())
        .wire("start", "out", "unpack")
        .wire("unpack", "error", "holder");
    f.deploy();
    var start = StreamFlows.Start.HOST.get();
    for (int i = 0; i < 3; i++) {
      try {
        start.emit("out", start.newMessage(StreamFlows.JSON.createObjectNode()).withAttachment("in.gz", "application/gzip", notGzip));
      } catch (RuntimeException e) {
        System.out.println("emit " + (i + 1) + " refused: " + e.getMessage());
      }
      Thread.sleep(1000);
    }
    System.out.println("held by holder: " + (Holder.HOLDING.getCount() == 0) + ", waiting in its inbox: " + waiting(f));
    var unpack = f.engine.operate().log(new com.modcron.engine.LogQuery(null, null, null, "unpack", null, 10_000, null));
    for (var l : unpack) if (l.text().startsWith("Unhandled error")) System.out.println("node log: " + l.text());
    Holder.LET_GO.countDown();
    f.close();
    System.out.println("finished");
  }

  /** The messages waiting in the holder's inbox. */
  static int waiting(StreamFlows f) {
    for (var r : f.engine.monitor().status(null, null))
      if (r.nodeId().equals("holder") && r.inboxDepth() != null) return r.inboxDepth();
    return 0;
  }

  static void held(int more, int largestMib) throws Exception {
    byte[] data = gzipOf(largestMib * Sizes.MIB - 1024);
    StreamFlows f =
        new StreamFlows(
            Files.createTempDirectory("compress-held"),
            b ->
                b.inboxBytes(35_441_868L)
                    .workBytes(16L << 20, 16L << 20)
                    .contextBytes(4L << 20)
                    .nodeTypes(Compress.class, Holder.class));
    f.sink("error");
    f.node("unpack", "compress", Map.of("operation", "decompress", "largestResultMib", largestMib))
        .node("holder", "compress-test-holder", Map.of())
        .wire("start", "out", "unpack")
        .wire("unpack", "out", "holder")
        .wire("unpack", "error", "error");
    f.deploy();
    var start = StreamFlows.Start.HOST.get();
    start.emit("out", start.newMessage(StreamFlows.JSON.createObjectNode()).withAttachment("in.gz", "application/gzip", data));
    if (!Holder.HOLDING.await(60, java.util.concurrent.TimeUnit.SECONDS)) {
      System.out.println("refused: the first result never reached the holder: " + StreamFlows.all("error"));
      f.close();
      return;
    }
    System.out.println("held");
    for (int i = 0; i < more; i++) {
      int before = waiting(f);
      start.emit("out", start.newMessage(StreamFlows.JSON.createObjectNode()).withAttachment("in.gz", "application/gzip", data));
      String said = null;
      for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); said == null && System.nanoTime() < end; ) {
        Message err = StreamFlows.Sink.of("error").poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
        if (err != null) said = "refused: " + err.error().what();
        else if (waiting(f) > before) said = "done (waiting in the holder's inbox)";
      }
      System.out.println(said == null ? "refused: nothing came out within 90 s" : said);
    }
    Holder.LET_GO.countDown();
    f.close();
    System.out.println("finished");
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
