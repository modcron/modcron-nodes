// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.node.ObjectNode;

/**
 * Run in a JVM of its own with a small heap by {@link HeldResultSmallHeapTest}, with the node at its
 * default settings on the smallest server's shares: one node's result, as large as its default
 * limit allows, is held in the next node's inbox on purpose (that node is busy with an earlier
 * message and does not take it), and then a second node does the same work. It says on its lines
 * what happened to the second: {@code second done} (a result) or {@code second refused: <words>}.
 * Modes: {@code zip} (Zip unpacking an archive of three quarters of the default total, which the
 * smallest server can give one node alone, twice), {@code zip-default} (Zip unpacking an archive of
 * the whole default total: given, after one asked collection when the heap reads dirty, and then
 * the same as {@code zip}), {@code zip-over} (Zip with Max unpacked size 100 MiB unpacking an
 * archive of that size, which this heap can never give one node: refused in words within 6 s,
 * at most one collection gap and never the 30 s wait, said as {@code first refused: <words>}, and
 * the server stays up) and {@code file-read} (File Read reading a file of the whole default size
 * limit as an attachment, twice).
 */
public final class HeldResultSmallHeapMain {
  private HeldResultSmallHeapMain() {}

  /** A trigger with several instances in one flow, each started by its node id. */
  @NodeType(id = "held-test-start", name = "Start", category = "triggers")
  public static class Starts implements TriggerNode<NoConfig> {
    static final Map<String, TriggerHost<NoConfig>> HOSTS = new ConcurrentHashMap<>();

    @Override
    public void start(TriggerHost<NoConfig> host) {
      HOSTS.put(host.node().id(), host);
    }
  }

  /** Busy with its first message until the test opens the gate; takes nothing else meanwhile. */
  @NodeType(id = "held-test-hold", name = "Hold", outputs = {})
  public static class Hold implements ProcessNode<NoConfig> {
    static final CountDownLatch REACHED = new CountDownLatch(1);
    static final CountDownLatch OPEN = new CountDownLatch(1);

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws Exception {
      REACHED.countDown();
      OPEN.await();
      return Outputs.none();
    }
  }

  public static void main(String[] args) throws Exception {
    ForkedWait.shorten();
    String mode = args[0];
    Path area = Files.createTempDirectory("held-result");
    try {
      byte[] archive = null;
      String type;
      if (mode.startsWith("zip")) {
        archive =
            mode.equals("zip-over")
                ? packedPlain(zipResultBytes(mode))
                : ZipArchives.zip("big.bin", ZipArchives.plain(zipResultBytes(mode)));
        type = "zip";
      } else {
        for (String n : new String[] {"a.bin", "b.bin"}) {
          byte[] b = new byte[(int) (FileRead.DEFAULT_SIZE_MIB * Sizes.MIB)];
          new Random(n.hashCode()).nextBytes(b);
          Files.write(area.resolve(n), b);
        }
        type = "file-read";
      }
      run(mode, type, archive, area);
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  /** What the archive unpacks to: the whole default total, 100 MiB, or three quarters of the total. */
  static long zipResultBytes(String mode) {
    long whole = Unpacking.DEFAULT_TOTAL_MIB * Sizes.MIB;
    if (mode.equals("zip-over")) return OVER_MIB * Sizes.MIB;
    return mode.equals("zip-default") ? whole : whole / 4 * 3;
  }

  /** Max unpacked size of the {@code zip-over} mode, and what its archive unpacks to. */
  static final int OVER_MIB = 100;

  /**
   * A zip of one entry of {@code size} bytes of plain data, written a piece at a time: the data
   * itself would not fit this heap beside the node's work.
   */
  static byte[] packedPlain(long size) throws java.io.IOException {
    byte[] piece = ZipArchives.plain(Sizes.MIB);
    java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
    try (java.util.zip.ZipOutputStream z = new java.util.zip.ZipOutputStream(out)) {
      z.putNextEntry(new java.util.zip.ZipEntry("big.bin"));
      for (long left = size; left > 0; left -= piece.length)
        z.write(piece, 0, (int) Math.min(piece.length, left));
      z.closeEntry();
    }
    return out.toByteArray();
  }

  /**
   * What the failure of the first result has to explain itself with: what came out of the error
   * output, if anything, the status of every node (its inbox, what it is busy with, what it
   * refused), what the inboxes hold together against their budget, the work memory figures, the
   * alarms, and whether a node holds something while there is room for the result. Printed only
   * when the run is about to fail; it changes nothing that passes or fails.
   */
  static String whatHappenedToTheFirst(StreamFlows f, long needed, Message refusal) {
    String error = "nothing came out of the error output";
    try {
      Message err =
          refusal != null ? refusal : StreamFlows.Sink.of("error").poll(100, TimeUnit.MILLISECONDS);
      if (err != null) error = "the error output said: " + err.error().what();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      error = "interrupted before the error output could be read";
    }
    var inboxes = f.engine.monitor().inboxBytes();
    long room = inboxes.budgetBytes() - inboxes.usedBytes();
    StringBuilder nodes = new StringBuilder();
    boolean somethingWaits = false;
    for (var r : f.engine.monitor().status(null, null)) {
      nodes.append("\n  node ").append(r);
      boolean waits =
          (r.inboxDepth() != null && r.inboxDepth() > 0)
              || (r.processing() != null && r.processing() > 0)
              || (r.notYet() != null && r.notYet() > 0);
      somethingWaits |= waits;
    }
    return error
        + "\ninboxes together: "
        + inboxes
        + "\nroom free: "
        + room
        + " bytes; the first result needs at least "
        + needed
        + "; a node holds or works on something while the room is enough: "
        + (somethingWaits && room >= needed)
        + "\nwork memory: "
        + f.engine.monitor().work()
        + "\nalarms: "
        + f.engine.monitor().alarms()
        + nodes;
  }

  static void run(String mode, String type, byte[] archive, Path area) throws Exception {
    // the smallest server's shares, as the other small-heap runs
    StreamFlows f =
        new StreamFlows(
            area,
            b ->
                b.inboxBytes(35_441_868L)
                    .workBytes(16L << 20, 16L << 20)
                    .contextBytes(4L << 20)
                    .nodeTypes(Zip.class, Starts.class, Hold.class));
    f.sink("out").sink("error");
    Map<String, Object> config =
        mode.equals("zip-over")
            ? Map.of("operation", "unzip", "maxUnpackedMib", OVER_MIB)
            : mode.startsWith("zip") ? Map.of("operation", "unzip") : Map.of();
    f.node("plug", "held-test-start", Map.of())
        .node("go-a", "held-test-start", Map.of())
        .node("go-b", "held-test-start", Map.of())
        .node("hold", "held-test-hold", Map.of())
        .node("a", type, config)
        .node("b", type, config)
        .wire("plug", "out", "hold")
        .wire("go-a", "out", "a")
        .wire("a", "out", "hold")
        .wire("go-b", "out", "b")
        .wire("b", "out", "out")
        .wire("a", "error", "error")
        .wire("b", "error", "error");
    f.deploy();
    for (long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        Starts.HOSTS.size() < 3 && System.nanoTime() < end; )
      Thread.sleep(10);
    // 1. the next node takes a small message and stays busy with it
    send("plug", "{}", null, null);
    if (!Hold.REACHED.await(30, TimeUnit.SECONDS)) throw new IllegalStateException("hold never reached");
    // 2. the first result, as large as the default allows, waits in its inbox
    send("go-a", mode.startsWith("zip") ? "{}" : "{\"file\":\"files:a.bin\"}", archive, "application/zip");
    // wait until the first result is in the inboxes (the engine's own count of what they hold), not
    // for a fixed time: a slow run must not weaken what the test proves. It fails if never reached.
    if (mode.equals("zip-over")) {
      // more than this heap can ever give one node: refused in words at once, or after one asked
      // collection (5 s at most), never after the 30 s wait for room
      String said = "first not refused: nothing came out of the error output within 6 s";
      for (long end = System.nanoTime() + Duration.ofSeconds(6).toNanos(); System.nanoTime() < end; ) {
        Message err = StreamFlows.Sink.of("error").poll(100, TimeUnit.MILLISECONDS);
        if (err != null) {
          said = "first refused: " + err.error().what();
          break;
        }
      }
      System.out.println(said);
      Hold.OPEN.countDown();
      f.close();
      System.out.println("finished");
      return;
    }
    long resultBytes = mode.startsWith("zip") ? zipResultBytes(mode) : FileRead.DEFAULT_SIZE_MIB * Sizes.MIB;
    long needed = resultBytes * 9 / 10; // the engine estimates by shape: a little under the data itself
    long used = 0;
    Message refusal = null;
    for (long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(120); System.nanoTime() < end; ) {
      used = f.engine.monitor().inboxBytes().usedBytes();
      if (used >= needed) break;
      // a refusal comes out of the error output at once: nothing more will arrive in the inboxes
      refusal = StreamFlows.Sink.of("error").poll(20, TimeUnit.MILLISECONDS);
      if (refusal != null) break;
    }
    if (used < needed) {
      System.out.println(whatHappenedToTheFirst(f, needed, refusal));
      if (refusal != null)
        throw new IllegalStateException("refused instead of given: " + refusal.error().what());
      throw new IllegalStateException(
          "the first result never reached the inboxes: they hold " + used + " bytes, expected at least " + needed);
    }
    System.out.println("first delivered; the inboxes hold " + (used >> 20) + " MB");
    // 3. the second does the same work
    send("go-b", mode.startsWith("zip") ? "{}" : "{\"file\":\"files:b.bin\"}", archive, "application/zip");
    String said = "second refused: nothing came out within 90 s";
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
      Message out = StreamFlows.Sink.of("out").poll(100, TimeUnit.MILLISECONDS);
      if (out != null) {
        said = "second done";
        break;
      }
      Message err = StreamFlows.Sink.of("error").poll(100, TimeUnit.MILLISECONDS);
      if (err != null) {
        said = "second refused: " + err.error().what();
        break;
      }
    }
    System.out.println(said);
    Hold.OPEN.countDown();
    f.close();
    System.out.println("finished");
  }

  static void send(String start, String payload, byte[] attachment, String type) throws Exception {
    TriggerHost<NoConfig> host = Starts.HOSTS.get(start);
    Message m = host.newMessage((ObjectNode) StreamFlows.JSON.readTree(payload));
    if (attachment != null) m = m.withAttachment("in", type, attachment);
    host.emit("out", m);
  }
}
