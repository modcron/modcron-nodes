// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryEstimate;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.ServerJvm;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run by {@link WatchdogSmallHeapTest} in a JVM of its own on the smallest server's heap and
 * collector: two Watchdogs at once with Repeat on, keeping
 * the most they may (1 MiB), on the smallest server's shares: one fed the largest message it keeps
 * (a text payload and an attachment, {@link #textChars} and {@link #attachmentBytes}), the other
 * small ones. Each says it is silent {@code args[0]} times. Prints {@code large: <silences> <last text length>
 * <attachment length> <shared>}, {@code small: <silences>}, and {@code grew: <bytes>}: how much the
 * live heap grew from the first silence to the last (measured after a whole-heap collection).
 */
public final class WatchdogSmallHeapMain {
  private WatchdogSmallHeapMain() {}

  static final JsonMapper JSON = JsonMapper.builder().build();
  static final Duration SOON = Duration.ofSeconds(30);
  static final Duration N = Duration.ofSeconds(1);

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    int silences = Integer.parseInt(args[0]);
    Map<String, Object> config =
        Map.of("seconds", N.toMillis() / 1000.0, "repeat", true, "keepKiB", Watchdog.MAX_KEEP_KIB);
    try (NodeHarness large = NodeHarness.of(Watchdog.class).config(config).smallestServer().start();
        NodeHarness small = NodeHarness.of(Watchdog.class).config(config).smallestServer().start()) {
      Message big =
          large
              .message(JSON.writeValueAsString("x".repeat(textChars())))
              .withAttachment("big.bin", "application/octet-stream", new byte[attachmentBytes()]);
      large.send(big);
      Message out = large.next("out", SOON);
      long keep = (long) (Watchdog.MAX_KEEP_KIB * 1024);
      System.out.println("held: " + Watchdog.heldAtMost(out, keep) + " of " + keep);
      big = null;
      small.send(JSON.readTree("{\"beat\":1}"), Set.of(), null);
      small.next("out", SOON);

      long first = 0;
      Message last = null;
      for (int i = 1; i <= silences; i++) {
        // both at once: their wakes fall due together, each on its own worker
        Thread a = Thread.ofPlatform().start(() -> large.advance(N));
        Thread b = Thread.ofPlatform().start(() -> small.advance(N));
        a.join();
        b.join();
        Message l = large.next("silent", SOON);
        last = l;
        Message s = small.next("silent", SOON);
        if (l.payload().at("/watchdog/count").asInt() != i || s.payload().at("/watchdog/count").asInt() != i)
          throw new AssertionError("silence " + i + " counted " + l.payload().get("watchdog") + " and " + s.payload().get("watchdog"));
        if (i == 1) first = liveHeap();
      }
      long grew = liveHeap() - first;
      // the last silence as next() gave it: received() may keep only a summary of one this large
      boolean shared =
          last.payload().get("last") == out.payload()
              && last.attachments().get("big.bin") == out.attachments().get("big.bin");
      System.out.println(
          "large: "
              + large.received("silent").size()
              + " "
              + last.payload().get("last").asString().length()
              + " "
              + last.attachments().get("big.bin").size()
              + " "
              + shared);
      System.out.println("small: " + small.received("silent").size());
      System.out.println("errors: " + (large.received("error").size() + small.received("error").size()));
      System.out.println("grew: " + grew);
    }
    System.exit(0);
  }

  /** The attachment of the large message: a quarter of the most a Watchdog keeps. */
  static int attachmentBytes() {
    return (int) (Watchdog.MAX_KEEP_KIB * 1024 / 4);
  }

  /** The text of the large message: the rest of the most a Watchdog keeps, by its estimate. */
  static int textChars() {
    long keep = (long) (Watchdog.MAX_KEEP_KIB * 1024);
    return (int) ((keep - MemoryEstimate.bytes(attachmentBytes()) - MemoryEstimate.text(0)) / 2);
  }

  /** The live heap after a whole-heap collection. */
  static long liveHeap() {
    MemoryMXBean m = ManagementFactory.getMemoryMXBean();
    System.gc();
    return m.getHeapMemoryUsage().getUsed();
  }
}
