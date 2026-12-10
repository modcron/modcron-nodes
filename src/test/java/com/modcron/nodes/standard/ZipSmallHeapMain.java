// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Run in a JVM of its own with a small heap by {@link ZipSmallHeapTest}, with the node's default
 * settings, and says on its first line what happened: for each message sent, {@code unpacked} (a
 * result) or {@code refused: <words>}. Modes: {@code unzip} (one node, an archive that unpacks to
 * the whole default total), {@code unzip-two} (two nodes, both at once), {@code zip} (one 20 MiB
 * attachment that does not pack), {@code gzip} (the same), {@code gunzip} (a gzip that unpacks to
 * the whole default total).
 */
public final class ZipSmallHeapMain {
  private ZipSmallHeapMain() {}

  /** The most the default unpacks to. */
  static final long DEFAULT_TOTAL = Unpacking.DEFAULT_TOTAL_MIB * Sizes.MIB;

  public static void main(String[] args) throws Exception {
    String mode = args[0];
    try {
      switch (mode) {
        case "unzip" -> System.out.println(one("unzip", archive(), "application/zip"));
        case "unzip-two" -> two();
        case "unzip-16" -> System.out.println(one("unzip", ZipArchives.zip("big.bin", ZipArchives.plain(16 * Sizes.MIB)), "application/zip"));
        case "zip-8" -> System.out.println(one("zip", 8 * (int) Sizes.MIB, "application/octet-stream"));
        case "zip" -> System.out.println(one("zip", 20 * (int) Sizes.MIB, "application/octet-stream"));
        case "gzip" -> System.out.println(one("gzip", 20 * (int) Sizes.MIB, "application/octet-stream"));
        case "gunzip" -> System.out.println(one("gunzip", ZipArchives.gzip(ZipArchives.plain(DEFAULT_TOTAL)), "application/gzip"));
        default -> throw new IllegalArgumentException(mode);
      }
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  static byte[] archive() {
    return ZipArchives.zip("big.bin", ZipArchives.plain(DEFAULT_TOTAL));
  }

  static byte[] random(int n) {
    byte[] b = new byte[n];
    new Random(7).nextBytes(b);
    return b;
  }

  static String one(String operation, byte[] data, String type) {
    try (NodeHarness h = NodeHarness.of(Zip.class).config(Map.of("operation", operation)).start()) {
      return answer(h, data, type);
    }
  }

  /**
   * One message with {@code randomBytes} random bytes as its attachment. The array is made inside
   * the send and not kept, as on a server where nothing but the message holds it: a test that
   * kept its own copy would use memory the server does not.
   */
  static String one(String operation, int randomBytes, String type) {
    try (NodeHarness h = NodeHarness.of(Zip.class).config(Map.of("operation", operation)).start()) {
      h.send(h.message("{}").withAttachment("in", type, random(randomBytes)));
      return await(h);
    }
  }

  static String answer(NodeHarness h, byte[] data, String type) {
    h.send(h.message("{}").withAttachment("in", type, data));
    return await(h);
  }

  private static String await(NodeHarness h) {
    // whichever output the message leaves by, as soon as it does
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
      Message out = h.poll("out", Duration.ofMillis(100));
      if (out != null) return "unpacked " + out.attachments().keySet();
      Message err = h.poll("error", Duration.ofMillis(100));
      if (err != null) return "refused: " + err.error().what();
    }
    return "refused: nothing came out within 90 s";
  }

  /** Two Zip nodes, each given the archive at the same moment. */
  static void two() throws Exception {
    byte[] data = archive();
    try (NodeHarness a = NodeHarness.of(Zip.class).config(Map.of("operation", "unzip")).start();
        NodeHarness b = NodeHarness.of(Zip.class).config(Map.of("operation", "unzip")).start()) {
      List<String> said = new ArrayList<>();
      Thread[] t = new Thread[2];
      NodeHarness[] hs = {a, b};
      for (int i = 0; i < 2; i++) {
        NodeHarness h = hs[i];
        t[i] = new Thread(() -> {
          String r = answer(h, data, "application/zip");
          synchronized (said) { said.add(r); }
        });
        t[i].start();
      }
      for (Thread x : t) x.join();
      System.out.println("two " + said.stream().map(r -> r.startsWith("unpacked") ? "unpacked" : "refused").sorted().toList());
      said.forEach(r -> System.out.println(r));
    }
  }
}
