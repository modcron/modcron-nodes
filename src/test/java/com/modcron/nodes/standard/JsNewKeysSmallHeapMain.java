// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.lang.management.ManagementFactory;

/**
 * Run by {@link JsNewKeysSmallHeapTest} in a JVM of its own: one JS Function whose script reads
 * every property of an object keyed by ids. {@code args[0]} messages of about {@code args[1]}
 * characters, each keyed by {@code args[2]} ids no earlier message had. Prints {@code after <n>:
 * kept <MiB>} (the heap after a collection, less the heap after a collection before the first)
 * every 10 messages, then {@code finished}.
 */
public final class JsNewKeysSmallHeapMain {
  public static void main(String[] args) throws Exception {
    int messages = Integer.parseInt(args[0]);
    int chars = Integer.parseInt(args[1]);
    int keys = Integer.parseInt(args[2]);
    var node = new JsFunction();
    var host =
        new TestHost<>(
            new JsFunction.Config(
                "var o = message.payload.byId, n = 0; for (var k in o) { n += o[k].v.length; }"
                    + " return {payload: {n: n}};",
                null,
                null,
                10_000));
    node.start(host);
    node.onMessage(TestMessage.of("{\"byId\":{}}"), host);
    long before = heapAfterCollection();
    String filler = "x".repeat(Math.max(1, chars / keys - 30));
    for (int i = 0; i < messages; i++) {
      StringBuilder b = new StringBuilder("{\"byId\":{");
      for (int j = 0; j < keys; j++) {
        if (j > 0) {
          b.append(',');
        }
        b.append("\"id-").append(i).append('-').append(j).append("\":{\"v\":\"").append(filler).append("\"}");
      }
      node.onMessage(TestMessage.of(b.append("}}").toString()), host);
      if ((i + 1) % 10 == 0) {
        System.out.println("after " + (i + 1) + ": kept " + Math.max(0, (heapAfterCollection() - before) >> 20));
      }
    }
    node.stop(host);
    System.out.println("finished");
    System.exit(0);
  }

  private static long heapAfterCollection() throws InterruptedException {
    long least = Long.MAX_VALUE;
    for (int i = 0; i < 3; i++) {
      System.gc();
      Thread.sleep(50);
      least = Math.min(least, ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
    }
    return least;
  }
}
