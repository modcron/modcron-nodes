// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.lang.management.ManagementFactory;

/**
 * Run by {@link JsKeptKeysSmallHeapTest} in a JVM of its own: one JS Function (one kept realm) whose
 * script reads a property of the message. One message of {@code args[0]} characters, then {@code
 * args[1]} small ones with the same property. The engine remembers every property name it has
 * seen; if that name kept the whole text of the message it first came in, the large message would
 * stay on the heap after it was handled. Prints {@code kept <MiB>}: the heap after a collection,
 * less the heap after a collection before the large message, and {@code result <handled> handled,
 * <errors> errors}.
 */
public final class JsKeptKeysSmallHeapMain {
  public static void main(String[] args) throws Exception {
    int chars = Integer.parseInt(args[0]);
    int small = Integer.parseInt(args[1]);
    var node = new JsFunction();
    var host =
        new TestHost<>(
            new JsFunction.Config(
                "return {payload: {n: (message.payload.label || '').length}};", null, null, 10_000));
    node.start(host);
    int handled = 0;
    int errors = 0;
    String first = "";
    // a realm, the code compiled and run once on a small message without the property
    node.onMessage(TestMessage.of("{\"warm\":\"w\"}"), host);
    long before = heapAfterCollection();
    for (int i = 0; i <= small; i++) {
      String label = i == 0 ? "x".repeat(chars) : "small " + i;
      try {
        node.onMessage(TestMessage.of("{\"label\":\"" + label + "\"}"), host);
        handled++;
      } catch (com.modcron.node.NodeError e) {
        if (errors++ == 0) {
          first = e.getMessage();
        }
      }
    }
    long after = heapAfterCollection();
    System.out.println("kept " + Math.max(0, (after - before) >> 20));
    node.stop(host);
    System.out.println("result " + handled + " handled, " + errors + " errors: " + first);
    System.exit(0);
  }

  private static long heapAfterCollection() throws InterruptedException {
    long least = Long.MAX_VALUE;
    for (int i = 0; i < 3; i++) {
      System.gc();
      Thread.sleep(100);
      least = Math.min(least, ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
    }
    return least;
  }
}
