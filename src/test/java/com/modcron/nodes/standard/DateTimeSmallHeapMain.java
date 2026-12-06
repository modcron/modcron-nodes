// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.testing.NodeHarness;
import java.util.Map;

/** Run in a JVM of its own with a small heap by {@link DateTimeSmallHeapTest}: the node at its defaults. */
public final class DateTimeSmallHeapMain {
  private DateTimeSmallHeapMain() {}

  public static void main(String[] args) {
    // an argument is the server's time zone for the harness; the JVM's own is set by the caller
    var b = NodeHarness.of(DateTime.class).config(Map.of("operation", "parse", "value", "payload.when"));
    if (args.length > 0) b = b.timeZone(args[0]);
    try (NodeHarness h = b.start()) {
      h.send("{\"when\": \"2026-06-15T14:30:00\"}");
      System.out.println("result " + h.next("out").payload().get("date").asString());
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }
}
