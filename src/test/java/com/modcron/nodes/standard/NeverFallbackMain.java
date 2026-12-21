// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeMemory;

/**
 * Run in a JVM of 512 MB by {@link NeverFallbackSmallHeapTest}: 16 MB of small records (its value
 * counts more than the whole heap) sent to HTTP In, HTTP Stream In or WebSocket In whose memory
 * refuses in the words of "not now". A second argument names another shape ({@link
 * TriggerJsonSmallHeapMain#json}, e.g. {@code vt-records}). Says {@code answered <status>
 * <Retry-After or none>} or {@code closed <code> <reason>}.
 */
public final class NeverFallbackMain {
  private NeverFallbackMain() {}

  public static void main(String[] args) {
    String text = TriggerJsonSmallHeapMain.json(args.length > 1 ? args[1] : "records", 16L << 20);
    NodeMemory memory = JsonNeverStatusTest.refusing(JsonNeverStatusTest.NOT_NOW_WORDS);
    switch (args[0]) {
      case "http-in", "http-stream-in" -> {
        var reply = JsonNeverStatusTest.post(args[0], memory, text);
        System.out.println(
            "answered "
                + reply.answer.status()
                + " "
                + reply.answer.headers().getOrDefault("Retry-After", "none"));
      }
      default -> {
        var client = JsonNeverStatusTest.message(memory, text);
        System.out.println("closed " + client.closeCode + " " + client.closeReason);
      }
    }
    System.exit(0);
  }
}
