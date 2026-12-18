// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.HttpReply;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run in a JVM of its own with a small heap by {@link CallerKeysSmallHeapTest}: HTTP In with
 * Callers need a key, on the real engine, sent bodies at the largest a listener for flows takes at
 * 128 MB (8 MiB): two at once from callers it does not know, then one from a caller it knows. Says
 * one line per request: {@code answered <status>}, {@code out <n>} for the messages that went into
 * the flow, {@code failed <why>} or {@code out of memory}.
 */
public final class CallerKeysSmallHeapMain {
  private CallerKeysSmallHeapMain() {}

  /** The body limit of a listener for flows on a 128 MB heap. */
  static final int BODY_LIMIT = HttpInReplySmallHeapMain.BODY_LIMIT;

  public static void main(String[] args) throws Exception {
    try (NodeHarness h =
        NodeHarness.of(HttpIn.class)
            .config(
                Map.of(
                    "path", "/orders",
                    "method", "POST",
                    "reply", "accepted",
                    "callersNeedKey", true,
                    "keyStore", "callers"))
            .start()) {
      h.store("callers").put("k-shop-1", JsonMapper.builder().build().readTree("{\"name\":\"Shop\"}"));
      List<String> said = java.util.Collections.synchronizedList(new ArrayList<>());
      Thread[] threads = new Thread[2];
      for (int i = 0; i < 2; i++) {
        String key = "k-nobody-" + i;
        threads[i] = Thread.ofPlatform().start(() -> said.add(one(h, key)));
      }
      for (Thread t : threads) t.join();
      said.add("out " + (h.poll("out", Duration.ofMillis(500)) == null ? 0 : 1));
      said.add(one(h, "k-shop-1"));
      said.add("out " + (h.next("out", Duration.ofSeconds(30)) == null ? 0 : 1));
      said.forEach(System.out::println);
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
    System.exit(0);
  }

  static String one(NodeHarness h, String key) {
    try {
      HttpReply r =
          h.http(
              "POST",
              "/orders",
              Map.of("x-api-key", key, "Content-Type", "application/octet-stream"),
              new byte[BODY_LIMIT],
              Duration.ofSeconds(60));
      return "answered " + r.status();
    } catch (OutOfMemoryError e) {
      return "out of memory";
    } catch (Exception e) {
      return "failed " + e;
    }
  }
}
