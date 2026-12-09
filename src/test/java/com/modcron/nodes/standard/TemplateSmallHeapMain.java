// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run in a JVM of its own with a small heap by {@link TemplateSmallHeapTest}, on the smallest
 * server's shares, with the node's defaults (only Text and Result are given). It prints the
 * collector the JVM runs ({@code collector: <names>}), then for each message {@code result: <what
 * it is>} or {@code refused: <words>} on a line of its own; a mode that sends two messages at once
 * prints one line for each.
 */
public final class TemplateSmallHeapMain {
  private TemplateSmallHeapMain() {}

  static final JsonMapper JSON = JsonMapper.builder().build();

  static final int LIMIT = (int) Template.MAX_BYTES;

  public static void main(String[] args) throws Exception {
    List<String> gcs = new ArrayList<>();
    for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) gcs.add(b.getName());
    System.out.println("collector: " + String.join(", ", gcs));
    String mode = args[0];
    try {
      switch (mode) {
        // a text at the limit, one-byte and two-byte characters
        case "text-two" -> two(cfg("<{{payload}}>", "Text"), JSON.valueToTree("a".repeat(LIMIT - 2)));
        case "text-two-byte-two" -> two(cfg("<{{payload}}>", "Text"), JSON.valueToTree("\u00E9".repeat(LIMIT / 2 - 1)));
        // a list of many short texts, as JSON, at the limit: the largest tree a JSON result makes
        case "json-two" -> two(cfg("{{payload.items}}", "JSON"), items(LIMIT));
        case "json-numbers-two" -> two(cfg("{{payload.items}}", "JSON"), numbers(LIMIT));
        // a value inserted many times: refused before it is built
        case "over-two" -> two(cfg("{{payload.items}}".repeat(1000), "JSON"), items(LIMIT / 100));
        default -> throw new IllegalArgumentException(mode);
      }
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  static Map<String, Object> cfg(String text, String result) {
    Map<String, Object> m = new HashMap<>();
    m.put("text", text);
    m.put("result", result);
    return m;
  }

  /** {"items": ["i1","i2",...]} whose list, as JSON, is at most {@code bytes} long. */
  static JsonNode items(int bytes) {
    var list = JSON.createArrayNode();
    long size = 2;
    for (int i = 0; ; i++) {
      String s = "i" + i;
      long more = s.length() + 2 + (i == 0 ? 0 : 1);
      if (size + more > bytes) break;
      list.add(s);
      size += more;
    }
    return JSON.createObjectNode().set("items", list);
  }

  /** {"items": [0,1,2,...]} whose list, as JSON, is at most {@code bytes} long. */
  static JsonNode numbers(int bytes) {
    var list = JSON.createArrayNode();
    long size = 2;
    for (int i = 0; ; i++) {
      long more = String.valueOf(i).length() + (i == 0 ? 0 : 1);
      if (size + more > bytes) break;
      list.add(i);
      size += more;
    }
    return JSON.createObjectNode().set("items", list);
  }

  static NodeHarness node(Map<String, Object> config) {
    return NodeHarness.of(Template.class).config(config).smallestServer().start();
  }

  /** Two nodes, each given the payload at the same moment. */
  static void two(Map<String, Object> config, JsonNode payload) throws Exception {
    try (NodeHarness a = node(config);
        NodeHarness b = node(config)) {
      List<String> said = new ArrayList<>();
      NodeHarness[] hs = {a, b};
      Thread[] t = new Thread[2];
      for (int i = 0; i < 2; i++) {
        NodeHarness h = hs[i];
        t[i] = new Thread(() -> {
          String r = answer(h, payload);
          synchronized (said) { said.add(r); }
        });
        t[i].start();
      }
      for (Thread x : t) x.join();
      said.forEach(System.out::println);
    }
  }

  static String answer(NodeHarness h, JsonNode payload) {
    h.send(payload, Set.of(), null);
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
      Message m = h.poll("out", Duration.ofMillis(50));
      if (m != null) return "result: " + size(m.payload());
      Message err = h.poll("error", Duration.ofMillis(50));
      if (err != null) return "refused: " + err.error().what();
    }
    return "refused: nothing came out within 90 s";
  }

  static String size(JsonNode p) {
    return p.isArray() ? "list of " + p.size() : "text of " + p.asString().length();
  }
}
