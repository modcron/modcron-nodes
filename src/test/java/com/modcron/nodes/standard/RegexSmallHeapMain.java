// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run in a JVM of its own with a small heap by {@link RegexSmallHeapTest}, on the smallest server's
 * shares, with the node's default settings (only the operation and the pattern are given). For each
 * message it prints {@code result: <what it is>} or {@code refused: <words>} on a line of its own;
 * a mode that sends two messages prints one line for each.
 */
public final class RegexSmallHeapMain {
  private RegexSmallHeapMain() {}

  static final JsonMapper JSON = JsonMapper.builder().build();

  /** The most text the default takes, in characters of one byte. */
  static final int LIMIT = Regex.DEFAULT_MAX_KIB * 1024;

  public static void main(String[] args) throws Exception {
    String mode = args[0];
    try {
      switch (mode) {
        // the classic of the brief, at 128 MB: stopped at the time limit, and the next message runs
        case "catastrophic" -> catastrophic("a".repeat(40) + "!");
        case "catastrophic-largest" -> catastrophic("a".repeat(LIMIT - 1) + "!");
        case "test-largest" -> one(cfg("test", "^a+$"), "a".repeat(LIMIT));
        case "extract-all" -> one(cfg("extract", "\\w+", "matches", "all", "take", "groups"), words(9_000));
        case "extract-too-many" -> one(cfg("extract", "\\w", "matches", "all"), "a".repeat(LIMIT));
        case "replace-largest" -> one(cfg("replace", "a", "replacement", "b", "matches", "all"), "a".repeat(LIMIT));
        case "replace-grows" -> one(cfg("replace", "a", "replacement", "bb", "matches", "all"), "a".repeat(LIMIT));
        case "replace-two-byte" -> one(cfg("replace", "\u00E9", "replacement", "e", "matches", "all"), "\u00E9".repeat(LIMIT / 2));
        case "split-all" -> one(cfg("split", ","), "x,".repeat(4_900));
        case "split-too-many" -> one(cfg("split", ","), ",".repeat(LIMIT));
        case "replace-two" -> two(unhurried(cfg("replace", "a", "replacement", "b", "matches", "all")), "a".repeat(LIMIT));
        case "extract-two" -> two(unhurried(cfg("extract", "\\w+", "matches", "all")), words(9_000));
        default -> throw new IllegalArgumentException(mode);
      }
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  static Map<String, Object> cfg(String operation, String pattern, Object... kv) {
    Map<String, Object> m = new HashMap<>();
    m.put("operation", operation);
    m.put("pattern", pattern);
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  /** For cases about memory: on a busy machine the default time limit can be passed. */
  static Map<String, Object> unhurried(Map<String, Object> config) {
    config.put("timeLimitMillis", 30_000);
    return config;
  }

  static String words(int n) {
    StringBuilder b = new StringBuilder();
    for (int i = 0; i < n; i++) b.append("word").append(i).append(' ');
    return b.toString();
  }

  static NodeHarness node(Map<String, Object> config) {
    return NodeHarness.of(Regex.class).config(config).smallestServer().start();
  }

  static void one(Map<String, Object> config, String text) {
    try (NodeHarness h = node(config)) {
      System.out.println(answer(h, text));
    }
  }

  /** Two nodes, each given the text at the same moment. */
  static void two(Map<String, Object> config, String text) throws Exception {
    try (NodeHarness a = node(config);
        NodeHarness b = node(config)) {
      List<String> said = new ArrayList<>();
      NodeHarness[] hs = {a, b};
      Thread[] t = new Thread[2];
      for (int i = 0; i < 2; i++) {
        NodeHarness h = hs[i];
        t[i] = new Thread(() -> {
          String r = answer(h, text);
          synchronized (said) { said.add(r); }
        });
        t[i].start();
      }
      for (Thread x : t) x.join();
      said.forEach(System.out::println);
    }
  }

  /** The catastrophic pattern, then a text that matches at once on the same node. */
  static void catastrophic(String text) {
    try (NodeHarness h = node(cfg("test", "((a+)+)+$"))) {
      long began = System.nanoTime();
      System.out.println(answer(h, text));
      System.out.println("seconds " + Duration.ofNanos(System.nanoTime() - began).toSeconds());
      System.out.println(answer(h, "aaa"));
    }
  }

  static String answer(NodeHarness h, String text) {
    h.send(JSON.valueToTree(text), Set.of(), null);
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
      for (String o : h.outputNames().stream().filter(n -> !n.equals("error")).toList()) {
        Message m = h.poll(o, Duration.ofMillis(50));
        if (m != null) return "result: " + o + " " + size(m);
      }
      Message err = h.poll("error", Duration.ofMillis(50));
      if (err != null) return "refused: " + err.error().what();
    }
    return "refused: nothing came out within 90 s";
  }

  static String size(Message m) {
    return m.payload().isArray() ? "list of " + m.payload().size() : "text of " + m.payload().asString().length();
  }
}
