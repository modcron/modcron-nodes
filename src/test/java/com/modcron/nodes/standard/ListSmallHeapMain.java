// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.ServerJvm;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Run in a JVM of its own with the smallest server's heap and collector by {@link
 * ListSmallHeapTest}, on the smallest server's shares. It prints the collector ({@code collector:
 * <names>}), then one line for each message: {@code result: <what>} or {@code refused: <words>}.
 *
 * <p>{@code <mode> <records> [n]}: {@code n} nodes (default 2) given the same message at once. The
 * message holds a list of small records ({@code {"i":1,"v":"ab3","g":1}}) at {@code payload.a}, of
 * {@code records} records; summarize groups by g (three groups), summarize-every by i (a group for
 * every record).
 */
public final class ListSmallHeapMain {
  private ListSmallHeapMain() {}

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    List<String> gcs = new ArrayList<>();
    for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans())
      gcs.add(b.getName());
    System.out.println("collector: " + String.join(", ", gcs));
    String mode = args[0];
    int records = Integer.parseInt(args[1]);
    int n = args.length > 2 ? Integer.parseInt(args[2]) : 2;
    try {
      ObjectNode payload = Json.MAPPER.createObjectNode();
      payload.set("a", records(records, 0));
      if (twoLists(mode)) payload.set("b", records(records, records / 2));
      many(type(mode), config(mode), n, payload);
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  /** Whether the mode's node reads two lists (Compare Lists, Combine Lists). */
  static boolean twoLists(String mode) {
    return false;
  }

  static Class<?> type(String mode) {
    return ListNode.class;
  }

  static Map<String, Object> config(String mode) {
    return switch (mode) {
      case "sort" ->
          Map.of(
              "operation",
              "sort",
              "list",
              "payload.a",
              "field",
              "v",
              "thenBy",
              "i",
              "order",
              "descending");
      case "limit" ->
          Map.of(
              "operation",
              "limit",
              "list",
              "payload.a",
              "count",
              Integer.MAX_VALUE,
              "keep",
              "last");
      case "remove-duplicates" -> Map.of("operation", "remove-duplicates", "list", "payload.a");
      case "remove-duplicates-fields" ->
          Map.of(
              "operation",
              "remove-duplicates",
              "list",
              "payload.a",
              "compare",
              "chosen-fields",
              "fields",
              List.of("i", "v"));
      case "aggregate" ->
          Map.of("operation", "aggregate", "list", "payload.a", "fields", List.of("i", "v", "g"));
      case "summarize", "summarize-every" ->
          Map.of(
              "operation",
              "summarize",
              "list",
              "payload.a",
              "groupBy",
              mode.equals("summarize") ? "g" : "i",
              "summaries",
              List.of(
                  Map.of("field", "v", "operation", "count-unique"),
                  Map.of("field", "g", "operation", "sum"),
                  Map.of("field", "v", "operation", "concatenate")));
      default -> throw new IllegalArgumentException(mode);
    };
  }

  /** {@code count} records, numbered from {@code from}. */
  static ArrayNode records(int count, int from) {
    ArrayNode list = Json.MAPPER.createArrayNode();
    for (int k = from; k < from + count; k++)
      list.add(Json.MAPPER.createObjectNode().put("i", k).put("v", "ab" + (k % 7)).put("g", k % 3));
    return list;
  }

  /** {@code n} nodes, each given the message at the same moment; prints what each did. */
  static void many(Class<?> type, Map<String, ?> config, int n, JsonNode payload) throws Exception {
    List<NodeHarness> hs = new ArrayList<>();
    try {
      for (int i = 0; i < n; i++)
        hs.add(NodeHarness.of(type).config(config).smallestServer().start());
      List<String> said = new ArrayList<>();
      List<Thread> ts = new ArrayList<>();
      for (NodeHarness h : hs) {
        Thread t =
            new Thread(() -> {
              String r = answer(h, payload);
              synchronized (said) {
                said.add(r);
              }
            });
        t.start();
        ts.add(t);
      }
      for (Thread t : ts) t.join();
      said.forEach(System.out::println);
    } finally {
      for (NodeHarness h : hs) h.close();
    }
  }

  static String answer(NodeHarness h, JsonNode payload) {
    try {
      h.send(h.message("{}").withPayload(payload));
    } catch (OutOfMemoryError e) {
      throw e;
    } catch (RuntimeException e) {
      return "refused: " + e.getMessage();
    }
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        System.nanoTime() < end; ) {
      Message m = h.poll("out", Duration.ofMillis(50));
      if (m != null) return "result: " + what(m.payload());
      Message err = h.poll("error", Duration.ofMillis(50));
      if (err != null) return "refused: " + err.error().what();
    }
    return "refused: nothing came out within 90 s; the node log: " + h.log();
  }

  static String what(JsonNode p) {
    StringBuilder b = new StringBuilder();
    for (var e : p.properties())
      b.append(e.getKey())
          .append(
              e.getValue().isArray()
                  ? " list of " + e.getValue().size()
                  : " " + e.getValue().getNodeType())
          .append("; ");
    return b.toString().strip();
  }
}
