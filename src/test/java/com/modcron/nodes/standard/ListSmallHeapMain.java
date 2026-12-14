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
 * {@code records} records, and for Compare Lists one at {@code payload.b} that shares half of A's
 * keys, every other record differing in one field; summarize groups by g (three groups),
 * summarize-every by i (a group for every record).
 */
public final class ListSmallHeapMain {
  private ListSmallHeapMain() {}

  public static void main(String[] args) throws Exception {
    ForkedWait.shorten();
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
      if (twoLists(mode)) {
        ArrayNode b = records(records, records / 2);
        // every other record of B differs from A's in one field
        for (int i = 0; i < b.size(); i += 2) ((ObjectNode) b.get(i)).put("w", 1);
        payload.set("b", b);
      }
      many(type(mode), config(mode), n, payload);
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  /** Whether the mode's node reads two lists (Compare Lists, Combine Lists). */
  static boolean twoLists(String mode) {
    return mode.startsWith("compare") || mode.startsWith("combine");
  }

  static Class<?> type(String mode) {
    if (mode.startsWith("compare")) return CompareLists.class;
    return mode.startsWith("combine") ? CombineLists.class : ListNode.class;
  }

  static Map<String, Object> config(String mode) {
    return switch (mode) {
      case "compare" -> Map.of("listA", "payload.a", "listB", "payload.b", "keyField", "i");
      case "compare-two-keys" ->
          Map.of("listA", "payload.a", "listB", "payload.b", "keyField", "i", "keyField2", "v");
      case "combine-append" -> Map.of("mode", "append");
      case "combine-position" -> Map.of("mode", "by-position");
      case "combine-key" -> Map.of("mode", "by-key", "keyField", "i", "keep", "everything");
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
              String r = answer(h, outputs(type), payload);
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

  static String answer(NodeHarness h, List<String> outputs, JsonNode payload) {
    try {
      h.send(h.message("{}").withPayload(payload));
    } catch (OutOfMemoryError e) {
      throw e;
    } catch (RuntimeException e) {
      return "refused: " + e.getMessage();
    }
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        System.nanoTime() < end; ) {
      List<String> sent = new ArrayList<>();
      for (String o : outputs) {
        Message m = h.poll(o, Duration.ofMillis(20));
        if (m != null) sent.add((o.equals("out") ? "" : o + ": ") + what(m.payload()));
      }
      if (!sent.isEmpty()) {
        // the outputs of one result are delivered together
        for (String o : outputs) {
          Message m = h.poll(o, Duration.ofMillis(20));
          if (m != null) sent.add(o + ": " + what(m.payload()));
        }
        return "result: " + String.join("; ", sent);
      }
      Message err = h.poll("error", Duration.ofMillis(50));
      if (err != null) return "refused: " + err.error().what();
    }
    return "refused: nothing came out within 90 s; the node log: " + h.log();
  }

  /** The outputs of a node type, as it declares them. */
  static List<String> outputs(Class<?> type) {
    return List.of(type.getAnnotation(com.modcron.node.NodeType.class).outputs());
  }

  static String what(JsonNode p) {
    if (p.isArray()) return "list of " + p.size();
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
