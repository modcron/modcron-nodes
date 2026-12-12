// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.HeapShares;
import com.modcron.node.Message;
import com.modcron.node.store.Store;
import com.modcron.node.store.StoreRefused;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.ServerJvm;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.node.JsonNodeFactory;

/**
 * Run in a JVM of its own with the smallest server's heap and collector by {@link
 * JsStoresSmallHeapTest}, on the smallest server's shares. It prints the collector ({@code
 * collector: <names>}), {@code filled: <n> records} for each store, then one line for each node:
 * {@code result: <payload JSON>} or {@code refused: <words>}.
 *
 * <p>{@code <mode> <n>}: {@code n} JS Functions at once, each on an engine of its own with a store
 * filled until it is full at its default limit on the smallest server (no store's limit is
 * raised), each given a large message ({@link #MESSAGE_MIB}
 * MiB of text, which the script does not use), and a script that reads its store:
 *
 * <ul>
 *   <li>{@code find}: small objects (10,000, or as many as fit), one find at its limit of 10,000;
 *   <li>{@code find-large}: the largest values a store takes, one find of them all;
 *   <li>{@code finds}: as find-large, 200 finds kept;
 *   <li>{@code finds-catch}: as finds, catching what is thrown and saying its name and words;
 *   <li>{@code get}: as find-large, 2,000 reads of one value kept;
 *   <li>{@code get-catch}: as get, catching what is thrown and saying its name and words;
 *   <li>{@code update}: as find-large, one value rewritten 2,000 times through update.
 * </ul>
 */
public final class JsStoresSmallHeapMain {
  private JsStoresSmallHeapMain() {}

  /**
   * What one store may hold on the smallest server by default: half the stores' share as the
   * server works it out for 128 MB once a store exists; the small objects are sized from it.
   */
  static final int STORE_BYTES =
      (int) (HeapShares.of(128L << 20, 1, 1, 0, true, Map.of()).bytes(HeapShares.Share.STORES) / 2);

  /** The text the message carries beside what the script reads. */
  static final int MESSAGE_MIB = 4;

  static final String FIND =
      "const all = store('big').find({limit: 10000});"
          + " return {payload: {found: all.length, cut: all.cut}};";

  static final String FINDS =
      "const s = store('big'), kept = [];"
          + " for (let i = 0; i < 200; i++) kept.push(s.find({limit: 10000}));"
          + " return {payload: {finds: kept.length}};";

  static final String GET =
      "const s = store('big'), kept = [];"
          + " for (let i = 0; i < 2000; i++) kept.push(s.get('r0'));"
          + " return {payload: {reads: kept.length}};";

  static final String UPDATE =
      "const s = store('big');"
          + " for (let i = 0; i < 2000; i++) s.update('r0', function(v){ return v; });"
          + " return {payload: {updates: 2000}};";

  /** Keeps reads of {@code read} until one throws; says its name and words. */
  static String catching(String read) {
    return "const s = store('big'), kept = [];"
        + " try { for (let i = 0; i < 2000; i++) kept.push(" + read + "); }"
        + " catch (e) { const n = kept.length; kept.length = 0;"
        + "   return {payload: {name: e.name, isError: e instanceof Error, message: e.message,"
        + "   before: n}}; }"
        + " return {payload: {threw: false}};";
  }

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    List<String> gcs = new ArrayList<>();
    for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) gcs.add(b.getName());
    System.out.println("collector: " + String.join(", ", gcs));
    String mode = args[0];
    String code =
        switch (mode) {
          case "find", "find-large" -> FIND;
          case "finds" -> FINDS;
          case "finds-catch" -> catching("s.find({limit: 10000})");
          case "get" -> GET;
          case "get-catch" -> catching("s.get('r0')");
          case "update" -> UPDATE;
          default -> throw new IllegalArgumentException(mode);
        };
    int n = Integer.parseInt(args[1]);
    Map<String, Object> config =
        Map.of("code", code, "stores", List.of("big"), "timeoutMillis", JsTestLimits.GENEROUS_MILLIS);
    List<NodeHarness> hs = new ArrayList<>();
    try {
      for (int i = 0; i < n; i++) {
        NodeHarness h = NodeHarness.of(JsFunction.class).config(config).smallestServer().start();
        hs.add(h);
        System.out.println("filled: " + fill(h, mode.equals("find")) + " records");
      }
      var payload = Json.MAPPER.createObjectNode();
      payload.put("text", TransformSmallHeapMain.lines((int) (MESSAGE_MIB * Sizes.MIB), true));
      List<String> said = new ArrayList<>();
      List<Thread> ts = new ArrayList<>();
      for (NodeHarness h : hs) {
        Thread t =
            new Thread(
                () -> {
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
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    } finally {
      for (NodeHarness h : hs) h.close();
    }
  }

  static String answer(NodeHarness h, tools.jackson.databind.node.ObjectNode payload) {
    try {
      h.send(h.message("{}").withPayload(payload));
    } catch (RuntimeException e) {
      return "refused: " + e.getMessage();
    }
    for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos(); System.nanoTime() < end; ) {
      Message m = h.poll("out", Duration.ofMillis(50));
      if (m != null) {
        String p = m.payload().toString();
        return "result: " + (p.length() > 400 ? p.substring(0, 400) + "…" : p);
      }
      Message err = h.poll("error", Duration.ofMillis(50));
      if (err != null) return "refused: " + err.error().what();
    }
    return "refused: nothing came out within 120 s; the node log: " + h.log();
  }

  /**
   * Fills the node's store until it is full, at its own default limit on the smallest server: up to
   * 10,000 small objects (about {@link #STORE_BYTES} of JSON in all), or the largest values a store
   * takes.
   */
  static int fill(NodeHarness h, boolean small) {
    var f = JsonNodeFactory.instance;
    int n = small ? 10_000 : 1_000;
    int pad = small ? Math.max(1, STORE_BYTES / 10_000 - 64) : Store.MAX_VALUE_BYTES - 16;
    int i = 0;
    try {
      Store s = h.store("big");
      for (; i < n; i++) {
        s.put(
            "r" + i,
            small
                ? f.objectNode().put("i", i).put("status", "open").put("note", "x".repeat(pad))
                : f.stringNode("x".repeat(pad)));
      }
    } catch (StoreRefused e) {
      if (e.reason() != StoreRefused.Reason.FULL) throw new IllegalStateException(e);
    }
    return i;
  }
}
