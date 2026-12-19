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
import tools.jackson.databind.node.ObjectNode;

/**
 * Run in a JVM of its own with the smallest server's heap and collector by {@link
 * JsFunctionSmallHeapTest}, on the smallest server's shares. It prints the collector ({@code
 * collector: <names>}), then one line for each message: {@code result: <what>} or {@code refused:
 * <words>}.
 *
 * <p>{@code <text|ascii|json> <MiB> [n]}: {@code n} JS Functions (default 1), each given at once a
 * message whose {@code payload.text} is that size in UTF-8: lines ({@code text}: one character
 * outside Latin-1 a line, so Java holds it at 2 bytes a character; {@code ascii}: plain ASCII), or
 * ({@code json}) a list of small records {@code [{"i":1,"v":"ab"},…]}. The script sets {@code
 * payload.n} to the text's (or list's) length and returns the message.
 *
 * <p>{@code workers <MiB> <n>}: one JS Function with {@code n} workers, given {@code n} messages at
 * once, each a text of that size with a character outside Latin-1 a line.
 *
 * <p>{@code workers-json <MiB> <n>}: one JS Function with {@code n} workers, given {@code n} small
 * messages at once; each script builds a tree of records about that size as JSON (4 MiB: about
 * 50,000 objects) and returns it.
 *
 * <p>{@code workers-vars <MB> <n>}: one JS Function with {@code n} workers, in a namespace whose
 * variables take that size (8 texts; 1 MB is a namespace at its bound), given {@code n} small
 * messages at once; every script reads all of {@code vars} and returns their length.
 *
 * <p>{@code built <MiB>}: a small message, and a script that builds a text of that size with a
 * character outside Latin-1 in it and returns it in the message. {@code built-json <MiB>}: the
 * same, but the script builds a list of small records ({@code {"i":1,"v":"ab"}}) about that size as
 * JSON. {@code objects <MiB>}: a small message, and a script that builds that many MiB of objects
 * with a text of 2 KiB each ({@code {payload: {n, pad}}}, 512 a MiB) and returns the list of them.
 *
 * <p>{@code reverse <MiB> [n]}: {@code n} JS Functions (default 1), each given at once a message
 * whose {@code payload.big} is a plain text of that size, and a script that splits it into its
 * characters, reverses them and joins them again, and answers with that text in {@code
 * payload.text}: a list of a million small strings built from a message of one megabyte.
 */
public final class JsFunctionSmallHeapMain {
  private JsFunctionSmallHeapMain() {}

  static final String CODE = "message.payload.n = message.payload.text.length; return message;";

  /** Builds {@code payload.size} characters, one outside Latin-1 in every 32. */
  static final String BUILD =
      "const line = 'line \u20ac some text 0123456789 abcdef\\n'.slice(0, 32);"
          + " message.payload.text = line.repeat(Math.floor(message.payload.size / 32));"
          + " return message;";

  /** Builds {@code payload.size / 2048} objects with a text of 2 KiB each, and returns them. */
  static final String OBJECTS =
      "var out = []; for (var i = 0; i < Math.floor(message.payload.size / 2048); i++)"
          + " out.push({payload: {n: i, pad: 'x'.repeat(2048)}}); return out;";

  /** Builds a list of small records about {@code payload.size} characters long as JSON. */
  static final String BUILD_JSON =
      "message.payload.text = Array.from({length: Math.floor(message.payload.size / 16)},"
          + " (_, i) => ({i: i % 100000, v: 'ab'})); return message;";

  /**
   * Builds a list of records of about 80 characters each ({@code {"i":1,"v":"xx…"}}), about {@code
   * payload.size} characters long as JSON: 4 MiB is about 50,000 objects.
   */
  static final String BUILD_TREE =
      "message.payload.tree = Array.from({length: Math.floor(message.payload.size / 80)},"
          + " (_, i) => ({i: i, v: 'x'.repeat(60)})); return message;";

  /**
   * Builds a list of one string a character from {@code payload.big}, and answers it joined
   * reversed as {@code payload.text}.
   */
  static final String REVERSE =
      "const c = message.payload.big.split('').reverse().join('');"
          + " message.payload.text = c; delete message.payload.big; return message;";

  /** Reads every namespace variable and counts their characters. */
  static final String READ_VARS =
      "var n = 0; var v = vars; for (var k in v) n += v[k].length;"
          + " message.payload.n = n; return message;";

  public static void main(String[] args) throws Exception {
    ForkedWait.shorten();
    // the image's collector at this heap, or the one a server is given with MODCRON_GC (G1 at 128 MB
    // is a valid setting): JsFunctionSmallHeapTest forks with ServerJvm.collectorFor(heap, gc)
    if (System.getProperty("js.small-heap.gc") == null) ServerJvm.requireImageCollector();
    List<String> gcs = new ArrayList<>();
    for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) gcs.add(b.getName());
    System.out.println("collector: " + String.join(", ", gcs));
    String mode = args[0];
    if (!List.of(
            "text",
            "ascii",
            "json",
            "workers",
            "built",
            "built-json",
            "objects",
            "reverse",
            "workers-json",
            "workers-vars")
        .contains(mode)) {
      throw new IllegalArgumentException(mode);
    }
    double mib = Double.parseDouble(args[1]);
    int n = args.length > 2 ? Integer.parseInt(args[2]) : 1;
    Map<String, Object> config =
        Map.of(
            "code",
            switch (mode) {
              case "built" -> BUILD;
              case "built-json" -> BUILD_JSON;
              case "workers-json" -> BUILD_TREE;
              case "workers-vars" -> READ_VARS;
              case "objects" -> OBJECTS;
              case "reverse" -> REVERSE;
              default -> CODE;
            },
            "timeoutMillis",
            JsTestLimits.GENEROUS_MILLIS);
    try {
      int size = (int) (mib * Sizes.MIB);
      if (mode.startsWith("built") || mode.equals("objects")) {
        var payload = Json.MAPPER.createObjectNode().put("size", size);
        TransformSmallHeapMain.many(
            JsFunction.class, config, 1, h -> h.send(h.message("{}").withPayload(payload)));
        return;
      }
      if (mode.equals("reverse")) {
        var payload = Json.MAPPER.createObjectNode().put("big", "x".repeat(size));
        TransformSmallHeapMain.many(
            JsFunction.class, config, n, h -> h.send(h.message("{}").withPayload(payload)));
        return;
      }
      if (mode.equals("workers-json")) {
        workers(config, Json.MAPPER.createObjectNode().put("size", size), n);
        return;
      }
      if (mode.equals("workers-vars")) {
        workersReadingVars(config, size, n);
        return;
      }
      if (mode.equals("workers")) {
        var payload = Json.MAPPER.createObjectNode();
        payload.put("text", TransformSmallHeapMain.lines(size, false));
        workers(config, payload, n);
        return;
      }
      var payload = Json.MAPPER.createObjectNode();
      if (mode.equals("json")) payload.set("text", Json.MAPPER.readTree(TransformSmallHeapMain.json(size)));
      else payload.put("text", TransformSmallHeapMain.lines(size, mode.equals("ascii")));
      TransformSmallHeapMain.many(
          JsFunction.class, config, n, h -> h.send(h.message("{}").withPayload(payload)));
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  /**
   * One node with {@code n} workers in a namespace whose 8 variables take {@code size} characters,
   * given {@code n} small messages at once; prints what came of each.
   */
  static void workersReadingVars(Map<String, Object> config, int size, int n) throws Exception {
    NodeHarness.Builder b =
        NodeHarness.of(JsFunction.class).config(config).workers(n).smallestServer();
    // just under the namespace bound (1 MB counts names and quotes too)
    for (int i = 0; i < 8; i++) b.variable("v" + i, "x".repeat(size / 8 - 64));
    try (NodeHarness h = b.start()) {
      collect(h, n, Json.MAPPER.createObjectNode().put("i", 1));
    }
  }

  /**
   * What an error message says: "refused: " and its words. The server's own refusal of a result no
   * inbox could hold has one of two shapes: its payload swapped for a note that it was not kept
   * (payloadNotKept) when the refusal is for memory, or the node's input as it was when the room
   * was not what was short; either way its words begin "Nothing of this result was delivered". It
   * is said by that, not by the rest of its words. (The input riding on to the error target is
   * itself subject to room there.)
   */
  static String refused(Message err) {
    boolean server =
        err.payload() != null && err.payload().has("payloadNotKept")
            || err.error().what().startsWith("Nothing of this result was delivered");
    return (server ? "refused (the server's refusal of the result): " : "refused: ") + err.error().what();
  }

  /** Sends {@code count} messages at once and prints what came of each, within 120 s. */
  static void collect(NodeHarness h, int count, ObjectNode payload) throws Exception {
    List<String> said = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      try {
        h.send(h.message("{}").withPayload(payload));
      } catch (RuntimeException e) {
        said.add("refused: " + e.getMessage());
      }
    }
    for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
        said.size() < count && System.nanoTime() < end; ) {
      Message m = h.poll("out", Duration.ofMillis(50));
      if (m != null) said.add("result: " + TransformSmallHeapMain.what(m));
      Message err = h.poll("error", Duration.ofMillis(50));
      if (err != null) said.add(refused(err));
    }
    while (said.size() < count)
      said.add("refused: nothing came out within 120 s; the node log: " + h.log());
    said.forEach(System.out::println);
  }

  /** One node with {@code n} workers, given {@code n} messages at once; prints what came of each. */
  static void workers(Map<String, Object> config, ObjectNode payload, int n) throws Exception {
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class).config(config).workers(n).smallestServer().start()) {
      List<String> said = new ArrayList<>();
      for (int i = 0; i < n; i++) {
        try {
          h.send(h.message("{}").withPayload(payload));
        } catch (RuntimeException e) {
          said.add("refused: " + e.getMessage());
        }
      }
      for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
          said.size() < n && System.nanoTime() < end; ) {
        Message m = h.poll("out", Duration.ofMillis(50));
        if (m != null) said.add("result: " + TransformSmallHeapMain.what(m));
        Message err = h.poll("error", Duration.ofMillis(50));
        if (err != null) said.add(refused(err));
      }
      while (said.size() < n) said.add("refused: nothing came out within 120 s; the node log: " + h.log());
      said.forEach(System.out::println);
    }
  }
}
