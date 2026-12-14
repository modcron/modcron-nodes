// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.ServerJvm;
import com.sun.net.httpserver.HttpServer;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Random;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Run in a JVM of its own with the smallest server's heap and collector by {@link
 * TransformSmallHeapTest}, on the smallest server's shares. It prints the collector ({@code
 * collector: <names>}), then one line for each message: {@code result: <what>} or {@code refused:
 * <words>}.
 *
 * <p>{@code <mode> <MiB> [n]}: {@code n} nodes (default 1) given the same input at once. The inputs
 * are shaped as a file of that size: JSON is a list of small records ({@code [{"i":1,"v":"ab"},…]});
 * {@code text} is lines with one character outside Latin-1 each (a string of 2 bytes a character),
 * {@code ascii} the same lines in plain ASCII. HTTP Request's answer is sized in MB (10^6 bytes).
 */
public final class TransformSmallHeapMain {
  private TransformSmallHeapMain() {}

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    List<String> gcs = new ArrayList<>();
    for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) gcs.add(b.getName());
    System.out.println("collector: " + String.join(", ", gcs));
    String mode = args[0];
    double mib = Double.parseDouble(args[1]);
    int n = args.length > 2 ? Integer.parseInt(args[2]) : 1;
    int size = (int) (mib * Sizes.MIB);
    try {
      switch (mode) {
        case "json-parse" -> text(op("json-parse"), json(size), n);
        case "json-parse-texts" -> text(op("json-parse"), list(size, "\"ab\""), n);
        case "json-parse-nested" -> text(op("json-parse"), list(size, "[[1]]"), n);
        case "json-stringify" -> value(op("json-stringify"), Json.MAPPER.readTree(json(size)), n);
        case "json-stringify-text" -> value(op("json-stringify"), textList(size), n);
        case "csv-all" -> attachmentTo(Csv.class, csvAll(), csv(size), n);
        case "http-json" ->
            http(json((int) (mib * 1_000_000)), n, args.length > 3 ? Double.valueOf(args[3]) : null);
        case "http-json-nested" ->
            http(
                list((int) (mib * 1_000_000), "[[1]]"),
                n,
                args.length > 3 ? Double.valueOf(args[3]) : null);
        case "base64-encode" -> text(op("base64-encode"), lines(size, false), n);
        case "base64-encode-ascii" -> text(op("base64-encode"), lines(size, true), n);
        case "base64-decode" -> text(op("base64-decode"), base64(lines(size * 3 / 4, false)), n);
        case "text-to-attachment" -> text(op("text-to-attachment"), lines(size, false), n);
        case "text-to-attachment-ascii" -> text(op("text-to-attachment"), lines(size, true), n);
        case "attachment-to-base64" -> attachment(op("attachment-to-base64"), random(size), n);
        case "attachment-to-text" ->
            attachment(op("attachment-to-text"), lineBytes(size, false), n);
        case "attachment-to-text-ascii" ->
            attachment(op("attachment-to-text"), lineBytes(size, true), n);
        // Markdown at the limit (the size argument is ignored): the shape with the largest
        // document per character, and a mix of everything
        case "markdown-marks" -> text(op("markdown-to-html"), fill("*a* "), n);
        case "markdown-mixed" ->
            text(op("markdown-to-html"), fill("| *a* | `b` | [c](http://d) | **e** | ~~f~~ |\n"), n);
        default -> throw new IllegalArgumentException(mode);
      }
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  static Map<String, Object> op(String operation) {
    return Map.of(
        "operation", operation,
        "sourcePath", "payload.text",
        "targetPath", "payload.text",
        "attachmentName", "in.bin");
  }

  /** {@code [{"i":1,"v":"ab"},…,{"i":0,"v":"z"}]}, at most {@code bytes} long. */
  static String json(int bytes) {
    String last = "{\"i\":0,\"v\":\"z\"}]";
    StringBuilder b = new StringBuilder(bytes).append('[');
    for (int k = 1; ; k++) {
      String one = "{\"i\":" + k + ",\"v\":\"ab\"},";
      if (b.length() + one.length() + last.length() > bytes) break;
      b.append(one);
    }
    return b.append(last).toString();
  }

  /** A piece repeated to exactly Markdown's longest text. */
  static String fill(String piece) {
    return piece.repeat(Markdown.MAX_CHARS / piece.length() + 1).substring(0, Markdown.MAX_CHARS);
  }

  /** {@code [item,item,…]}, at most {@code bytes} long. */
  static String list(int bytes, String item) {
    StringBuilder b = new StringBuilder(bytes).append('[').append(item);
    while (b.length() + item.length() + 2 <= bytes) b.append(',').append(item);
    return b.append(']').toString();
  }

  /** Lines of text, at most {@code bytes} long in UTF-8. */
  static String lines(int bytes, boolean ascii) {
    String mark = ascii ? "E" : "\u20ac";
    int markBytes = mark.getBytes(StandardCharsets.UTF_8).length;
    StringBuilder b = new StringBuilder(bytes);
    long used = 0;
    for (int k = 0; ; k++) {
      String line = String.format("line %06d %s some text 0123456789%n", k % 1_000_000, mark);
      long len = line.length() - 1 + markBytes;
      if (used + len > bytes) break;
      b.append(line);
      used += len;
    }
    return b.toString();
  }

  /** The same lines as UTF-8 bytes, made without the text (so the input costs only its bytes). */
  static byte[] lineBytes(int bytes, boolean ascii) {
    byte[] out = new byte[bytes];
    int at = 0;
    for (int k = 0; ; k++) {
      byte[] line =
          String.format("line %06d %s some text 0123456789%n", k % 1_000_000, ascii ? "E" : "\u20ac")
              .getBytes(StandardCharsets.UTF_8);
      if (at + line.length > bytes) break;
      System.arraycopy(line, 0, out, at, line.length);
      at += line.length;
    }
    return java.util.Arrays.copyOf(out, at);
  }

  /** A list of texts of 64 KiB, each with a character outside Latin-1, about {@code bytes} of UTF-8. */
  static JsonNode textList(int bytes) {
    var list = Json.MAPPER.createArrayNode();
    for (int at = 0; at < bytes; at += 64 * 1024) list.add(lines(64 * 1024, false));
    return list;
  }

  static String base64(String text) {
    return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
  }

  static byte[] random(int n) {
    byte[] b = new byte[n];
    new Random(7).nextBytes(b);
    return b;
  }

  static NodeHarness node(Class<?> type, Map<String, ?> config) {
    return NodeHarness.of(type).config(config).smallestServer().start();
  }

  static void text(Map<String, Object> config, String text, int n) throws Exception {
    ObjectNode payload = Json.MAPPER.createObjectNode();
    payload.put("text", text);
    value(config, payload.get("text"), n);
  }

  static void value(Map<String, Object> config, JsonNode value, int n) throws Exception {
    ObjectNode payload = Json.MAPPER.createObjectNode();
    payload.set("text", value);
    many(Transform.class, config, n, h -> h.send(h.message("{}").withPayload(payload)));
  }

  /** CSV parse of an attachment, all rows in one message (a CSV parse that emits all rows in one message). */
  static Map<String, Object> csvAll() {
    return Map.of("direction", "parse", "inputFrom", "attachment", "emit", "all-rows", "limit", 100000);
  }

  /** A header of ten columns, then rows of ten four-letter fields, to about this many bytes. */
  static byte[] csv(int bytes) {
    StringBuilder b = new StringBuilder("c0,c1,c2,c3,c4,c5,c6,c7,c8,c9\n");
    for (int k = 0; b.length() + 50 <= bytes; k++)
      b.append(String.format("%04d,bbbb,cccc,dddd,eeee,ffff,gggg,hhhh,iiii,jjjj%n", k % 10000));
    return b.toString().getBytes(StandardCharsets.UTF_8);
  }

  static void attachmentTo(Class<?> type, Map<String, Object> config, byte[] bytes, int n)
      throws Exception {
    many(
        type,
        config,
        n,
        h -> h.send(h.message("{}").withAttachment("in.csv", "text/csv", bytes)));
  }

  static void attachment(Map<String, Object> config, byte[] bytes, int n) throws Exception {
    many(
        Transform.class,
        config,
        n,
        h -> h.send(h.message("{}").withAttachment("in.bin", "application/octet-stream", bytes)));
  }

  /** {@code n} calls at once for a JSON answer; Largest JSON answer as given, or its default. */
  static void http(String json, int n, Double largestMb) throws Exception {
    byte[] body = json.getBytes(StandardCharsets.UTF_8);
    var got = new java.util.concurrent.atomic.AtomicInteger();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/json",
        x -> {
          got.incrementAndGet();
          x.getResponseHeaders().set("Content-Type", "application/json");
          x.sendResponseHeaders(200, body.length);
          try (var out = x.getResponseBody()) {
            out.write(body);
          }
        });
    server.start();
    try {
      String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/json";
      Map<String, Object> config = new java.util.HashMap<>(Map.of("method", "GET", "url", url));
      if (largestMb != null) config.put("largestJsonMb", largestMb);
      many(HttpRequestNode.class, config, n, h -> h.send("{}"));
    } finally {
      server.stop(0);
    }
    System.out.println("requests received: " + got.get());
  }

  interface Send {
    void to(NodeHarness h);
  }

  /** {@code n} nodes, each given its message at the same moment; prints what each did. */
  static void many(Class<?> type, Map<String, ?> config, int n, Send send) throws Exception {
    List<NodeHarness> hs = new ArrayList<>();
    try {
      for (int i = 0; i < n; i++) hs.add(node(type, config));
      List<String> said = new ArrayList<>();
      List<Thread> ts = new ArrayList<>();
      for (NodeHarness h : hs) {
        Thread t =
            new Thread(
                () -> {
                  String r = answer(h, send);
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

  static String answer(NodeHarness h, Send send) {
    try {
      send.to(h);
    } catch (OutOfMemoryError e) {
      throw e;
    } catch (RuntimeException e) {
      return "refused: " + e.getMessage();
    }
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
      Message m = h.poll("out", Duration.ofMillis(50));
      if (m != null) return "result: " + what(m);
      Message err = h.poll("error", Duration.ofMillis(50));
      if (err != null) return "refused: " + err.error().what();
    }
    List<String> log = h.log();
    String refusal = log.stream().filter(l -> l.startsWith("Error: ")).findFirst().orElse(null);
    if (refusal != null) return "refused (in the node log): " + refusal.substring("Error: ".length());
    return "refused: nothing came out within 90 s; the node log: " + log;
  }

  /** {@code text of <chars>}, {@code list of <items>} or {@code attachment of <bytes>}. */
  static String what(Message m) {
    var a = m.attachments().get("in.bin");
    JsonNode v = m.payload().path("text");
    if (v.isMissingNode()) v = m.payload().path("body");
    if (v.isMissingNode() && m.payload().isArray()) v = m.payload();
    String value =
        v.isArray()
            ? "list of " + v.size()
            : v.isString() ? "text of " + v.asString().length() : v.getNodeType().name().toLowerCase();
    return a == null ? value : value + ", attachment of " + a.size();
  }
}
