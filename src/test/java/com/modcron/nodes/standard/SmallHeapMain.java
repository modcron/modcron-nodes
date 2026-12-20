// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Message;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run by {@link SmallHeapTest} in a JVM of its own with a small heap: a real engine with TWO nodes
 * of the type, both fed the same valid document of the given size at once, with their default
 * settings. Prints one line for each node: "read" or "refused: " and the words.
 */
public final class SmallHeapMain {
  public static void main(String[] args) throws Exception {
    String kind = args[0];
    long bytes = Long.parseLong(args[1]);
    long heapMib = args.length > 2 ? Long.parseLong(args[2]) : 128;
    com.modcron.testing.ServerJvm.requireImageCollector(); // what is proven holds on the image
    java.nio.file.Path area = null;
    if (kind.startsWith("file-read")) { // a file of the size, made in a folder that is the file area
      area = java.nio.file.Files.createTempDirectory("small-heap-area");
      try (var out = java.nio.file.Files.newOutputStream(area.resolve("big.bin"))) {
        byte[] block = new byte[1 << 20];
        for (long n = 0; n < bytes; n += block.length) out.write(block, 0, (int) Math.min(block.length, bytes - n));
      }
    }
    if (kind.startsWith("tcp-request")) device = device(bytes, kind.contains("alone") ? 1 : 2);
    String text = "{}";
    var json = JsonMapper.builder().build();
    Engine engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(
                FilePagesFlowTest.Start.class,
                FilePagesFlowTest.Sink.class,
                Csv.class,
                FileRead.class,
                Xml.class,
                Yaml.class,
                HtmlExtract.class,
                Zip.class,
                TcpRequest.class)
            // as a server at 128 MiB sets it: half the collector's headroom is working memory
            .fileAreas(area == null ? null : new com.modcron.engine.spi.FileAreas(List.of(new com.modcron.engine.spi.FileAreas.Area("files", area, java.util.Set.of())), p -> 0))
            .workBytes(heapMib << 17, heapMib << 17) // 1/8 of the heap each: 16 MiB at 128
            .build();
    engine.start();
    List<Node> nodes = new ArrayList<>();
    nodes.add(FilePagesFlowTest.node("start", "pages-test-start", Map.of()));
    nodes.add(FilePagesFlowTest.node("a", type(kind), config(kind)));
    boolean alone = kind.contains("alone"); // one node, nothing else using the working memory
    boolean twice = kind.endsWith("-twice"); // one node, a second message only after the first answer
    int expected = alone && !twice ? 1 : 2;
    if (!alone) nodes.add(FilePagesFlowTest.node("b", type(kind), config(kind)));
    for (String k : List.of("out", "error"))
      nodes.add(FilePagesFlowTest.node("sink-" + k, "pages-test-sink", Map.of("key", k)));
    List<Connection> wires =
        List.of(
            FilePagesFlowTest.wire("start", "out", "a"),
            FilePagesFlowTest.wire("a", "out", "sink-out"),
            FilePagesFlowTest.wire("a", "error", "sink-error"));
    if (!alone) {
      wires = new ArrayList<>(wires);
      wires.addAll(
          List.of(
              FilePagesFlowTest.wire("start", "out", "b"),
              FilePagesFlowTest.wire("b", "out", "sink-out"),
              FilePagesFlowTest.wire("b", "error", "sink-error")));
    }
    engine.configure().putFlow(new Flow("f", "default", "f", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (FilePagesFlowTest.Start.HOST.get() == null && System.nanoTime() < end) Thread.sleep(10);
    var host = FilePagesFlowTest.Start.HOST.get();
    var message = host.newMessage(json.valueToTree(text));
    if (kind.equals("csv")) message = message.withAttachment("rows.csv", "text/csv", csv(bytes));
    if (kind.equals("xml")) message = host.newMessage(json.valueToTree(xml(bytes)));
    if (kind.equals("yaml")) message = host.newMessage(json.valueToTree(yaml(bytes)));
    if (kind.startsWith("xml-orders")) message = host.newMessage(json.valueToTree(xmlOrders(bytes)));
    if (kind.startsWith("yaml-orders")) message = host.newMessage(json.valueToTree(yamlOrders(bytes)));
    if (kind.startsWith("xml-records")) message = host.newMessage(json.valueToTree(xml(bytes)));
    if (kind.startsWith("yaml-records")) message = host.newMessage(json.valueToTree(yaml(bytes)));
    // the smallest elements and maps there are, as text or as File Read's attachment
    if (kind.startsWith("xml-small") || kind.startsWith("yaml-small")) {
      String doc = kind.startsWith("xml") ? xmlSmall(bytes) : yamlSmall(bytes);
      message =
          kind.contains("-attach")
              ? host.newMessage(tools.jackson.databind.node.NullNode.getInstance())
                  .withAttachment("data", "text/plain", doc.getBytes(StandardCharsets.UTF_8))
              : host.newMessage(json.valueToTree(doc));
    }
    // a value to write as an attachment: a list of strings of 64 KiB, `bytes` of text in all
    if (kind.contains("-write")) message = host.newMessage(writeValue(json, bytes));
    if (kind.equals("html")) message = host.newMessage(json.valueToTree(html(bytes)));
    if (kind.startsWith("html-alone") && !kind.contains("nested")) message = host.newMessage(json.valueToTree(html(bytes)));
    if (kind.contains("nested") && !kind.endsWith("-attach")) message = host.newMessage(json.valueToTree(htmlNested(bytes)));
    if (kind.endsWith("-attach")) // File Read's way: the page is an attachment, nothing at payload
      message = host.newMessage(tools.jackson.databind.node.NullNode.getInstance()).withAttachment("page.html", "text/html", htmlNested(bytes).getBytes(StandardCharsets.UTF_8));
    // Zip at its defaults: an archive that unpacks to `bytes`, or `bytes` of data that do not pack
    if (kind.startsWith("zip-unzip"))
      message = host.newMessage(json.valueToTree("{}")).withAttachment("in.zip", "application/zip", ZipArchives.zip("big.bin", ZipArchives.plain(bytes)));
    if (kind.startsWith("zip-pack")) {
      byte[] data = new byte[(int) bytes];
      new java.util.Random(7).nextBytes(data);
      message = host.newMessage(json.valueToTree("{}")).withAttachment("in", "application/octet-stream", data);
    }
    if (kind.startsWith("html-table")) message = host.newMessage(json.valueToTree(htmlTable(bytes)));
    if (kind.equals("html-dense")) message = host.newMessage(json.valueToTree(htmlDense(bytes)));
    int answers = 0;
    try {
      host.emit("out", message);
      if (twice) {
        // the sink takes the first result away before the second message is sent
        Message first = FilePagesFlowTest.Sink.of("out").poll(100, TimeUnit.SECONDS);
        if (first != null) {
          System.out.println("read");
          answers++;
          host.emit("out", message);
        }
      }
    } catch (com.modcron.node.Overloaded refused) {
      // the server's inboxes cannot take a message this large at this heap: refused at the door, in words
      String said = words(refused.getMessage());
      System.out.println("refused: " + said);
      if (!alone) System.out.println("refused: " + said);
      System.out.println("answers: " + expected);
      engine.close();
      return;
    }
    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(150);
    while (answers < expected && System.nanoTime() < until) {
      Message ok = FilePagesFlowTest.Sink.of("out").poll(100, TimeUnit.MILLISECONDS);
      if (ok != null) {
        System.out.println("read");
        answers++;
      }
      Message err = FilePagesFlowTest.Sink.of("error").poll(100, TimeUnit.MILLISECONDS);
      if (err != null) {
        System.out.println("refused: " + words(err.error().what()));
        answers++;
      }
    }
    System.out.println("answers: " + answers);
    engine.close();
  }

  /**
   * A value to write out: an object whose one key holds an object
   * whose one key holds a list of strings of 64 KiB each, {@code
   * bytes} of text in all (an XML document has one element at the top).
   */
  static tools.jackson.databind.JsonNode writeValue(JsonMapper json, long bytes) {
    var value = json.createObjectNode();
    var list = value.putObject("items").putArray("item");
    String piece = "x".repeat(64 * 1024);
    for (long n = 0; n < bytes; n += piece.length()) list.add(piece);
    return value;
  }

  /** The port of the stand-in device, for the TCP Request kinds. */
  static int device;

  /**
   * A stand-in device on this machine: for each request (length-prefixed, 4 bytes) it answers one frame of {@code
   * bytes}, length-prefixed (4 bytes), written a block at a time, never held whole; it holds the
   * answers until {@code requests} have come, so they are read at once.
   */
  static int device(long bytes, int requests) throws java.io.IOException {
    var server = new java.net.ServerSocket(0, 50, java.net.InetAddress.getByName("127.0.0.1"));
    var all = new java.util.concurrent.CountDownLatch(requests);
    Thread.ofVirtual()
        .start(
            () -> {
              while (true) {
                java.net.Socket s;
                try {
                  s = server.accept();
                } catch (java.io.IOException e) {
                  return;
                }
                Thread.ofVirtual()
                    .start(
                        () -> {
                          try (s) {
                            var in = new java.io.DataInputStream(s.getInputStream());
                            in.readNBytes(in.readInt()); // the request, length-prefixed as the answer
                            all.countDown();
                            all.await(30, TimeUnit.SECONDS);
                            var out = new java.io.BufferedOutputStream(s.getOutputStream(), 1 << 16);
                            new java.io.DataOutputStream(out).writeInt((int) bytes);
                            byte[] block = new byte[1 << 16];
                            for (long n = 0; n < bytes; n += block.length)
                              out.write(block, 0, (int) Math.min(block.length, bytes - n));
                            out.flush();
                            Thread.sleep(2000);
                          } catch (Exception e) {
                            // the node closed: nothing more to say
                          }
                        });
              }
            });
    return server.getLocalPort();
  }

  /** The engine's own refusals already begin with "refused: ": the line adds it once. */
  static String words(String said) {
    return said.startsWith("refused: ") ? said.substring("refused: ".length()) : said;
  }

  static String type(String kind) {
    if (kind.startsWith("tcp-request")) return "tcp-request";
    if (kind.startsWith("xml-")) return "xml";
    if (kind.startsWith("yaml-")) return "yaml";
    return kind.startsWith("file-read")
        ? "file-read"
        : kind.startsWith("html") ? "html-extract" : kind.startsWith("zip") ? "zip" : kind;
  }

  /** All rows in one message at the default limits: the CSV reader's own settings stay default. */
  static Map<String, Object> config(String kind) {
    if (kind.equals("file-read-text")) return Map.of("file", "files:big.bin", "readAs", "text");
    if (kind.startsWith("file-read")) return Map.of("file", "files:big.bin");
    if (kind.contains("-write")) // the value written out as an attachment
      return Map.of("direction", "build", "outputTo", "attachment");
    if (kind.startsWith("tcp-request")) // the answer, as bytes, of the largest frame a setting allows
      return Map.of(
          "host", "127.0.0.1", "port", device, "send", "payload", "framing", "length prefix",
          "prefixBytes", "4", "maxFrameKib", 16384, "answerAs", "Bytes", "closeAfterEach", true,
          "readSeconds", 60);
    if (kind.startsWith("xml") || kind.startsWith("yaml")) return Map.of("direction", "parse");
    if (kind.startsWith("zip-unzip")) return Map.of("operation", "unzip");
    if (kind.startsWith("zip-pack")) return Map.of("operation", "zip");
    // the default settings (8 MiB at most) and the usual rows: every name and every link, and a count
    if (kind.contains("nested")) // every element's own copy of everything inside it
      return Map.of(
          "extractions",
          List.of(
              Map.of(
                  "name",
                  "all",
                  "selector",
                  "div",
                  "what",
                  kind.contains("-text") ? "text" : "outer-html",
                  "many",
                  true)));
    if (kind.equals("html-alone-few")) // an everyday page: the title, the first link, a count
      return Map.of(
          "extractions",
          List.of(
              Map.of("name", "title", "selector", "title"),
              Map.of("name", "first", "selector", "div.item a", "what", "attribute href"),
              Map.of("name", "n", "selector", "div.item", "what", "count")));
    if (kind.startsWith("html-table")) // a table of orders: the title and the first id
      return Map.of(
          "maxMib", kind.endsWith("-never") ? 8 : 2, // 8 MiB of table asks for about 114 MiB
          "extractions",
          List.of(
              Map.of("name", "title", "selector", "title"),
              Map.of("name", "first", "selector", "td.id")));
    if (kind.equals("html-alone-body")) return Map.of("extractions", List.of(Map.of("name", "all", "selector", "body")));
    if (kind.startsWith("html"))
      return Map.of(
          "extractions",
          List.of(
              Map.of("name", "names", "selector", "div.item span", "many", true),
              Map.of("name", "links", "selector", "div.item a", "what", "attribute href", "many", true),
              Map.of("name", "n", "selector", "div.item", "what", "count")));
    return Map.of("emit", "all-rows");
  }

  /** A CSV of just under this many bytes with 9,000 rows (under the default limit of 10,000). */
  static byte[] csv(long bytes) {
    int rows = 9_000;
    int width = (int) Math.max(1, (bytes - 40) / rows / 6 - 2);
    byte[] head = "a,b,c,d,e,f\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    String cell = "x".repeat(width);
    byte[] row = (String.join(",", java.util.Collections.nCopies(6, cell)) + "\n").getBytes(java.nio.charset.StandardCharsets.UTF_8);
    byte[] all = new byte[head.length + rows * row.length]; // built in place: no copy of the text
    System.arraycopy(head, 0, all, 0, head.length);
    for (int i = 0; i < rows; i++) System.arraycopy(row, 0, all, head.length + i * row.length, row.length);
    return all;
  }

  /** A valid XML document of just under this many bytes. */
  static String xml(long bytes) {
    StringBuilder sb = new StringBuilder("<r>");
    int i = 0;
    while (sb.length() < bytes - 100) {
      sb.append("<i a='").append(i % 10).append("'><n>name ").append(i).append("</n><v>value ").append(i).append("</v></i>");
      i++;
    }
    return sb.append("</r>").toString();
  }

  /** A valid HTML page of just under this many bytes, made of many small elements. */
  static String html(long bytes) {
    StringBuilder sb = new StringBuilder("<!doctype html><html><head><title>t</title></head><body>");
    int i = 0;
    while (sb.length() < bytes - 100) {
      sb.append("<div class=\"item\"><span>name ").append(i).append("</span> <a href=\"/item/").append(i).append("\">value ").append(i).append("</a></div>\n");
      i++;
    }
    return sb.append("</body></html>").toString();
  }

  /** A valid HTML page of just under this many bytes: its content inside 60 wrapper divs, so that each match of div holds a copy of nearly all of it. */
  /** Wrapper divs: enough that the values of one page come to over the values limit even at a small page. */
  static final int WRAPPERS = 60;

  static String htmlNested(long bytes) {
    return "<div>".repeat(WRAPPERS) + html(bytes - WRAPPERS * 11).replace("<!doctype html><html><head><title>t</title></head><body>", "").replace("</body></html>", "") + "</div>".repeat(WRAPPERS);
  }

  /** A valid HTML page of just under this many bytes: a table of rows of about 100 bytes, as an order list is. */
  static String htmlTable(long bytes) {
    StringBuilder sb = new StringBuilder("<html><head><title>Orders</title></head><body><h1>Orders</h1><table>");
    int i = 0;
    while (sb.length() < bytes - 200) {
      sb.append("<tr class=\"row\"><td class=\"id\">").append(i).append("</td><td><a href=\"/c/").append(i).append("\">customer ").append(i).append("</a></td><td>")
          .append(String.format(java.util.Locale.ROOT, "%.2f", i * 1.5)).append("</td></tr>\n");
      i++;
    }
    return sb.append("</table></body></html>").toString();
  }

  /** A valid HTML page of just under this many bytes of the smallest elements there are: the most elements for its size. */
  static String htmlDense(long bytes) {
    StringBuilder sb = new StringBuilder("<!doctype html><html><body>");
    while (sb.length() < bytes - 100) sb.append("<i>x</i>");
    return sb.append("</body></html>").toString();
  }

  /** A valid XML document of just under this many bytes: orders, each a record of a few named fields. */
  static String xmlOrders(long bytes) {
    StringBuilder sb = new StringBuilder("<orders>\n");
    for (int i = 0; sb.length() < bytes - 300; i++)
      sb.append("  <order id=\"").append(i).append("\">\n    <customer>Customer number ").append(i)
          .append("</customer>\n    <email>someone").append(i).append("@example.com</email>\n    <total>")
          .append(i * 3).append(".50</total>\n    <status>shipped</status>\n")
          .append("    <note>Leave the parcel with the neighbour at number twelve if nobody answers the door, and ring before you come.</note>\n  </order>\n");
    return sb.append("</orders>").toString();
  }

  /** A valid YAML document of just under this many bytes: orders, each a record of a few named fields. */
  static String yamlOrders(long bytes) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; sb.length() < bytes - 300; i++)
      sb.append("- id: ").append(i).append("\n  customer: Customer number ").append(i).append("\n  email: someone")
          .append(i).append("@example.com\n  total: ").append(i * 3).append(".50\n  status: shipped\n")
          .append("  note: Leave the parcel with the neighbour at number twelve if nobody answers the door, and ring before you come.\n");
    return sb.toString();
  }

  /** A valid XML document of just under this many bytes of the smallest elements with an attribute and text. */
  static String xmlSmall(long bytes) {
    StringBuilder sb = new StringBuilder("<r>");
    for (int i = 0; sb.length() < bytes - 30; i++) sb.append("<i a=\"").append(i % 2000).append("\">x</i>");
    return sb.append("</r>").toString();
  }

  /** A valid YAML document of just under this many bytes: a list of the smallest maps of two keys. */
  static String yamlSmall(long bytes) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; sb.length() < bytes - 30; i++) sb.append("- {i: ").append(i % 2000).append(", v: ab}\n");
    return sb.toString();
  }

  /** A valid YAML document of just under this many bytes. */
  static String yaml(long bytes) {
    StringBuilder sb = new StringBuilder();
    int i = 0;
    while (sb.length() < bytes - 100) {
      sb.append("- name: name ").append(i).append("\n  value: value ").append(i).append("\n");
      i++;
    }
    return sb.toString();
  }
}
