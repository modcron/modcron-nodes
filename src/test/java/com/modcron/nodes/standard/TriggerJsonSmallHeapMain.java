// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.HttpReply;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.TestWebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Run in a JVM of its own by {@link TriggerJsonSmallHeapTest}, the engine on the server's shares
 * for that heap: one JSON text of a given size sent to HTTP In, HTTP Stream In (a whole body) or
 * WebSocket In (listen mode). Arguments: the node ({@code http-in}, {@code http-stream-in}, {@code
 * ws-in}), the shape ({@code records}: a list of small records, {@code text}: one long text value)
 * and the size in KB; a shape may start with a character that comes before the JSON ({@code
 * vt-records}: U+000B, which {@link String#strip} takes and JSON does not; {@code bom-records}:
 * U+FEFF). Says what happened on lines: {@code answered <status> <words>} for HTTP,
 * {@code closed <code> <reason>} or {@code replied <text>} for WebSocket, {@code out <n>} for the
 * messages that went into the flow, {@code failed <why>} or {@code out of memory}; the JVM exits
 * with 3 when it runs out of memory, as a server does.
 */
public final class TriggerJsonSmallHeapMain {
  private TriggerJsonSmallHeapMain() {}

  /** What the inboxes may hold in all; 0: the server's share for the heap. */
  private static long inboxBytes;

  private static NodeHarness.Builder serverOf(Class<?> type) {
    NodeHarness.Builder b = NodeHarness.of(type).serverMemory();
    return inboxBytes > 0 ? b.inboxBytes(inboxBytes) : b;
  }

  public static void main(String[] args) throws Exception {
    String node = args[0];
    boolean plain = args[1].startsWith("plain-"); // sent and read as plain text, not as JSON
    String text = json(plain ? args[1].substring(6) : args[1], Long.parseLong(args[2]) << 10);
    System.out.println("sending " + text.length() + " characters of " + args[1]);
    boolean log = List.of(args).contains("log"); // say what the node log holds
    for (String a : args) {
      if (a.startsWith("inboxes:")) inboxBytes = Long.parseLong(a.substring(8)); // the inboxes' share, as a setting
    }
    try {
      switch (node) {
        case "http-in" -> http(text, plain, log, HttpIn.class, new HttpIn.Config("/in", "POST", "accepted", null));
        case "http-stream-in" -> http(text, plain, log, HttpStreamIn.class, new HttpStreamIn.Config("/in", "POST", 1));
        case "ws-in" -> webSocket(text, plain, log);
        default -> throw new IllegalArgumentException(node);
      }
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
    System.exit(0);
  }

  /** A JSON text of about {@code chars} characters: small records, or one long text value. */
  static String json(String shape, long chars) {
    if (shape.startsWith("vt-")) return "\u000B" + json(shape.substring(3), chars);
    if (shape.startsWith("bom-")) return "\uFEFF" + json(shape.substring(4), chars);
    StringBuilder b = new StringBuilder((int) chars + 64);
    if (shape.equals("text")) {
      b.append("{\"t\":\"");
      while (b.length() < chars - 2) b.append('x');
      return b.append("\"}").toString();
    }
    b.append('[');
    for (int n = 0; b.length() < chars - 40; n++) {
      if (n > 0) b.append(',');
      b.append("{\"i\":").append(n % 10).append(",\"v\":\"ab\"}");
    }
    return b.append(']').toString();
  }

  static void http(String text, boolean plain, boolean log, Class<?> type, Record config) throws Exception {
    byte[] body = text.getBytes(StandardCharsets.UTF_8);
    text = null;
    try (NodeHarness h = serverOf(type).config(config).start()) {
      HttpReply r =
          h.http(
              "POST",
              "/in",
              Map.of("Content-Type", plain ? "text/plain" : "application/json", "Content-Length", String.valueOf(body.length)),
              body,
              Duration.ofSeconds(120));
      body = null;
      String words = r.body() == null ? "" : new String(r.body(), StandardCharsets.UTF_8);
      System.out.println("answered " + r.status() + " " + words.replace('\n', ' '));
      out(h);
      logged(h, log);
    } catch (Exception e) {
      System.out.println("failed " + e);
    }
  }

  static void webSocket(String text, boolean plain, boolean log) throws Exception {
    var config =
        new WebSocketIn.Config("listen", "chat", null, null, null, plain ? "text" : "json", null, null, null, null);
    try (NodeHarness h = serverOf(WebSocketIn.class).config(config).start()) {
      TestWebSocket ws = h.webSocket("/chat");
      ws.sendFromClient(text);
      text = null;
      Message m = h.poll("out", Duration.ofSeconds(30));
      if (ws.closeCode() > 0) System.out.println("closed " + ws.closeCode());
      for (String t : ws.receivedTexts()) System.out.println("replied " + t);
      System.out.println("out " + (m == null ? 0 : 1));
      if (m == null) h.log().forEach(l -> System.out.println("log: " + l));
      logged(h, log);
    } catch (Exception e) {
      System.out.println("failed " + e);
    }
  }

  /** One line with the count of node log lines that say a message can never be taken. */
  static void logged(NodeHarness h, boolean log) {
    if (log) {
      System.out.println("log never " + h.log().stream().filter(l -> l.contains("can never be taken")).count());
    }
  }

  static void out(NodeHarness h) {
    Message m = h.poll("out", Duration.ofSeconds(30));
    System.out.println("out " + (m == null ? 0 : 1));
  }
}
