// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Engine;
import com.modcron.engine.HeapShares;
import com.modcron.engine.LogQuery;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.NoConfig;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run in a JVM of its own by {@link MqttLargeMessageSmallHeapTest}, with the image's flags at 128
 * MB: MQTT In nodes in a real engine sized as a server of this heap, each on its own broker
 * connection, and a local stand-in broker that sends each of them one message of the given size.
 * The stand-in writes the message in small pieces and never holds it whole, so the heap is the
 * nodes' alone. It prints what it saw, then "SURVIVED"; an out-of-memory error ends the JVM (the
 * test sets {@code -XX:+ExitOnOutOfMemoryError}), so the exit code is the outcome.
 *
 * <p>Arguments: the number of nodes, the size in MB (1,048,576 bytes, as the server says MB), the QoS.
 */
public final class MqttLargeMessageSmallHeapMain {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Counts what reaches it and keeps nothing. */
  @NodeType(id = "mqtt-large-test-count", name = "Count", category = "functions")
  public static class Count implements ProcessNode<NoConfig> {
    static final AtomicInteger TAKEN = new AtomicInteger();

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) {
      TAKEN.incrementAndGet();
      return Outputs.none();
    }
  }

  /**
   * Just enough of an MQTT 3.1.1 broker for these subscribers: it answers CONNECT, SUBSCRIBE and
   * PINGREQ, counts PUBACKs, and sends one large PUBLISH on each subscription when asked.
   */
  static final class StandInBroker implements AutoCloseable {
    final ServerSocket server;
    final List<Socket> subscribers = new CopyOnWriteArrayList<>();
    final AtomicInteger connects = new AtomicInteger();
    final AtomicInteger pubacks = new AtomicInteger();

    /** Connections that ended while the broker was still writing the message's body. */
    final AtomicInteger cutOffWhileSending = new AtomicInteger();

    /** The most body bytes written on one connection before it ended. */
    final AtomicLong mostWrittenBeforeCut = new AtomicLong();

    /**
     * Kept sessions (clean session off): the message each client id has not acknowledged, sent
     * again after each CONNECT of that id, as a broker keeping the session does.
     */
    final java.util.Map<String, long[]> pending = new java.util.concurrent.ConcurrentHashMap<>();
    final java.util.Map<Socket, String> clientIds = new java.util.concurrent.ConcurrentHashMap<>();
    volatile String pendingTopic;

    /**
     * What the message's body is: text (printable ASCII), wide-first and wide-last (the same with
     * its first or last character beyond Latin-1), wide (only such characters), binary (not UTF-8), json (one object, one
     * long string) or records (a list of many tiny records); json and records may have a prefix
     * the JSON scan does not take: "u3000-" (an ideographic space, which 'auto' strips) or "bom-"
     * (a byte-order mark, which the parser skips in bytes and refuses in a text).
     */
    volatile String kind = "text";

    /** A kept message is sent again before the CONNACK, while the client is still connecting. */
    volatile boolean early;
    final AtomicInteger resends = new AtomicInteger();

    StandInBroker() throws IOException {
      server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
      Thread.ofPlatform().daemon().name("stand-in-broker").start(this::accept);
    }

    int port() {
      return server.getLocalPort();
    }

    private void accept() {
      while (!server.isClosed()) {
        try {
          Socket s = server.accept();
          connects.incrementAndGet();
          Thread.ofPlatform().daemon().start(() -> serve(s));
        } catch (IOException e) {
          return;
        }
      }
    }

    private void serve(Socket s) {
      try (s) {
        InputStream raw = s.getInputStream();
        OutputStream out = s.getOutputStream();
        if (ws) {
          handshake(raw, out);
          raw = new WsIn(raw);
        }
        DataInputStream in = new DataInputStream(raw);
        while (true) {
          int first = in.readUnsignedByte();
          int length = 0;
          int multiplier = 1;
          int b;
          do {
            b = in.readUnsignedByte();
            length += (b & 127) * multiplier;
            multiplier *= 128;
          } while ((b & 128) != 0);
          byte[] body = in.readNBytes(length);
          switch (first >> 4) {
            case 1 -> {
              int nameLength = ((body[0] & 255) << 8) | (body[1] & 255);
              boolean clean = (body[2 + nameLength + 1] & 2) != 0;
              int at = 2 + nameLength + 4;
              int idLength = ((body[at] & 255) << 8) | (body[at + 1] & 255);
              String id = new String(body, at + 2, idLength, StandardCharsets.UTF_8);
              clientIds.put(s, id);
              if (clean) pending.remove(id);
              long[] p = pending.get(id);
              if (p != null && early) {
                // the kept message goes out before the CONNACK: the client is still connecting
                resends.incrementAndGet();
                publish(s, pendingTopic, p[0], (int) p[1]);
              }
              write(out, new byte[] {0x20, 2, (byte) (p == null ? 0 : 1), 0}); // CONNACK
              if (p != null && !early) {
                resends.incrementAndGet();
                Thread.ofPlatform().daemon().start(() -> publish(s, pendingTopic, p[0], (int) p[1]));
              }
            }
            case 8 -> {
              int topicLength = ((body[2] & 255) << 8) | (body[3] & 255);
              int qos = body[4 + topicLength] & 3;
              write(out, new byte[] {(byte) 0x90, 3, body[0], body[1], (byte) qos}); // SUBACK
              subscribers.add(s);
            }
            case 12 -> write(out, new byte[] {(byte) 0xd0, 0}); // PINGRESP
            case 4 -> {
              pubacks.incrementAndGet();
              String id = clientIds.get(s);
              if (id != null) pending.remove(id);
            }
            case 14 -> {
              return;
            }
            default -> {}
          }
        }
      } catch (IOException e) {
        // the client went away
      } finally {
        subscribers.remove(s);
      }
    }

    private void write(OutputStream out, byte[] b) throws IOException {
      synchronized (out) {
        if (ws) {
          frameHeader(out, b.length);
        }
        out.write(b);
        out.flush();
      }
    }

    /** ws://: MQTT over WebSocket, each MQTT packet in one binary frame (as brokers send it). */
    volatile boolean ws;

    /** The server's side of the WebSocket opening handshake, with the mqtt subprotocol. */
    private static void handshake(InputStream in, OutputStream out) throws IOException {
      StringBuilder request = new StringBuilder();
      while (!request.toString().endsWith("\r\n\r\n")) {
        int c = in.read();
        if (c < 0) throw new IOException("the client went away during the handshake");
        request.append((char) c);
      }
      String key = null;
      for (String line : request.toString().split("\r\n")) {
        if (line.toLowerCase(java.util.Locale.ROOT).startsWith("sec-websocket-key:")) {
          key = line.substring(line.indexOf(':') + 1).strip();
        }
      }
      String accept;
      try {
        accept =
            java.util.Base64.getEncoder()
                .encodeToString(
                    java.security.MessageDigest.getInstance("SHA-1")
                        .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII)));
      } catch (java.security.NoSuchAlgorithmException e) {
        throw new IOException(e);
      }
      out.write(
          ("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  + "Sec-WebSocket-Accept: " + accept + "\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n")
              .getBytes(StandardCharsets.US_ASCII));
      out.flush();
    }

    /** A binary frame's header, unmasked (server to client), for a payload of this length. */
    private static void frameHeader(OutputStream out, long length) throws IOException {
      out.write(0x82);
      if (length < 126) {
        out.write((int) length);
      } else if (length < 65536) {
        out.write(126);
        out.write((int) (length >> 8));
        out.write((int) (length & 255));
      } else {
        out.write(127);
        for (int i = 7; i >= 0; i--) out.write((int) ((length >> (8 * i)) & 255));
      }
    }

    /** The client's frames as one stream of MQTT bytes, unmasked. */
    private static final class WsIn extends InputStream {
      private final InputStream in;
      private long left;
      private final byte[] mask = new byte[4];
      private long at;

      WsIn(InputStream in) {
        this.in = in;
      }

      @Override
      public int read() throws IOException {
        while (left == 0) {
          int first = in.read();
          if (first < 0) return -1;
          int second = in.read();
          long n = second & 127;
          if (n == 126) n = ((long) in.read() << 8) | in.read();
          else if (n == 127) {
            n = 0;
            for (int i = 0; i < 8; i++) n = (n << 8) | in.read();
          }
          if ((second & 128) != 0) {
            for (int i = 0; i < 4; i++) mask[i] = (byte) in.read();
          } else {
            java.util.Arrays.fill(mask, (byte) 0);
          }
          if ((first & 15) == 8) return -1; // close
          left = n;
          at = 0;
        }
        int b = in.read();
        if (b < 0) return -1;
        b = (b ^ mask[(int) (at++ & 3)]) & 255;
        left--;
        return b;
      }
    }

    /** Sends one PUBLISH of {@code size} body bytes on each subscription, in pieces. */
    void publishToAll(String topic, long size, int qos, boolean kept) throws InterruptedException {
      List<Thread> writers = new ArrayList<>();
      pendingTopic = topic;
      for (Socket s : List.copyOf(subscribers)) {
        String id = clientIds.get(s);
        if (kept && qos > 0 && id != null) pending.put(id, new long[] {size, qos});
        writers.add(Thread.ofPlatform().daemon().start(() -> publish(s, topic, size, qos)));
      }
      for (Thread t : writers) t.join(60_000);
    }

    private void publish(Socket s, String topic, long size, int qos) {
      byte[] t = topic.getBytes(StandardCharsets.UTF_8);
      long variable = 2 + t.length + (qos > 0 ? 2 : 0);
      long remaining = variable + size;
      String k = kind;
      byte[] prefix =
          k.startsWith("u3000-")
              ? new byte[] {(byte) 0xE3, (byte) 0x80, (byte) 0x80, ' '}
              : k.startsWith("bom-") ? new byte[] {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF} : new byte[0];
      String base = k.substring(k.indexOf('-') + 1);
      boolean records = "records".equals(base);
      byte[] record = "{\"i\":1,\"v\":\"ab\"},".getBytes(StandardCharsets.US_ASCII);
      byte[] piece = new byte[records ? record.length * 3855 : "wide".equals(k) ? 63 * 1024 : 64 * 1024];
      byte[] pattern = records ? record : "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);
      for (int i = 0; i < piece.length; i++) {
        piece[i] = "binary".equals(kind) ? (byte) (i & 255) : pattern[i % pattern.length];
      }
      long written = 0;
      try {
        OutputStream out = s.getOutputStream();
        synchronized (out) {
          java.io.ByteArrayOutputStream head = new java.io.ByteArrayOutputStream();
          head.write(0x30 | (qos << 1));
          long r = remaining;
          do {
            int d = (int) (r % 128);
            r /= 128;
            head.write(r > 0 ? d | 128 : d);
          } while (r > 0);
          head.write(t.length >> 8);
          head.write(t.length & 255);
          head.write(t);
          if (qos > 0) {
            head.write(0);
            head.write(1);
          }
          if (ws) {
            frameHeader(out, head.size() + size); // the whole packet in one frame
          }
          out.write(head.toByteArray());
          byte[] open = records ? "[".getBytes(StandardCharsets.US_ASCII) : "{\"d\":\"".getBytes(StandardCharsets.US_ASCII);
          byte[] close = records ? "{\"i\":0}]".getBytes(StandardCharsets.US_ASCII) : "\"}".getBytes(StandardCharsets.US_ASCII);
          boolean json = "json".equals(base) || records;
          if (json) {
            out.write(prefix);
            out.write(open);
            written += prefix.length + open.length;
          }
          byte[] han = {(byte) 0xE6, (byte) 0xBC, (byte) 0xA2};
          if ("wide-first".equals(kind)) {
            out.write(han);
            written += han.length;
          } else if ("wide".equals(kind)) {
            for (int i = 0; i < piece.length; i++) piece[i] = han[i % han.length];
          }
          boolean wideLast = "wide-last".equals(kind);
          long body = json ? size - close.length : wideLast ? size - han.length : size;
          // records: whole records only, then spaces up to the end (white space between items)
          long whole = records ? written + (body - written) / record.length * record.length : body;
          while (written < whole) {
            int n = (int) Math.min(piece.length, whole - written);
            out.write(piece, 0, n);
            written += n;
          }
          while (written < body) {
            out.write(' ');
            written++;
          }
          if (wideLast) {
            out.write(han);
            written += han.length;
          }
          if (json) {
            out.write(close);
            written += close.length;
          }
          out.flush();
        }
      } catch (IOException e) {
        cutOffWhileSending.incrementAndGet();
        mostWrittenBeforeCut.accumulateAndGet(written, Math::max);
      }
    }

    @Override
    public void close() throws IOException {
      server.close();
      for (Socket s : subscribers) s.close();
    }
  }

  public static void main(String[] args) throws Exception {
    int nodes = Integer.parseInt(args[0]);
    long size = Long.parseLong(args[1]) << 20;
    int qos = Integer.parseInt(args[2]);
    // 'Keep messages while away' on; kept-early: the broker sends the kept message before CONNACK
    boolean kept = args.length > 3 && args[3].startsWith("kept");
    // then a small message that is taken, then the large one once more: a new episode
    boolean again = args.length > 3 && args[3].equals("again");
    // alloc:<payloadAs>:<kind>: what the MQTT client's threads allocate for one message, in lengths
    String[] alloc = args.length > 3 && args[3].startsWith("alloc:") ? args[3].split(":") : null;
    com.modcron.testing.ServerJvm.requireImageCollector(); // what is proven holds on the image
    try (StandInBroker broker = new StandInBroker()) {
      broker.early = args.length > 3 && args[3].equals("kept-early");
      broker.ws = args.length > 3 && args[3].equals("ws"); // MQTT over WebSocket
      long heap = Runtime.getRuntime().maxMemory();
      Engine engine =
          HeapShares.of(heap, nodes * 2, 0, Map.of())
              .applyTo(
                  Engine.builder()
                      .classPathNodeTypes(false)
                      .nodeTypes(MqttIn.class, MqttBroker.class, Count.class),
                  null)
              .build();
      engine.start();
      try {
        List<Node> flowNodes = new ArrayList<>();
        List<Connection> wires = new ArrayList<>();
        flowNodes.add(new Node("count", null, "count", "mqtt-large-test-count", JSON.readTree("{}"), null, null));
        for (int i = 1; i <= nodes; i++) {
          engine
              .configure()
              .putService(
                  "default",
                  "b" + i,
                  "mqtt-broker",
                  JSON.readTree(
                      "{\"url\":\"" + (broker.ws ? "ws" : "tcp") + "://127.0.0.1:" + broker.port() + (broker.ws ? "/mqtt" : "") + "\",\"clientId\":\"large-" + i + "\"" + (kept ? ",\"keepWhileAway\":true" : "") + "}"));
          flowNodes.add(
              new Node(
                  "in" + i,
                  null,
                  "in" + i,
                  "mqtt-in",
                  JSON.readTree(
                      "{\"broker\":\"b" + i + "\",\"topic\":\"plant/large\",\"qos\":" + qos
                          + (alloc != null ? ",\"payloadAs\":\"" + alloc[1] + "\"" : "") + "}"),
                  null,
                  null));
          wires.add(new Connection("c" + i, new Connection.From("in" + i, "out"), new Connection.To("count")));
        }
        engine.configure().putFlow(new Flow("f", "default", "f", "", flowNodes, wires, List.of()));
        engine.configure().deploy("test");
        await(() -> broker.subscribers.size() == nodes, Duration.ofSeconds(30));
        int connectsBefore = broker.connects.get();

        if (alloc != null) broker.kind = alloc[2];
        java.util.Map<Long, Long> allocBefore = alloc != null ? allocated() : null;
        broker.publishToAll("plant/large", size, qos, kept);
        // what the nodes say, or what the flow took, within a while
        long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < end
            && Count.TAKEN.get() < nodes
            && engine.monitor().alarms().stream().filter(a -> "node".equals(a.kind())).count() < nodes) {
          Thread.sleep(50);
        }
        Thread.sleep(1_000);
        // a kept session: the broker sends it again at each connection; wait for three times
        if (kept) {
          long until = System.nanoTime() + Duration.ofSeconds(120).toNanos(); // waits of 1, 2, 4 s, and connects that time out
          while (System.nanoTime() < until && broker.resends.get() < 3 * nodes && Count.TAKEN.get() < nodes) {
            Thread.sleep(50);
          }
          Thread.sleep(500);
        }
        // a node that did not read its message connects again
        if (Count.TAKEN.get() < nodes) {
          long until = System.nanoTime() + Duration.ofSeconds(15).toNanos();
          while (System.nanoTime() < until && broker.connects.get() - connectsBefore < nodes - Count.TAKEN.get()) {
            Thread.sleep(50);
          }
        }
        if (again) {
          await(() -> broker.subscribers.size() == nodes, Duration.ofSeconds(30));
          int before = Count.TAKEN.get();
          broker.publishToAll("plant/large", 1_000, qos, false);
          await(() -> Count.TAKEN.get() >= before + nodes, Duration.ofSeconds(30));
          if (qos > 0) {
            // its acknowledgement reaches the broker a moment after the flow took it
            long ackBy = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (broker.pubacks.get() < nodes && System.nanoTime() < ackBy) Thread.sleep(10);
          }
          int connects = broker.connects.get();
          broker.publishToAll("plant/large", size, qos, false);
          long until = System.nanoTime() + Duration.ofSeconds(20).toNanos();
          while (System.nanoTime() < until && broker.connects.get() - connects < nodes) {
            Thread.sleep(50);
          }
          Thread.sleep(500);
        }
        if (allocBefore != null) {
          Thread.sleep(500);
          java.util.Map<Long, Long> after = allocated();
          double rec = 0;
          double call = 0;
          for (var t : Thread.getAllStackTraces().keySet()) {
            Long a = after.get(t.threadId());
            if (a == null) continue;
            long d = a - allocBefore.getOrDefault(t.threadId(), 0L);
            if (t.getName().startsWith("MQTT Rec")) rec += d;
            if (t.getName().startsWith("MQTT Call")) call += d;
          }
          System.out.printf(java.util.Locale.ROOT, "ALLOC rec=%.2f call=%.2f%n", rec / size, call / size);
        }
        System.out.println(
            "OUTCOME taken="
                + Count.TAKEN.get()
                + " pubacks="
                + broker.pubacks.get()
                + " cutOffWhileSending="
                + broker.cutOffWhileSending.get()
                + " mostWrittenBeforeCut="
                + broker.mostWrittenBeforeCut.get()
                + " resends="
                + broker.resends.get()
                + " reconnects="
                + (broker.connects.get() - connectsBefore)
                + " heapUsedMB="
                + (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / 1_000_000
                + " maxMB="
                + heap / 1_000_000);
        for (var a : engine.monitor().alarms()) {
          if ("node".equals(a.kind())) System.out.println("ALARM " + a.nodeId() + ": " + a.text());
        }
        for (var l : engine.operate().log(new LogQuery(null, null, null, null, null, 1000, null))) {
          if (l.nodeId() != null && l.nodeId().startsWith("in") && !"INFO".equals(String.valueOf(l.level()))) {
            System.out.println("LOG " + l.level() + " " + l.nodeId() + ": " + l.text());
          }
        }
      } finally {
        engine.shutdown(Duration.ofSeconds(5));
      }
    }
    System.out.println("SURVIVED");
  }

  /** The bytes each live thread has allocated so far, by thread id. */
  static java.util.Map<Long, Long> allocated() {
    var mx = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
    java.util.Map<Long, Long> out = new java.util.HashMap<>();
    for (var t : Thread.getAllStackTraces().keySet()) {
      long a = mx.getThreadAllocatedBytes(t.threadId());
      if (a >= 0) out.put(t.threadId(), a);
    }
    return out;
  }

  static void await(java.util.function.BooleanSupplier condition, Duration within)
      throws InterruptedException {
    long end = System.nanoTime() + within.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) throw new AssertionError("not within " + within);
      Thread.sleep(10);
    }
  }
}
