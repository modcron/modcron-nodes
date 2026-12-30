// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Connections;
import com.modcron.engine.Engine;
import com.modcron.engine.EngineBuilder;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.configuration.StreamConnection;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * HTTP Stream In on a real engine: a stand-in listener on a socket of this machine, our own
 * upstream (nothing calls out), and the proxy flow HTTP Stream In → HTTP Request (Answer as:
 * stream) → the stream reply. The client names the upstream path in the header {@code x-up}.
 *
 * <p>Upstream paths: {@code /bytes?n=<count>} random bytes (chunked; its SHA-256 kept by count),
 * {@code /sized} 1 MiB with its length, {@code /sse} five events, each sent only once the
 * test has the one before (a permit of {@link #eventArrived}), {@code /endless} bytes until the reader goes (then {@link #upstreamStopped}), {@code
 * /slow} 30 KiB over 3 s, {@code /silent} a head and no byte, {@code /broken} a head saying 4 MiB and the connection closed.
 */
final class StreamInRig implements AutoCloseable {
  final HttpServer upstream;
  final SocketHttpListener listener;
  final Engine engine;
  final String up;
  final Map<Long, String> sentSha = new ConcurrentHashMap<>();
  final java.util.concurrent.Semaphore eventArrived = new java.util.concurrent.Semaphore(0);
  final CountDownLatch upstreamStopped = new CountDownLatch(1);
  /** Counted down when /late has a request (its answer has not started yet). */
  final CountDownLatch lateAsked = new CountDownLatch(1);
  /** What /sink and /refuse received: one line per request, {@code <bytes> <sha>|cut}. */
  final List<String> received = java.util.Collections.synchronizedList(new ArrayList<>());
  final List<Node> nodes = new ArrayList<>();
  final List<Connection> wires = new ArrayList<>();
  final List<StreamConnection> pipes = new ArrayList<>();
  final HttpClient client =
      HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

  static final int SSE_EVENTS = 5;

  StreamInRig(Connections connections, Consumer<EngineBuilder> more) throws IOException {
    upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    upstream.setExecutor(java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor());
    upstream.createContext(
        "/bytes",
        ex -> {
          long n = Long.parseLong(ex.getRequestURI().getQuery().substring(2));
          ex.getResponseHeaders().add("Content-Type", "application/octet-stream");
          ex.getResponseHeaders().add("X-Kept", "yes");
          ex.sendResponseHeaders(200, 0); // chunked: no length
          MessageDigest d = sha();
          SplittableRandom r = new SplittableRandom(n);
          byte[] b = new byte[64 * 1024];
          try (OutputStream out = ex.getResponseBody()) {
            for (long left = n; left > 0; ) {
              int k = (int) Math.min(b.length, left);
              r.nextBytes(b);
              out.write(b, 0, k);
              d.update(b, 0, k);
              left -= k;
            }
          }
          sentSha.put(n, HexFormat.of().formatHex(d.digest()));
        });
    upstream.createContext(
        "/sized",
        ex -> {
          ex.getResponseHeaders().add("Content-Type", "application/octet-stream");
          ex.sendResponseHeaders(200, 1 << 20);
          try (OutputStream out = ex.getResponseBody()) {
            out.write(new byte[1 << 20]);
          }
        });
    upstream.createContext(
        "/sse",
        ex -> {
          ex.getResponseHeaders().add("Content-Type", "text/event-stream");
          ex.getResponseHeaders().add("Cache-Control", "no-cache");
          ex.sendResponseHeaders(200, 0);
          try (OutputStream out = ex.getResponseBody()) {
            for (int i = 0; i < SSE_EVENTS; i++) {
              // ends the answer short if the one before is held back on the way; a hang bound
              if (i > 0 && !eventArrived.tryAcquire(30, TimeUnit.SECONDS)) break;
              out.write(("data: event " + i + "\n\n").getBytes(StandardCharsets.UTF_8));
              out.flush();
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    upstream.createContext(
        "/endless",
        ex -> {
          ex.sendResponseHeaders(200, 0);
          byte[] b = new byte[64 * 1024];
          try (OutputStream out = ex.getResponseBody()) {
            while (true) {
              out.write(b);
              out.flush();
              Thread.sleep(5);
            }
          } catch (IOException e) {
            upstreamStopped.countDown(); // the reader went: the upstream call stopped
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    upstream.createContext(
        "/sink",
        ex -> {
          MessageDigest d = sha();
          byte[] b = new byte[64 * 1024];
          long n = 0;
          try (InputStream in = ex.getRequestBody()) {
            for (int r; (r = in.read(b)) >= 0; ) {
              d.update(b, 0, r);
              n += r;
            }
          } catch (IOException e) {
            received.add(n + " cut");
            upstreamStopped.countDown(); // the sender went: the upload stopped
            ex.close();
            return;
          }
          String sha = HexFormat.of().formatHex(d.digest());
          received.add(n + " " + sha);
          byte[] answer =
              ("{\"bytes\":" + n + ",\"sha\":\"" + sha + "\"}").getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, answer.length);
          try (OutputStream out = ex.getResponseBody()) {
            out.write(answer);
          }
        });
    upstream.createContext(
        "/seen",
        ex -> {
          // answers with what it received: method, path, query, body and the headers as a JSON object
          var seen = new java.util.TreeMap<String, Object>();
          seen.put("method", ex.getRequestMethod());
          seen.put("path", ex.getRequestURI().getRawPath());
          seen.put("query", String.valueOf(ex.getRequestURI().getRawQuery()));
          seen.put("body", new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          var hs = new java.util.TreeMap<String, String>();
          ex.getRequestHeaders().forEach((k, v) -> hs.put(k.toLowerCase(), String.join(",", v)));
          seen.put("headers", hs);
          byte[] answer = Json.MAPPER.writeValueAsBytes(seen);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.getResponseHeaders().add("X-Upstream", "yes");
          ex.sendResponseHeaders(200, answer.length);
          try (OutputStream out = ex.getResponseBody()) {
            out.write(answer);
          }
        });
    upstream.createContext(
        "/drop",
        ex -> {
          ex.getRequestBody().readNBytes(1 << 20); // 1 MiB, then closes without an answer
          received.add("dropped");
          ex.close();
        });
    upstream.createContext(
        "/refuse",
        ex -> {
          long n = ex.getRequestBody().readNBytes(1 << 20).length; // 1 MiB, then no more
          received.add(n + " refused");
          byte[] answer = "too large for us".getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(413, answer.length);
          try (OutputStream out = ex.getResponseBody()) {
            out.write(answer);
          }
          ex.close();
        });
    upstream.createContext(
        "/slow",
        ex -> {
          ex.sendResponseHeaders(200, 0);
          byte[] b = new byte[1024];
          try (OutputStream out = ex.getResponseBody()) {
            for (int i = 0; i < 30; i++) {
              out.write(b);
              out.flush();
              Thread.sleep(100);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    upstream.createContext(
        "/stall",
        ex -> {
          ex.sendResponseHeaders(200, 0);
          OutputStream out = ex.getResponseBody();
          try {
            out.write(new byte[1024]);
            out.flush();
            Thread.sleep(4_000); // then nothing for 4 s
            // then bytes for up to 4 s: a write fails once the reader has let the call go
            for (int i = 0; i < 80; i++) {
              out.write(new byte[1024]);
              out.flush();
              Thread.sleep(50);
            }
            out.close();
          } catch (IOException e) {
            upstreamStopped.countDown(); // the reader went
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    upstream.createContext(
        "/late",
        ex -> {
          // no status or headers for ?ms=N, then a two-byte answer: a peer slow to start its answer
          long ms = Long.parseLong(ex.getRequestURI().getQuery().substring(3));
          lateAsked.countDown();
          try {
            Thread.sleep(ms);
            ex.sendResponseHeaders(200, 2);
            try (OutputStream out = ex.getResponseBody()) {
              out.write("ok".getBytes(StandardCharsets.UTF_8));
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } catch (IOException e) {
            // the caller went
          }
          ex.close();
        });
    upstream.createContext(
        "/silent",
        ex -> {
          ex.sendResponseHeaders(200, 0);
          try {
            Thread.sleep(20_000);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          ex.close();
        });
    upstream.createContext(
        "/broken",
        ex -> {
          ex.sendResponseHeaders(200, 4L << 20); // says 4 MiB, sends nothing, hangs up
          ex.getResponseBody().flush();
          ex.close();
        });
    upstream.start();
    up = "http://127.0.0.1:" + upstream.getAddress().getPort();
    listener = new SocketHttpListener();
    EngineBuilder b =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(
                HttpStreamIn.class,
                HttpIn.class,
                HttpRequestNode.class,
                StreamNodeType.class,
                FileWrite.class,
                FilePagesFlowTest.Sink.class)
            .httpListener(listener);
    if (connections != null) b.connections(connections);
    if (more != null) more.accept(b);
    engine = b.build();
    engine.start();
  }

  static MessageDigest sha() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  StreamInRig node(String id, String type, Object config) {
    nodes.add(FilePagesFlowTest.node(id, type, config));
    return this;
  }

  StreamInRig sink(String id) {
    return node(id, "pages-test-sink", Map.of("key", id));
  }

  StreamInRig wire(String from, String output, String to) {
    wires.add(FilePagesFlowTest.wire(from, output, to));
    return this;
  }

  StreamInRig pipe(String from, String output, String to, String input) {
    pipes.add(
        new StreamConnection(
            from + "-" + output + "-" + to,
            new StreamConnection.From(from, output),
            new StreamConnection.To(to, input),
            null));
    return this;
  }

  /** The proxy: HTTP Stream In on GET /p → HTTP Request to our upstream → the stream reply. */
  StreamInRig proxy(Map<String, Object> streamIn) {
    return proxy(streamIn, Map.of());
  }

  /** As above, with more HTTP Request settings. */
  StreamInRig proxy(Map<String, Object> streamIn, Map<String, Object> request) {
    var in = new java.util.HashMap<String, Object>(Map.of("path", "/p", "method", "GET"));
    in.putAll(streamIn);
    return node("h", "http-stream-in", in)
        .node(
            "get",
            "http-request",
            with(request, "url", up + "{{{payload.headers.x-up}}}", "method", "GET", "answerAs", "stream"))
        .sink("done")
        .sink("error")
        .wire("h", "out", "get")
        .wire("h", "done", "done")
        .wire("get", "error", "error")
        .pipe("get", "stream", "h", "reply");
  }

  Flow flow() {
    return new Flow("f", "default", "f", "", nodes, wires, List.of(), List.of(), null, null, pipes);
  }

  void deploy() throws Exception {
    engine.configure().putFlow(flow());
    try {
      engine.configure().deploy("test");
    } catch (com.modcron.engine.DraftInvalid e) {
      throw new AssertionError(e.problems().toString(), e);
    }
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!listener.hasAnyRoute() && System.nanoTime() < end) Thread.sleep(10);
  }

  /**
   * An upload: HTTP Stream In on POST /up, Body as stream (and these settings) → File Write to
   * {@code files:<the header x-name>} → a Stream node with the file's size → the stream reply, answered 201.
   */
  StreamInRig upload(Map<String, Object> streamIn) {
    var in =
        new java.util.HashMap<String, Object>(
            Map.of("path", "/up", "method", "POST", "bodyAs", "stream", "status", "201", "headers", ""));
    in.putAll(streamIn);
    return node("h", "http-stream-in", in)
        .node("write", "file-write", Map.of("file", "files:{{payload.headers.x-name}}"))
        .node("say", "stream", Map.of("contentFrom", "payload-text", "textPath", "payload.file.size"))
        .sink("got")
        .sink("done")
        .sink("error")
        .wire("h", "out", "got")
        .wire("h", "done", "done")
        .wire("write", "out", "say")
        .wire("write", "error", "error")
        .pipe("h", "body", "write", "stream")
        .pipe("say", "stream", "h", "reply");
  }

  /**
   * A proxied upload: HTTP Stream In on POST /up, Body as stream (and these settings) → HTTP
   * Request (POST to our upstream path given, its body from the stream, the answer as a message) →
   * a Stream node with the answer's body → the stream reply, with the upstream's status.
   */
  StreamInRig proxiedUpload(String upPath, Map<String, Object> streamIn) {
    return proxiedUpload(upPath, streamIn, false);
  }

  /**
   * As {@link #proxiedUpload(String, Map)}; with {@code asStream} HTTP Request answers as a stream
   * straight into the stream reply, the upstream's status and headers with it (the whole proxy).
   */
  StreamInRig proxiedUpload(String upPath, Map<String, Object> streamIn, boolean asStream) {
    return proxiedUpload(upPath, streamIn, asStream, Map.of());
  }

  /** As above, with more HTTP Request settings. */
  StreamInRig proxiedUpload(
      String upPath, Map<String, Object> streamIn, boolean asStream, Map<String, Object> request) {
    var in =
        new java.util.HashMap<String, Object>(
            Map.of("path", "/up", "method", "POST", "bodyAs", "stream", "maxBodyMib", 4096));
    in.putAll(streamIn);
    if (asStream) {
      return node("h", "http-stream-in", in)
          .node("send", "http-request", with(request, "url", up + upPath, "method", "POST", "answerAs", "stream"))
          .sink("done")
          .sink("error")
          .wire("h", "done", "done")
          .wire("send", "error", "error")
          .pipe("h", "body", "send", "body")
          .pipe("send", "stream", "h", "reply");
    }
    return node("h", "http-stream-in", in)
        .node("send", "http-request", with(request, "url", up + upPath, "method", "POST"))
        .node("say", "stream", Map.of("contentFrom", "payload-text", "textPath", "payload.body"))
        .sink("done")
        .sink("error")
        .wire("h", "done", "done")
        .wire("send", "out", "say")
        .wire("send", "error", "error")
        .pipe("h", "body", "send", "body")
        .pipe("say", "stream", "h", "reply");
  }

  static Map<String, Object> with(Map<String, Object> more, Object... kv) {
    var m = new java.util.HashMap<String, Object>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    m.putAll(more);
    return m;
  }

  /** Sets a node's stream idle time (the engine setting streamIdleSeconds). */
  StreamInRig idle(String nodeId, int seconds) {
    nodes.replaceAll(
        n ->
            n.id().equals(nodeId)
                ? new Node(
                    n.id(),
                    null,
                    n.name(),
                    n.type(),
                    n.config(),
                    new com.modcron.engine.configuration.EngineSettings(null, null, null, null, seconds),
                    null)
                : n);
    return this;
  }

  /** POSTs {@code n} random bytes (seeded by n) to /up with their length; [status, answer]. */
  String[] post(long n) throws Exception {
    return post(n, "up.bin");
  }

  /** As {@link #post(long)}, to the file named. */
  String[] post(long n, String name) throws Exception {
    var body =
        java.net.http.HttpRequest.BodyPublishers.fromPublisher(
            java.net.http.HttpRequest.BodyPublishers.ofInputStream(() -> randomBytes(n)), n);
    HttpResponse<String> r =
        client.send(
            HttpRequest.newBuilder(URI.create(listener.base() + "/up"))
                .POST(body)
                .header("Content-Type", "application/octet-stream")
                .header("x-name", name)
                .timeout(Duration.ofSeconds(300))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    return new String[] {Integer.toString(r.statusCode()), r.body()};
  }

  /**
   * POSTs n random bytes to /up on a raw socket, as a client that keeps reading when the server
   * answers early and closes: [status, answer body]. A write that fails is not an error here.
   */
  String[] rawPost(long n, String name) throws IOException {
    try (java.net.Socket s = new java.net.Socket("127.0.0.1", listener.port())) {
      s.setSoTimeout(60_000);
      OutputStream out = s.getOutputStream();
      out.write(
          ("POST /up HTTP/1.1\r\nHost: x\r\nx-name: " + name + "\r\nContent-Length: " + n
                  + "\r\nContent-Type: application/octet-stream\r\n\r\n")
              .getBytes(StandardCharsets.ISO_8859_1));
      // Read while writing, as curl and a browser do: a server that answers early and closes with
      // the body still unread resets the connection, and a reset throws away what a client has
      // received but not yet read, so a client that reads only after it has written the whole body
      // may never see the answer.
      java.io.ByteArrayOutputStream answer = new java.io.ByteArrayOutputStream();
      Thread reader =
          new Thread(
              () -> {
                try {
                  s.getInputStream().transferTo(answer);
                } catch (IOException e) {
                  // reset or closed: what came is what there is
                }
              },
              "raw-post-reader");
      reader.setDaemon(true);
      reader.start();
      try (InputStream body = randomBytes(n)) {
        body.transferTo(out);
        out.flush();
      } catch (IOException e) {
        // answered early and closed: the reader has the answer
      }
      try {
        reader.join(60_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      String all;
      synchronized (answer) {
        all = new String(answer.toByteArray(), StandardCharsets.ISO_8859_1);
      }
      String status = all.length() >= 12 ? all.substring(9, 12) : "none";
      int split = all.indexOf("\r\n\r\n");
      return new String[] {status, split < 0 ? "" : all.substring(split + 4)};
    }
  }

  /** The SHA-256 of what {@link #randomBytes} gives for n. */
  static String randomSha(long n) throws IOException {
    return readAll(randomBytes(n))[1];
  }

  /** n random bytes, the same for the same n. */
  static InputStream randomBytes(long n) {
    return new InputStream() {
      final SplittableRandom r = new SplittableRandom(n);
      final byte[] block = new byte[64 * 1024];
      long left = n;
      int pos = block.length;

      @Override
      public int read() {
        byte[] one = new byte[1];
        return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
      }

      @Override
      public int read(byte[] b, int off, int len) {
        if (left <= 0) return -1;
        if (pos == block.length) {
          r.nextBytes(block);
          pos = 0;
        }
        int k = (int) Math.min(Math.min(len, block.length - pos), left);
        System.arraycopy(block, pos, b, off, k);
        pos += k;
        left -= k;
        return k;
      }
    };
  }

  /** GET /p with {@code x-up} naming the upstream path; the answer as it arrives. */
  HttpResponse<InputStream> get(String upPath) throws Exception {
    return client.send(
        HttpRequest.newBuilder(URI.create(listener.base() + "/p"))
            .header("x-up", upPath)
            .timeout(Duration.ofSeconds(60))
            .build(),
        HttpResponse.BodyHandlers.ofInputStream());
  }

  /** The bytes of an answer read whole and hashed: [count, sha]. */
  static String[] readAll(InputStream in) throws IOException {
    MessageDigest d = sha();
    byte[] b = new byte[64 * 1024];
    long n = 0;
    try (in) {
      for (int r; (r = in.read(b)) >= 0; ) {
        d.update(b, 0, r);
        n += r;
      }
    }
    return new String[] {Long.toString(n), HexFormat.of().formatHex(d.digest())};
  }

  @Override
  public void close() throws Exception {
    engine.close();
    listener.close();
    upstream.stop(0);
    FilePagesFlowTest.Sink.GOT.clear();
  }
}
