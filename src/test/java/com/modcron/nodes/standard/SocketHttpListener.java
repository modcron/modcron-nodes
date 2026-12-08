// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.spi.HttpListener;
import com.modcron.node.HttpHandler;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.PendingReply;
import com.modcron.node.Registration;
import com.modcron.node.ReplyBody;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A stand-in for the server's HTTP listener for flows, on a real socket of this machine: one
 * request per connection (HTTP/1.1, then closed), answered whole or as a stream (chunked, or with a
 * length), each flush on the wire at once; an aborted answer is a connection closed with no last
 * chunk. Routes by method and path only; requests to no route get 404.
 */
final class SocketHttpListener implements HttpListener, AutoCloseable {
  private final ServerSocket server;
  private final Map<String, HttpHandler> routes = new ConcurrentHashMap<>();
  private final Thread acceptor;

  SocketHttpListener() throws IOException {
    server = new ServerSocket(0, 200, InetAddress.getLoopbackAddress());
    acceptor = Thread.ofVirtual().start(this::accept);
  }

  int port() {
    return server.getLocalPort();
  }

  String base() {
    return "http://127.0.0.1:" + port();
  }

  boolean hasAnyRoute() {
    return !routes.isEmpty();
  }

  /** The query of a request target, decoded; a name given twice keeps its last value. */
  static Map<String, String> queryOf(String target) {
    var query = new java.util.LinkedHashMap<String, String>();
    int q = target.indexOf('?');
    if (q < 0) return query;
    for (String pair : target.substring(q + 1).split("&")) {
      if (pair.isEmpty()) continue;
      int eq = pair.indexOf('=');
      String name = eq < 0 ? pair : pair.substring(0, eq);
      String value = eq < 0 ? "" : pair.substring(eq + 1);
      query.put(
          java.net.URLDecoder.decode(name, java.nio.charset.StandardCharsets.UTF_8),
          java.net.URLDecoder.decode(value, java.nio.charset.StandardCharsets.UTF_8));
    }
    return query;
  }

  boolean hasRoute(String path) {
    return routes.keySet().stream().anyMatch(k -> k.endsWith(" " + path));
  }

  @Override
  public Registration register(Route route, HttpHandler handler) {
    String key = route.method() + " " + route.path();
    if (routes.putIfAbsent(key, handler) != null) {
      throw new IllegalStateException("The path " + route.path() + " is already taken");
    }
    return () -> routes.remove(key, handler);
  }

  @Override
  public void close() throws IOException {
    server.close();
    acceptor.interrupt();
  }

  private void accept() {
    while (!server.isClosed()) {
      try {
        Socket s = server.accept();
        Thread.ofVirtual().start(() -> serve(s));
      } catch (IOException e) {
        return;
      }
    }
  }

  private void serve(Socket socket) {
    try {
      InputStream in = new BufferedInputStream(socket.getInputStream());
      String requestLine = line(in);
      if (requestLine == null) {
        socket.close();
        return;
      }
      String[] parts = requestLine.split(" ");
      Map<String, List<String>> headers = new LinkedHashMap<>();
      for (String h; (h = line(in)) != null && !h.isEmpty(); ) {
        int c = h.indexOf(':');
        headers
            .computeIfAbsent(h.substring(0, c).strip().toLowerCase(Locale.ROOT), k -> new ArrayList<>())
            .add(h.substring(c + 1).strip());
      }
      List<String> said = headers.get("content-length");
      long length = said == null ? -1 : Long.parseLong(said.getFirst()); // -1: until the sender closes
      String target = parts[1];
      String path = target.contains("?") ? target.substring(0, target.indexOf('?')) : target;
      // as the server's listener: the exact path, else the longest wildcard prefix (no decoding
      // here: the tests send plain paths)
      var match =
          com.modcron.engine.spi.HttpPaths.match(
              path,
              p -> {
                HttpHandler h = routes.get(parts[0] + " " + p);
                return h != null ? h : routes.get("* " + p);
              });
      HttpHandler handler = match == null ? null : match.handler();
      String rest = match == null ? null : match.rest(path);
      String url = "http://127.0.0.1:" + server.getLocalPort() + target;
      Reply reply = new Reply(socket);
      List<String> type = headers.get("content-type");
      String contentType = type == null ? null : type.getFirst();
      if (handler instanceof com.modcron.engine.spi.StreamingBody streaming) {
        // the body unread, at the sender's pace: its length, or until the sender shuts its side
        // one reader at a time: the flow's, and the drain after an early answer
        InputStream body = new Bounded(in, length < 0 ? Long.MAX_VALUE : length);
        reply.unread = body;
        streaming.handleStreaming(
            new HttpRequest(parts[0], path, queryOf(target), headers, contentType, null, rest, url),
            body,
            reply);
        return;
      }
      byte[] body = in.readNBytes((int) Math.max(0, length));
      if (handler == null) {
        reply.send(HttpReply.text(404, "Not found."));
        return;
      }
      handler.handle(
          new HttpRequest(parts[0], path, queryOf(target), headers, contentType, body, rest, url), reply);
    } catch (IOException | RuntimeException e) {
      try {
        socket.close();
      } catch (IOException ignored) {
        // gone
      }
    }
  }

  /** The first {@code left} bytes of a stream. */
  static final class Bounded extends InputStream {
    private final InputStream in;
    private long left;

    private final boolean unbounded;

    Bounded(InputStream in, long left) {
      this.in = in;
      this.left = left;
      this.unbounded = left == Long.MAX_VALUE;
    }

    @Override
    public int read() throws IOException {
      byte[] one = new byte[1];
      return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public synchronized int read(byte[] b, int off, int len) throws IOException {
      if (left <= 0) return -1;
      int r = in.read(b, off, (int) Math.min(len, left));
      if (r < 0 && unbounded) {
        left = 0;
        return -1;
      }
      if (r < 0) throw new java.io.EOFException("the sender closed with " + left + " bytes to come");
      left -= r;
      return r;
    }
  }

  private static String line(InputStream in) throws IOException {
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    for (int c; (c = in.read()) != -1; ) {
      if (c == '\n') {
        String s = b.toString(StandardCharsets.ISO_8859_1);
        return s.endsWith("\r") ? s.substring(0, s.length() - 1) : s;
      }
      b.write(c);
    }
    return b.size() == 0 ? null : b.toString(StandardCharsets.ISO_8859_1);
  }

  /** One request's answer: whole, or opened as a stream. */
  static final class Reply implements PendingReply {
    private final Socket socket;
    private final AtomicBoolean answered = new AtomicBoolean();

    /** A body handed on unread: what is left of it is read off before closing, as a listener does. */
    volatile InputStream unread;

    Reply(Socket socket) {
      this.socket = socket;
    }

    @Override
    public boolean send(HttpReply r) {
      if (!answered.compareAndSet(false, true)) return false;
      try (socket) {
        OutputStream out = socket.getOutputStream();
        byte[] body = r.body();
        StringBuilder head = new StringBuilder("HTTP/1.1 " + r.status() + " X\r\n");
        r.headers().forEach((k, v) -> head.append(k).append(": ").append(v).append("\r\n"));
        head.append("Content-Length: ").append(body.length).append("\r\nConnection: close\r\n\r\n");
        out.write(head.toString().getBytes(StandardCharsets.ISO_8859_1));
        out.write(body);
        out.flush();
        drain();
      } catch (IOException e) {
        // the caller went away
      }
      return true;
    }

    /**
     * Reads off what is left of an unread body (for a few seconds at most), so the sender gets
     * the answer rather than a reset.
     */
    private void drain() {
      InputStream b = unread;
      if (b == null) return;
      try {
        socket.shutdownOutput(); // the answer is complete on the wire before what is left is read
        socket.setSoTimeout(2_000);
        long until = System.nanoTime() + 5_000_000_000L;
        byte[] skip = new byte[64 * 1024];
        while (System.nanoTime() < until) {
          try {
            if (b.read(skip) < 0) break;
          } catch (java.net.SocketTimeoutException e) {
            break; // the sender stalls: closed below
          }
        }
      } catch (IOException e) {
        // gone, or stalled: closed below
      }
    }

    @Override
    public boolean isOpen() {
      return !answered.get() && !socket.isClosed();
    }

    @Override
    public ReplyBody open(int status, Map<String, List<String>> headers, long length)
        throws IOException {
      if (!answered.compareAndSet(false, true)) throw new IOException("already answered");
      OutputStream raw = socket.getOutputStream();
      StringBuilder head = new StringBuilder("HTTP/1.1 " + status + " X\r\n");
      headers.forEach(
          (k, vs) -> {
            if (!StreamedHead.hopByHop(k) && !k.equalsIgnoreCase("content-length"))
              vs.forEach(v -> head.append(k).append(": ").append(v).append("\r\n"));
          });
      boolean chunked = length < 0;
      head.append(chunked ? "Transfer-Encoding: chunked\r\n" : "Content-Length: " + length + "\r\n");
      head.append("Connection: close\r\n\r\n");
      raw.write(head.toString().getBytes(StandardCharsets.ISO_8859_1));
      raw.flush();
      return new ReplyBody() {
        @Override
        public void write(int b) throws IOException {
          write(new byte[] {(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
          if (len == 0) return;
          if (chunked)
            raw.write((Integer.toHexString(len) + "\r\n").getBytes(StandardCharsets.ISO_8859_1));
          raw.write(b, off, len);
          if (chunked) raw.write("\r\n".getBytes(StandardCharsets.ISO_8859_1));
        }

        @Override
        public void flush() throws IOException {
          raw.flush();
        }

        @Override
        public void close() throws IOException {
          try (socket) {
            if (chunked) raw.write("0\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
            raw.flush();
          }
        }

        @Override
        public void abort() {
          try {
            socket.setSoLinger(true, 0); // a reset: no clean end
            socket.close();
          } catch (IOException e) {
            // gone already
          }
        }
      };
    }
  }
}
