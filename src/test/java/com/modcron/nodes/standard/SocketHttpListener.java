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
      int length = Integer.parseInt(headers.getOrDefault("content-length", List.of("0")).getFirst());
      byte[] body = in.readNBytes(length);
      String target = parts[1];
      String path = target.contains("?") ? target.substring(0, target.indexOf('?')) : target;
      HttpHandler handler = routes.get(parts[0] + " " + path);
      if (handler == null) handler = routes.get("* " + path);
      Reply reply = new Reply(socket);
      if (handler == null) {
        reply.send(HttpReply.text(404, "Not found."));
        return;
      }
      List<String> type = headers.get("content-type");
      handler.handle(
          new HttpRequest(
              parts[0], path, Map.of(), headers, type == null ? null : type.getFirst(), body),
          reply);
    } catch (IOException | RuntimeException e) {
      try {
        socket.close();
      } catch (IOException ignored) {
        // gone
      }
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
      } catch (IOException e) {
        // the caller went away
      }
      return true;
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
