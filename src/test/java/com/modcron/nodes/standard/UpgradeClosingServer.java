// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A stand-in remote server on this machine that, as Node.js servers listening for upgrades do
 * (Node-RED among them), closes the connection with no answer when a request offers an upgrade (an
 * {@code Upgrade:} header), and answers any other request normally: 200 with "{@code <version>
 * <bytes> <sha>}" of the request line's version and the body it received. One request per
 * connection.
 */
final class UpgradeClosingServer implements AutoCloseable {
  private final ServerSocket server;
  private final Thread acceptor;

  /** Requests closed on for offering an upgrade. */
  final AtomicInteger closedOnUpgrade = new AtomicInteger();

  /** What the answered requests were: "METHOD path version". */
  final List<String> answered = new CopyOnWriteArrayList<>();

  UpgradeClosingServer() throws IOException {
    server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    acceptor = Thread.ofVirtual().start(this::accept);
  }

  String base() {
    return "http://127.0.0.1:" + server.getLocalPort();
  }

  private void accept() {
    while (!server.isClosed()) {
      try {
        Socket s = server.accept();
        Thread.ofVirtual().start(() -> serve(s));
      } catch (IOException e) {
        return; // closed
      }
    }
  }

  private void serve(Socket s) {
    try (s) {
      s.setSoTimeout(30_000);
      InputStream in = new BufferedInputStream(s.getInputStream());
      String requestLine = line(in);
      if (requestLine == null) return;
      long length = -1;
      boolean chunked = false;
      boolean upgrade = false;
      for (String h = line(in); h != null && !h.isEmpty(); h = line(in)) {
        int colon = h.indexOf(':');
        if (colon < 0) continue;
        String name = h.substring(0, colon).strip().toLowerCase(Locale.ROOT);
        String value = h.substring(colon + 1).strip();
        switch (name) {
          case "upgrade" -> upgrade = true;
          case "content-length" -> length = Long.parseLong(value);
          case "transfer-encoding" -> chunked = value.toLowerCase(Locale.ROOT).contains("chunked");
          default -> {}
        }
      }
      if (upgrade) {
        closedOnUpgrade.incrementAndGet();
        return; // as Node.js does with an upgrade nobody takes: the socket goes, no bytes
      }
      MessageDigest sha = MessageDigest.getInstance("SHA-256");
      long n = chunked ? readChunked(in, sha) : read(in, Math.max(0, length), sha);
      String[] parts = requestLine.split(" ");
      answered.add(requestLine);
      byte[] body =
          (parts[parts.length - 1] + " " + n + " " + HexFormat.of().formatHex(sha.digest()))
              .getBytes(StandardCharsets.UTF_8);
      OutputStream out = s.getOutputStream();
      out.write(
          ("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: "
                  + body.length
                  + "\r\nConnection: close\r\n\r\n")
              .getBytes(StandardCharsets.ISO_8859_1));
      out.write(body);
      out.flush();
    } catch (Exception e) {
      // the client went: nothing to answer
    }
  }

  private static long read(InputStream in, long n, MessageDigest sha) throws IOException {
    byte[] b = new byte[64 * 1024];
    long left = n;
    while (left > 0) {
      int r = in.read(b, 0, (int) Math.min(b.length, left));
      if (r < 0) throw new IOException("the body ended early");
      sha.update(b, 0, r);
      left -= r;
    }
    return n;
  }

  private static long readChunked(InputStream in, MessageDigest sha) throws IOException {
    long total = 0;
    while (true) {
      String size = line(in);
      if (size == null) throw new IOException("the body ended early");
      int semi = size.indexOf(';');
      long n = Long.parseLong((semi < 0 ? size : size.substring(0, semi)).strip(), 16);
      if (n == 0) {
        while (true) {
          String trailer = line(in);
          if (trailer == null || trailer.isEmpty()) return total;
        }
      }
      total += read(in, n, sha);
      line(in); // the CRLF after the chunk
    }
  }

  private static String line(InputStream in) throws IOException {
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    int c;
    while ((c = in.read()) >= 0) {
      if (c == '\n') break;
      if (c != '\r') b.write(c);
    }
    if (c < 0 && b.size() == 0) return null;
    return b.toString(StandardCharsets.ISO_8859_1);
  }

  @Override
  public void close() throws IOException {
    server.close();
    acceptor.interrupt();
  }
}
