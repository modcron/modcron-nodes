// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * A TCP peer inside the test's own process: each accepted connection is handed to a handler on its
 * own thread. It counts connections and keeps what it read, so a test can say what a node sent.
 */
final class StandInPeer implements AutoCloseable {
  static final String LOCAL = "127.0.0.1";

  /** What a connection does once accepted. */
  interface Handler {
    void serve(Socket socket, StandInPeer peer) throws Exception;
  }

  final ServerSocket server;
  final AtomicInteger accepted = new AtomicInteger();
  final List<Socket> sockets = new CopyOnWriteArrayList<>();
  private final ByteArrayOutputStream received = new ByteArrayOutputStream();

  StandInPeer(Handler handler) throws IOException {
    this(handler, 50, -1);
  }

  StandInPeer(Handler handler, int backlog, int receiveBuffer) throws IOException {
    server = new ServerSocket();
    if (receiveBuffer > 0) server.setReceiveBufferSize(receiveBuffer);
    server.bind(new java.net.InetSocketAddress(InetAddress.getByName(LOCAL), 0), backlog);
    Thread.ofPlatform()
        .daemon()
        .start(
            () -> {
              while (!server.isClosed()) {
                try {
                  Socket s = server.accept();
                  accepted.incrementAndGet();
                  sockets.add(s);
                  Thread.ofPlatform()
                      .daemon()
                      .start(
                          () -> {
                            try (s) {
                              handler.serve(s, this);
                            } catch (Exception e) {
                              // the node went, or the test ended
                            }
                          });
                } catch (IOException e) {
                  return;
                }
              }
            });
  }

  int port() {
    return server.getLocalPort();
  }

  /** Reads what the node sends, forever; answers each chunk with {@code reply} (null: no answer). */
  static StandInPeer answering(Function<byte[], byte[]> reply) throws IOException {
    return new StandInPeer(
        (s, peer) -> {
          InputStream in = s.getInputStream();
          OutputStream out = s.getOutputStream();
          byte[] b = new byte[64 * 1024];
          int n;
          while ((n = in.read(b)) >= 0) {
            byte[] chunk = java.util.Arrays.copyOf(b, n);
            peer.record(chunk);
            byte[] r = reply.apply(chunk);
            if (r != null) {
              out.write(r);
              out.flush();
            }
          }
        });
  }

  /** Reads and keeps everything, answers nothing. */
  static StandInPeer collecting() throws IOException {
    return answering(c -> null);
  }

  /** Answers the first chunk with {@code answer}, then closes the connection. */
  static StandInPeer answeringOnceThenClosing(byte[] answer) throws IOException {
    return new StandInPeer(
        (s, peer) -> {
          byte[] b = new byte[4096];
          int n = s.getInputStream().read(b);
          if (n > 0) peer.record(java.util.Arrays.copyOf(b, n));
          s.getOutputStream().write(answer);
          s.getOutputStream().flush();
          Thread.sleep(100); // let the node read before the close
        });
  }

  /** Reads what is sent and never answers or closes. */
  static StandInPeer silent() throws IOException {
    return collecting();
  }

  synchronized void record(byte[] chunk) {
    received.writeBytes(chunk);
    notifyAll();
  }

  synchronized byte[] received() {
    return received.toByteArray();
  }

  /** Waits (up to 5 s) until this many bytes have arrived, then returns everything received. */
  synchronized byte[] awaitBytes(int n) throws InterruptedException {
    long end = System.nanoTime() + 5_000_000_000L;
    while (received.size() < n) {
      long left = end - System.nanoTime();
      if (left <= 0) break;
      wait(Math.max(1, left / 1_000_000));
    }
    return received.toByteArray();
  }

  static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.ISO_8859_1);
  }

  static String text(byte[] b) {
    return new String(b, StandardCharsets.ISO_8859_1);
  }

  @Override
  public void close() throws IOException {
    server.close();
    for (Socket s : sockets) {
      try {
        s.close();
      } catch (IOException ignored) {
        // closing anyway
      }
    }
  }
}
