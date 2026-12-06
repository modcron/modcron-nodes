// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A disabled trigger is stopped, for WebSocket In in connect mode: a disabled trigger closes its outbound connection
 * and does not make it again (neither by Reconnect nor as a failed trigger); enabling connects
 * anew. A small WebSocket server in the test, the real engine under the harness.
 */
class WebSocketInDisableEnableTest {
  ServerSocket remote;
  final List<Socket> open = new CopyOnWriteArrayList<>();
  final AtomicInteger accepted = new AtomicInteger();
  final AtomicInteger ended = new AtomicInteger();

  @BeforeEach
  void listen() throws Exception {
    remote = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
    Thread.ofVirtual()
        .start(() -> {
          while (!remote.isClosed()) {
            try {
              Socket s = remote.accept();
              Thread.ofVirtual().start(() -> serve(s));
            } catch (Exception e) {
              return;
            }
          }
        });
  }

  @AfterEach
  void close() throws Exception {
    for (Socket s : open) {
      s.close();
    }
    remote.close();
  }

  /** The handshake, then reads until the client has gone. */
  void serve(Socket s) {
    try {
      InputStream in = s.getInputStream();
      StringBuilder head = new StringBuilder();
      int ch;
      while (!head.toString().endsWith("\r\n\r\n") && (ch = in.read()) >= 0) {
        head.append((char) ch);
      }
      String key = null;
      for (String line : head.toString().split("\r\n")) {
        if (line.toLowerCase().startsWith("sec-websocket-key:")) {
          key = line.substring(line.indexOf(':') + 1).trim();
        }
      }
      String accept =
          Base64.getEncoder()
              .encodeToString(
                  MessageDigest.getInstance("SHA-1")
                      .digest(
                          (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
                              .getBytes(StandardCharsets.US_ASCII)));
      OutputStream out = s.getOutputStream();
      out.write(
          ("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  + "Sec-WebSocket-Accept: "
                  + accept
                  + "\r\n\r\n")
              .getBytes(StandardCharsets.US_ASCII));
      out.flush();
      open.add(s);
      accepted.incrementAndGet();
      while (in.read() >= 0) {
        // frames from the client: not looked at
      }
    } catch (Exception e) {
      // gone
    } finally {
      ended.incrementAndGet();
    }
  }

  /** The newest connection sends one text frame (short, unmasked, as a server does). */
  void say(String text) throws Exception {
    byte[] b = text.getBytes(StandardCharsets.UTF_8);
    OutputStream out = open.get(open.size() - 1).getOutputStream();
    out.write(0x81);
    out.write(b.length);
    out.write(b);
    out.flush();
  }

  NodeHarness harness(boolean reconnect) {
    return NodeHarness.of(WebSocketIn.class)
        .config(
            Map.of(
                "mode",
                "connect",
                "url",
                "ws://127.0.0.1:" + remote.getLocalPort() + "/feed",
                "reconnect",
                reconnect))
        .start();
  }

  static void await(String what, java.util.function.BooleanSupplier c) throws Exception {
    MqttNodesTest.awaitTrue(what, c);
  }

  @Test
  void aDisabledConnectingTriggerLetsGoAndDoesNotReconnectEvenWithReconnectOn() throws Exception {
    try (NodeHarness h = harness(true)) {
      await("connected", () -> accepted.get() == 1);
      say("one");
      assertThat(h.next("out").payload().path("payload").asString()).isEqualTo("one");

      h.disable();
      await("the remote end saw the connection close", () -> ended.get() == 1);
      Thread.sleep(2500); // longer than the first wait before a new try (1 s)
      assertThat(accepted.get()).as("no new connection while disabled").isEqualTo(1);
      assertThat(h.report().crashes()).isZero();

      h.enable();
      await("connected again", () -> accepted.get() == 2);
      say("two");
      assertThat(h.next("out").payload().path("payload").asString()).isEqualTo("two");
      assertThat(h.report().crashes()).isZero();
    }
  }

  @Test
  void aDisabledConnectingTriggerWithReconnectOffIsDisabledNotFailed() throws Exception {
    try (NodeHarness h = harness(false)) {
      await("connected", () -> accepted.get() == 1);

      h.disable();
      await("the remote end saw the connection close", () -> ended.get() == 1);
      h.expectNothing(Duration.ofMillis(1500));
      assertThat(h.report().status().toString()).as("not hard failed").doesNotContain("FAIL");
      assertThat(h.report().crashes()).as("the close it asked for is no crash").isZero();

      h.enable();
      await("connected again", () -> accepted.get() == 2);
      say("back");
      assertThat(h.next("out").payload().path("payload").asString()).isEqualTo("back");
    }
  }
}
