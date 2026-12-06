// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * A node stopped while its connection's SUBSCRIBE waits for the SUBACK must end the
 * connection. Paho turns the interrupt into an MqttException and clears it; the loop then waited on
 * a lost connection for ever, its client still connected (a second client after a quick disable and
 * enable: the MqttDisableEnableTest flake).
 */
class MqttCloseTest {

  /** A broker that accepts the connection and then never answers a SUBSCRIBE. */
  static final class SilentOnSubscribe implements AutoCloseable {
    final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    final AtomicInteger subscribes = new AtomicInteger();
    final AtomicInteger open = new AtomicInteger();

    SilentOnSubscribe() throws IOException {
      Thread.ofVirtual()
          .start(() -> {
            try {
              while (!server.isClosed()) {
                Socket s = server.accept();
                Thread.ofVirtual().start(() -> serve(s));
              }
            } catch (IOException e) {
              // closed
            }
          });
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    private void serve(Socket s) {
      open.incrementAndGet();
      try (s) {
        var in = s.getInputStream();
        var out = s.getOutputStream();
        while (true) {
          int type = in.read();
          if (type < 0) return;
          int length = 0, shift = 0, b;
          do {
            b = in.read();
            if (b < 0) return;
            length |= (b & 0x7f) << shift;
            shift += 7;
          } while ((b & 0x80) != 0);
          in.readNBytes(length);
          switch (type >> 4) {
            case 1 -> out.write(new byte[] {0x20, 0x02, 0x00, 0x00}); // CONNACK
            case 8 -> subscribes.incrementAndGet(); // SUBSCRIBE: no SUBACK, ever
            case 12 -> out.write(new byte[] {(byte) 0xd0, 0x00}); // PINGRESP
            default -> {}
          }
          out.flush();
        }
      } catch (IOException e) {
        // the client went
      } finally {
        open.decrementAndGet();
      }
    }

    @Override
    public void close() throws IOException {
      server.close();
    }
  }

  @Test
  void aNodeStoppedWhileItsSubscribeWaitsEndsTheConnection() throws Exception {
    try (var broker = new SilentOnSubscribe()) {
      var link =
          MqttShared.open(
              new MqttShared.Settings(broker.url(), "c-silent", null, null),
              0,
              new MqttFlappingTest.Log());
      link.subscribe("a/#", 0, in -> {});
      MqttFlappingTest.await("subscribing", () -> broker.subscribes.get() >= 1);
      long t0 = System.nanoTime();
      link.close();
      MqttFlappingTest.await("its thread ends", link::ended);
      assertThat((System.nanoTime() - t0) / 1_000_000)
          .as("well before the subscribe's 15 s")
          .isLessThan(5_000);
      MqttFlappingTest.await("the broker sees the client go", () -> broker.open.get() == 0);
      assertThat(MqttShared.openConnections()).isZero();
    }
  }
}
