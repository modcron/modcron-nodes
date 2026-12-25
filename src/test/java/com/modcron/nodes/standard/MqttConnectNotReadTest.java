// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.DoubleSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A kept session's broker that sends the waiting message right after CONNACK (as Mosquitto does),
 * while this server has no room for it: the message is not read while the connection is still
 * being made. That is a message not read, said as one: not a broker that cannot be reached, no
 * second connect "already in progress", and the client stays at MQTT 3.1.1.
 */
class MqttConnectNotReadTest {

  /**
   * A broker stand-in: every CONNECT gets an accepted CONNACK with the session present and, at
   * once after it, a QoS 1 PUBLISH of {@code bodyBytes} on plant/a (the kept message). SUBSCRIBE
   * is granted, PINGREQ answered. It records each CONNECT's protocol level.
   */
  static final class AtOnceBroker implements AutoCloseable {
    final ServerSocket server;
    final int bodyBytes;
    final List<Integer> levels = new CopyOnWriteArrayList<>();
    final List<Long> connectTimes = new CopyOnWriteArrayList<>();

    AtOnceBroker(int bodyBytes) throws IOException {
      this.server = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
      this.bodyBytes = bodyBytes;
      Thread.ofVirtual().start(this::acceptLoop);
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    private void acceptLoop() {
      try {
        while (!server.isClosed()) {
          Socket s = server.accept();
          Thread.ofVirtual().start(() -> serve(s));
        }
      } catch (IOException e) {
        // closed
      }
    }

    private static byte[] body(InputStream in) throws IOException {
      int length = 0;
      int shift = 0;
      int b;
      do {
        b = in.read();
        if (b < 0) {
          throw new IOException("closed");
        }
        length |= (b & 0x7f) << shift;
        shift += 7;
      } while ((b & 0x80) != 0);
      return in.readNBytes(length);
    }

    private void serve(Socket s) {
      try (s) {
        InputStream in = s.getInputStream();
        OutputStream out = s.getOutputStream();
        if (in.read() < 0) {
          return; // CONNECT
        }
        byte[] connect = body(in);
        // variable header: protocol name (2 + n bytes), then the protocol level
        int nameLength = (connect[0] & 0xff) << 8 | connect[1] & 0xff;
        levels.add(connect[2 + nameLength] & 0xff);
        connectTimes.add(System.nanoTime());
        out.write(new byte[] {0x20, 0x02, 0x01, 0x00}); // CONNACK: session present, accepted
        out.write(MqttReadGateTest.publish("plant/a", 1, bodyBytes)); // the kept message, at once
        out.flush();
        while (true) {
          int first = in.read();
          if (first < 0) {
            return;
          }
          int type = first >> 4;
          byte[] b = body(in);
          if (type == 8) { // SUBSCRIBE: grant one filter at QoS 1
            out.write(new byte[] {(byte) 0x90, 0x03, b[0], b[1], 0x01});
            out.flush();
          } else if (type == 12) { // PINGREQ
            out.write(new byte[] {(byte) 0xd0, 0x00});
            out.flush();
          }
        }
      } catch (IOException e) {
        // the connection ended
      }
    }

    @Override
    public void close() throws IOException {
      server.close();
    }
  }

  DoubleSupplier savedJitter;
  AtOnceBroker broker;
  MqttIn node;
  TestHost<MqttIn.Config> host;

  @BeforeEach
  void start() throws Exception {
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 50;
    MqttShared.jitter = () -> 1.0;
    broker = new AtOnceBroker(20 * 1024);
  }

  @AfterEach
  void stop() throws Exception {
    if (node != null) {
      node.stop(host);
    }
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  @Test
  void aMessageNotReadRightAfterConnackIsSaidAsNotReadAndKeepsMqtt311() throws Exception {
    var share = new MqttNotReadLossTest.CountedShare(64 * 1024);
    share.used.set(64 * 1024); // other connections hold it all: the kept message is never read
    host =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }
        };
    host.services.put("b", new MqttBroker(broker.url(), "at-once", null, null, null, null, true));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue("connected 5 times", () -> broker.levels.size() >= 5);
    String what = "levels " + broker.levels + ", alarms " + host.alarms + ", log " + host.logLines;
    assertThat(broker.levels).as("MQTT 3.1.1 at every connect: " + what).containsOnly(4);
    assertThat(host.alarms).as("not a broker not reached: " + what).noneMatch(a -> a.startsWith("Not connected"));
    assertThat(host.logLines).as("no second connect in progress: " + what).noneMatch(l -> l.contains("already in progress"));
    assertThat(host.alarm).as(what).contains("was not read");
    // the waits between the connections are the not-read ones (1, 2, 4 ... units of 50 ms, at most 60
    // units), not a broker's back-off of seconds after a connect that "timed out"
    List<Long> t = broker.connectTimes;
    long longest = 0;
    for (int i = 1; i < t.size(); i++) {
      longest = Math.max(longest, (t.get(i) - t.get(i - 1)) / 1_000_000);
    }
    assertThat(longest).as("the longest wait between connections (ms): " + what).isLessThan(5_000);
  }
}
