// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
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
import java.util.function.BooleanSupplier;
import java.util.function.DoubleSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * QoS 2 with 'Keep messages while away', the node stopped and started again (as at a server restart)
 * between the broker's PUBLISH and the flow taking the message. The broker has the PUBREC, so on the
 * next connection it sends only the PUBREL, never the message again: the node must still have it.
 */
class MqttQos2RestartTest {
  /**
   * A broker stand-in with one kept session and one QoS 2 message (packet id 9, on plant/q1): the
   * PUBLISH at the first connect, only its PUBREL at every later one. SUBSCRIBE is granted at the
   * QoS asked for, PINGREQ answered.
   */
  static final class OneQos2MessageBroker implements AutoCloseable {
    private static final byte[] PUBREL = {0x62, 0x02, 0x00, 0x09};

    final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    final AtomicInteger connects = new AtomicInteger();
    /** Each PUBREC received, as "connect number:packet id" (connect numbers from 1). */
    final List<String> pubrecs = new CopyOnWriteArrayList<>();
    /** Each PUBCOMP received, as "connect number:packet id". */
    final List<String> pubcomps = new CopyOnWriteArrayList<>();
    /** Whether the PUBREC of the first connection is answered with the PUBREL there. */
    volatile boolean pubrelAtOnce = true;
    private volatile Socket current;

    OneQos2MessageBroker() throws IOException {
      Thread.ofVirtual().start(this::acceptLoop);
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    /** Ends the connection, as a network loss does for the client. */
    void cut() throws IOException {
      current.close();
    }

    private void acceptLoop() {
      try {
        while (true) {
          Socket s = server.accept();
          Thread.ofVirtual().start(() -> serve(s));
        }
      } catch (IOException e) {
        // closed
      }
    }

    private void serve(Socket s) {
      try (s) {
        InputStream in = s.getInputStream();
        OutputStream out = s.getOutputStream();
        int number = 0;
        while (true) {
          int first = in.read();
          if (first < 0) {
            return;
          }
          byte[] b = body(in);
          switch (first >> 4) {
            case 1 -> { // CONNECT: CONNACK with the session present, and what the session has
              number = connects.incrementAndGet();
              current = s;
              out.write(new byte[] {0x20, 0x02, 0x01, 0x00});
              out.write(number == 1 ? publish() : PUBREL);
            }
            case 5 -> { // PUBREC
              pubrecs.add(number + ":" + id(b));
              if (pubrelAtOnce) {
                out.write(PUBREL);
              }
            }
            case 7 -> pubcomps.add(number + ":" + id(b));
            case 8 -> out.write(new byte[] {(byte) 0x90, 0x03, b[0], b[1], b[b.length - 1]});
            case 12 -> out.write(new byte[] {(byte) 0xd0, 0x00});
            default -> {}
          }
          out.flush();
        }
      } catch (IOException e) {
        // the connection ended
      }
    }

    private static byte[] publish() {
      byte[] topic = "plant/q1".getBytes(StandardCharsets.UTF_8);
      byte[] text = "kept".getBytes(StandardCharsets.UTF_8);
      var p = new ByteArrayOutputStream();
      p.write(0x34); // PUBLISH, QoS 2
      p.write(2 + topic.length + 2 + text.length);
      p.write(0);
      p.write(topic.length);
      p.writeBytes(topic);
      p.write(0);
      p.write(9);
      p.writeBytes(text);
      return p.toByteArray();
    }

    private static int id(byte[] b) {
      return (b[0] & 0xff) << 8 | b[1] & 0xff;
    }

    private static byte[] body(InputStream in) throws IOException {
      int length = 0;
      int shift = 0;
      int b;
      do {
        b = in.read();
        if (b < 0) {
          throw new EOFException();
        }
        length |= (b & 0x7f) << shift;
        shift += 7;
      } while ((b & 0x80) != 0);
      return in.readNBytes(length);
    }

    @Override
    public void close() throws IOException {
      server.close();
    }
  }

  /** The server's folder for the plugin, the same before and after the stop. */
  @TempDir java.nio.file.Path serverFolder;

  DoubleSupplier savedJitter;
  OneQos2MessageBroker broker;
  MqttIn node;
  TestHost<MqttIn.Config> host;

  @BeforeEach
  void start() throws Exception {
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 50;
    MqttShared.jitter = () -> 1.0;
    MqttQos2Store.serverFolder = h -> ((TestHost<?>) h).serverPluginData;
    broker = new OneQos2MessageBroker();
  }

  @AfterEach
  void stop() throws Exception {
    if (node != null) {
      node.stop(host);
    }
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    MqttQos2Store.serverFolder = h -> null;
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  /** The PUBREL came too: the node holds the message, the flow does not take it yet. */
  @Test
  void aQos2MessageWaitingForTheFlowIsHandedOverAfterTheNodeIsStoppedAndStartedAgain()
      throws Exception {
    startNode(true);
    MqttNodesTest.awaitTrue(
        "the message waits for the flow",
        () -> host.alarm != null && host.alarm.startsWith("waiting for the flow"));

    restartNode();

    assertHandedOverOnTheSecondConnection();
  }

  /** The PUBREL had not come yet: only the MQTT client has the message. */
  @Test
  void aQos2MessageReceivedButNotYetReleasedIsHandedOverAfterTheNodeIsStoppedAndStartedAgain()
      throws Exception {
    broker.pubrelAtOnce = false;
    startNode(false);
    MqttNodesTest.awaitTrue("the PUBREC", () -> broker.pubrecs.contains("1:9"));
    assertThat(host.emitted).as("not handed over before the PUBREL").isEmpty();

    restartNode();

    assertHandedOverOnTheSecondConnection();
  }

  /**
   * The same steps with the connection lost instead of the node stopped: the message is handed over
   * at the PUBREL sent again.
   */
  @Test
  void aQos2MessageReceivedButNotYetReleasedIsHandedOverAfterTheConnectionIsLost()
      throws Exception {
    broker.pubrelAtOnce = false;
    startNode(false);
    MqttNodesTest.awaitTrue("the PUBREC", () -> broker.pubrecs.contains("1:9"));

    broker.cut();

    assertHandedOverOnTheSecondConnection();
  }

  /** A new node on a new host, as after a restart; {@code busy}: its flow takes nothing. */
  private void startNode(boolean busy) throws Exception {
    host = new TestHost<>(new MqttIn.Config("b", "plant/#", 2, "text", 0));
    host.serverPluginData = serverFolder;
    host.services.put(
        "b", new MqttBroker(broker.url(), "qos2-restart", null, null, null, null, true));
    if (busy) {
      host.emitRefusal = new Overloaded(MqttWithoutLossTest.REASON);
    }
    node = new MqttIn();
    node.start(host);
  }

  private void restartNode() throws Exception {
    node.stop(host);
    MqttNodesTest.awaitTrue("the client gone", () -> MqttShared.openConnections() == 0);
    assertThat(host.emitted).as("not taken before the stop").isEmpty();
    assertThat(broker.pubcomps).as("not completed before the stop").isEmpty();
    startNode(false);
  }

  private void assertHandedOverOnTheSecondConnection() throws Exception {
    // the PUBREL sent again is answered in either case: with the message handed over, or without
    MqttNodesTest.awaitTrue("the PUBCOMP", () -> broker.pubcomps.contains("2:9"));
    waitFor(() -> !host.emitted.isEmpty(), 2_000);
    List<String> topics =
        host.emitted.stream()
            .map(e -> ((Message) e[1]).payload().path("topic").asString())
            .toList();
    assertThat(topics)
        .as(
            "handed over (at least once); connects %s, PUBRECs %s, PUBCOMPs %s, log %s",
            broker.connects, broker.pubrecs, broker.pubcomps, host.logLines)
        .contains("plant/q1");
  }

  private static void waitFor(BooleanSupplier condition, long millis) throws Exception {
    long end = System.nanoTime() + millis * 1_000_000;
    while (!condition.getAsBoolean() && System.nanoTime() < end) {
      Thread.sleep(20);
    }
  }
}
