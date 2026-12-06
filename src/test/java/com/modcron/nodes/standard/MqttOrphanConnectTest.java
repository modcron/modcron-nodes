// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Deterministic: a link closed while its connection is still connecting leaves a Paho
 * client nobody owns: {@code shutdownClient()} calls {@code close(true)}, which Paho refuses with
 * "Connect already in progress" (32110), and that is swallowed. The orphan's CONNECT still reaches
 * the broker; with the same client id the broker takes the session over from the live connection of
 * the next link, which loses its connection and subscription and reconnects only after the
 * back-off. A message published in that window is lost although the node had shown connected and
 * subscribed.
 *
 * <p>A proxy in front of the broker holds the first connection's bytes (its CONNECT) until the test
 * lets them through, so the orphan always connects after the next link has subscribed.
 */
class MqttOrphanConnectTest {
  static final String ID = "orphan-test";
  static final String TOPIC = "sensors/#";

  EmbeddedBroker broker;
  GateProxy proxy;
  MqttClient publisher;

  @BeforeEach
  void start() throws Exception {
    broker = new EmbeddedBroker();
    proxy = new GateProxy(broker.port);
    publisher = new MqttClient(broker.url(), "publisher", new MemoryPersistence());
    publisher.connect();
  }

  @AfterEach
  void stop() throws Exception {
    proxy.release();
    publisher.disconnect();
    publisher.close();
    proxy.close();
    broker.close();
  }

  @Test
  void aLinkClosedWhileConnectingDoesNotTakeTheSessionFromTheNextLink() throws Exception {
    var settings = new MqttShared.Settings(proxy.url(), ID, null, null);
    var events = new MqttShared.Events() {};

    // 1. the first link connects; its CONNECT is held by the proxy, so it stays connecting
    MqttShared.Link first = MqttShared.open(settings, 0, events);
    first.subscribe(TOPIC, 1, in -> {});
    proxy.awaitHeld();
    // the first one's CONNECT reaches the broker 1.5 s after it was sent, as a CONNECT already on
    // the wire would (within the 3 s the next connection waits for it to resolve)
    long releaseAt = System.currentTimeMillis() + 1500;
    Thread.ofVirtual()
        .start(() -> {
          try {
            Thread.sleep(1500);
          } catch (InterruptedException e) {
            // release anyway
          }
          proxy.release();
        });

    // 2. it is closed while connecting (a quick disable/enable, a redeploy)
    first.close();

    // 3. the next link with the same settings
    var got = new LinkedBlockingQueue<String>();
    MqttShared.Link second = MqttShared.open(settings, 0, events);
    try {
      second.subscribe(TOPIC, 1, in -> got.add(new String(in.payload(), StandardCharsets.UTF_8)));
      MqttNodesTest.awaitTrue(
          "connected and subscribed",
          () -> second.connected() && broker.subscriptions().contains(ID + ": " + TOPIC));

      // 4. the node shows connected and subscribed; a message published after the first link's
      // CONNECT has reached the broker must still arrive
      long wait = releaseAt + 300 - System.currentTimeMillis();
      if (wait > 0) {
        Thread.sleep(wait);
      }
      publisher.publish("sensors/a", "lost?".getBytes(StandardCharsets.UTF_8), 1, false);
      assertThat(got.poll(700, TimeUnit.MILLISECONDS))
          .as(
              "published once the node was connected and subscribed (broker clients now: "
                  + broker.clientIds()
                  + ", subscriptions: "
                  + broker.subscriptions()
                  + ")")
          .isEqualTo("lost?");
    } finally {
      second.close();
    }
  }

  /**
   * Past the bound: the first link's CONNECT is held 4.5 s, longer than the 3 s
   * the next connection waits for it. The first client is forced closed, said in one warning
   * (counted), the next one connects; when the broker takes the old CONNECT, the next one is taken
   * over and its loss is said as any lost connection (its links hear lost and retrying), then it
   * reconnects and subscribes again, and a message published after that arrives. Never silent.
   */
  @Test
  void aConnectHeldPastTheBoundIsSaidAndTheNextLinkRecovers() throws Exception {
    var settings = new MqttShared.Settings(proxy.url(), ID, null, null);
    MqttShared.Link first = MqttShared.open(settings, 0, new MqttShared.Events() {});
    first.subscribe(TOPIC, 1, in -> {});
    proxy.awaitHeld();
    int warned = MqttShared.PENDING_AT_BROKER.get();
    Thread.ofVirtual()
        .start(() -> {
          try {
            Thread.sleep(4_500);
          } catch (InterruptedException e) {
            // release anyway
          }
          proxy.release();
        });
    first.close();
    var lost = new java.util.concurrent.atomic.AtomicInteger();
    var got = new LinkedBlockingQueue<String>();
    MqttShared.Link second =
        MqttShared.open(
            settings,
            0,
            new MqttShared.Events() {
              @Override
              public void lost(String why) {
                lost.incrementAndGet();
              }
            });
    try {
      second.subscribe(TOPIC, 1, in -> got.add(new String(in.payload(), StandardCharsets.UTF_8)));
      MqttNodesTest.awaitTrue(
          "warned that the earlier connection may be pending",
          () -> MqttShared.PENDING_AT_BROKER.get() > warned);
      MqttNodesTest.awaitTrue("the take-over is said as a lost connection", () -> lost.get() > 0);
      MqttNodesTest.awaitTrue(
          "connected and subscribed again",
          () -> second.connected() && broker.subscriptions().contains(ID + ": " + TOPIC));
      Thread.sleep(300);
      publisher.publish("sensors/a", "after".getBytes(StandardCharsets.UTF_8), 1, false);
      assertThat(got.poll(2, TimeUnit.SECONDS)).isEqualTo("after");
    } finally {
      second.close();
    }
  }

  /** Forwards TCP to the broker; holds the client-to-broker bytes of the first connection. */
  static final class GateProxy implements AutoCloseable {
    final ServerSocket server;
    final int target;
    final CountDownLatch gate = new CountDownLatch(1);
    final CountDownLatch held = new CountDownLatch(1);
    final AtomicInteger connections = new AtomicInteger();
    final List<Socket> sockets = new CopyOnWriteArrayList<>();

    GateProxy(int target) throws IOException {
      this.target = target;
      server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
      Thread.ofVirtual().start(this::accept);
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    void awaitHeld() throws InterruptedException {
      assertThat(held.await(10, TimeUnit.SECONDS))
          .as("first connection reached the proxy")
          .isTrue();
    }

    void release() {
      gate.countDown();
    }

    private void accept() {
      try {
        while (true) {
          Socket in = server.accept();
          Socket out = new Socket(InetAddress.getLoopbackAddress(), target);
          sockets.add(in);
          sockets.add(out);
          boolean gated = connections.incrementAndGet() == 1;
          Thread.ofVirtual().start(() -> pump(in, out, gated));
          Thread.ofVirtual().start(() -> pump(out, in, false));
        }
      } catch (IOException e) {
        // closed
      }
    }

    private void pump(Socket from, Socket to, boolean gated) {
      try (InputStream i = from.getInputStream();
          OutputStream o = to.getOutputStream()) {
        byte[] buf = new byte[8192];
        boolean first = true;
        int n;
        while ((n = i.read(buf)) >= 0) {
          if (gated && first) {
            held.countDown();
            gate.await();
          }
          first = false;
          o.write(buf, 0, n);
          o.flush();
        }
      } catch (IOException | InterruptedException e) {
        // one side closed
      } finally {
        try {
          from.close();
          to.close();
        } catch (IOException e) {
          // nothing
        }
      }
    }

    @Override
    public void close() throws IOException {
      server.close();
      for (Socket s : sockets) {
        s.close();
      }
    }
  }
}
