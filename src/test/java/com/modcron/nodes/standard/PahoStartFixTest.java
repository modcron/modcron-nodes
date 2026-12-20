// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.JarFile;
import java.util.function.DoubleSupplier;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.internal.CommsReceiver;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Our copies of Paho's {@code CommsReceiver}, {@code CommsSender} and {@code CommsCallback}
 * (src/main/java/org/eclipse/paho/...): Paho 1.2.5's {@code start()} waits for ever when the thread
 * it started has already run and ended, leaving the connect thread ("MQTT Con") spinning for good
 * (Paho issue #850, eclipse-paho/paho.mqtt.java). That happens whenever a connection is closed
 * the moment it opens: by a broker or proxy that accepts and drops, or by a stop.
 */
class PahoStartFixTest {
  /** The Paho release our copies were taken from, and its classes they replace (SHA-256). */
  static final String PAHO_VERSION = "1.2.5";

  static final Map<String, String> ORIGINALS =
      Map.of(
          "CommsReceiver", "68778584b7b2844708e50dee42a2482ae4f12d38b9991f21ee95917fd234a236",
          "CommsReceiver$State", "b0f177ec780c135770992b746ad79140780626ffe8d3e4e3d9dc30d99a66d190",
          "CommsSender", "e79b5aab224f711bc987ef337202774487ce2f7ed9365584832376535f3b86da",
          "CommsSender$State", "2f6aa740cbcf1d0a1a874f6f572e79e3b04445c9a25e0f5008d2b8be17ba5705",
          "CommsCallback", "173ea176588f63afe16716c83e32c96f4ec28ba68486d40c68e15816ca3528ef",
          "CommsCallback$State", "6c9752f4e8e66d931631369d9c3fee8fbf662f0e4791b60c307bde6aca04bcb4",
          "wire/MqttInputStream", "f2b3046908e0e94f675bd18c230bf0ffd2db851ca1e22f363d1abbcdc0ed620e",
          "wire/MqttPublish", "09a5e27b26dc58b6286974cb3d4824428243ff532d57d134ada022dd8ca36ae6",
          "../MqttMessage", "26f16d0c5b47dbf99cc9d2d975613f7fc17a9e19c06effb5b44a805d9e288743",
          "websocket/WebSocketReceiver", "c5e885c64bc9ae8c2a3e636e606a9da73aa789400c73b577c98a462966218f79");

  /** A broker that accepts every connection and closes it at once. */
  static final class Dropping implements AutoCloseable {
    final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    final AtomicInteger accepted = new AtomicInteger();

    Dropping() throws java.io.IOException {
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  while (!server.isClosed()) {
                    try (Socket s = server.accept()) {
                      accepted.incrementAndGet();
                    }
                  }
                } catch (java.io.IOException e) {
                  // closed
                }
              });
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    @Override
    public void close() throws java.io.IOException {
      server.close();
    }
  }

  static long threads(String name) {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.isAlive() && t.getName().equals(name))
        .count();
  }

  private DoubleSupplier savedJitter;

  @BeforeEach
  void shortSeconds() {
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 2;
    MqttShared.jitter = () -> 1.0;
  }

  @AfterEach
  void normalSeconds() {
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
  }

  @Test
  void ourCopiesAreTheOnesLoaded() {
    Path ours = Path.of(CommsReceiver.class.getProtectionDomain().getCodeSource().getLocation().getPath());
    Path paho = Path.of(MqttAsyncClient.class.getProtectionDomain().getCodeSource().getLocation().getPath());
    assertThat(ours).as("CommsReceiver comes from this repo, not the Paho jar").isNotEqualTo(paho);
  }

  @Test
  void theCopiesStillMatchThePahoReleaseTheyWereTakenFrom() throws Exception {
    Path paho = Path.of(MqttAsyncClient.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    String why =
        "Paho changed under our patched copies of CommsReceiver, CommsSender, CommsCallback,"
            + " wire/MqttInputStream, wire/MqttPublish, MqttMessage and websocket/WebSocketReceiver"
            + " (src/main/java/org/eclipse/paho/client/mqttv3). Take the files again from the new"
            + " release's sources and apply their changes again (each file's header says what"
            + " changed), or delete those the release makes needless; then update PAHO_VERSION and"
            + " ORIGINALS here."
            + " Check too that the private fields PahoTeardown and MqttShared.pahoInbound read"
            + " through reflection are still there under the same names.";
    try (JarFile jar = new JarFile(paho.toFile())) {
      assertThat(jar.getManifest().getMainAttributes().getValue("Bundle-Version"))
          .as(why)
          .isEqualTo(PAHO_VERSION);
      for (var e : ORIGINALS.entrySet()) {
        String name =
            e.getKey().startsWith("../")
                ? "org/eclipse/paho/client/mqttv3/" + e.getKey().substring(3)
                : "org/eclipse/paho/client/mqttv3/internal/" + e.getKey();
        var entry = jar.getJarEntry(name + ".class");
        assertThat(entry).as(why + " (" + e.getKey() + " is gone)").isNotNull();
        try (InputStream in = jar.getInputStream(entry)) {
          String sha =
              HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(in.readAllBytes()));
          assertThat(sha).as(why + " (" + e.getKey() + ")").isEqualTo(e.getValue());
        }
      }
    }
  }

  @Test
  void aPlainPahoConnectToABrokerThatDropsAtOnceLeavesNoConnectThread() throws Exception {
    try (var broker = new Dropping()) {
      for (int i = 0; i < 20; i++) {
        String id = "plain-drop-" + i;
        MqttAsyncClient c = new MqttAsyncClient(broker.url(), id, new MemoryPersistence());
        try {
          c.connect().waitForCompletion(5000);
        } catch (MqttException expected) {
          // the broker dropped it
        }
        long end = System.nanoTime() + 3_000_000_000L;
        while (threads("MQTT Con: " + id) > 0 && System.nanoTime() < end) Thread.sleep(10);
        assertThat(threads("MQTT Con: " + id)).as("connect %d: MQTT Con ended", i).isZero();
        c.close(true);
      }
    }
  }

  @Test
  void sixtyReconnectsToABrokerThatDropsAtOnceLeaveNoConnectThread() throws Exception {
    try (var broker = new Dropping()) {
      var link =
          MqttShared.open(
              new MqttShared.Settings(broker.url(), "drop-60", null, null),
              0,
              new MqttFlappingTest.Log());
      long end = System.nanoTime() + 60_000_000_000L;
      while (broker.accepted.get() < 60 && System.nanoTime() < end) Thread.sleep(20);
      assertThat(broker.accepted.get()).as("the node kept reconnecting").isGreaterThanOrEqualTo(60);
      assertThat(threads("MQTT Con: drop-60"))
          .as("only the attempts in progress (one ending, one starting), never one per attempt")
          .isLessThanOrEqualTo(3);
      MqttStopTimingTest.stopAllMillis(List.of(link));
      long gone = System.nanoTime() + 5_000_000_000L;
      while (MqttStopTimingTest.pahoThreads("drop-60") > 0 && System.nanoTime() < gone)
        Thread.sleep(20);
      assertThat(MqttStopTimingTest.pahoThreads("drop-60"))
          .as("no MQTT Con, Call, Rec or Snd thread after the stop")
          .isZero();
    }
  }
}
