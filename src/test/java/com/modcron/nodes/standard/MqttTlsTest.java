// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * MQTT In and Out in a real engine against a broker with a self-signed certificate made in the
 * test (EmbeddedBroker.withTls: keytool, for a name the broker does not have). The broker service's
 * "Don't check the server's certificate" decides: off, the connection is refused in core's words
 * (the broker service being where the option is); on, it works, with the engine's draft-check
 * warning, node-log line and running mark for the node.
 */
class MqttTlsTest {
  EmbeddedBroker broker;
  NodeHarness h;

  @BeforeEach
  void broker() throws Exception {
    broker = new EmbeddedBroker().withTls();
  }

  @AfterEach
  void stop() throws Exception {
    if (h != null) h.close();
    broker.close();
  }

  String url() {
    return "ssl://127.0.0.1:" + broker.sslPort;
  }

  MqttBroker service(String clientId, boolean skip) {
    return new MqttBroker(url(), clientId, null, null, true, skip);
  }

  NodeHarness out(String clientId, boolean skip) {
    return NodeHarness.of(MqttOut.class)
        .service("broker", service(clientId, skip))
        .config(Map.of("broker", "broker", "topic", "t/out", "qos", 1, "timeoutSeconds", 3))
        .start();
  }

  NodeHarness in(String clientId, boolean skip) {
    return NodeHarness.of(MqttIn.class)
        .service("broker", service(clientId, skip))
        .config(Map.of("broker", "broker", "topic", "t/in", "qos", 1))
        .start();
  }

  /** Core's sentence up to its way out at the node, and MQTT's, whose option is on the service. */
  static String untrusted() {
    String core = SelfSigned.untrusted("127.0.0.1");
    String sameAsCore = core.substring(0, core.indexOf(", or turn on"));
    String mqtt =
        MqttShared.untrustedWords(
            new javax.net.ssl.SSLHandshakeException("PKIX path building failed"),
            "ssl://127.0.0.1:1");
    assertThat(mqtt).startsWith(sameAsCore + ", or turn on the broker service's option");
    return mqtt;
  }

  static void awaitLog(NodeHarness h, String part) throws InterruptedException {
    long end = System.currentTimeMillis() + 15_000;
    while (h.log().stream().noneMatch(l -> l.contains(part))) {
      if (System.currentTimeMillis() > end)
        throw new AssertionError("No log line with '" + part + "': " + h.log());
      Thread.sleep(50);
    }
  }

  @Test
  void outWithTheOptionOffIsRefusedInCoresWords() throws Exception {
    h = out("tls-out-strict", false);
    h.send("\"x\"");
    var e = h.nextError();
    assertThat(e.error().what())
        .isEqualTo(
            "Not published within 3 seconds: Not connected to the broker: " + untrusted());
    String said = "No connection to " + url() + ": " + untrusted() + ". Trying again.";
    assertThat(h.log()).anyMatch(l -> l.equals(said));
    assertThat(SelfSigned.warnings(h)).isEmpty();
    assertThat(SelfSigned.markedRunning(h)).isFalse();
  }

  @Test
  void anAlarmSaysItShortAndLeavesTheSentenceToTheLog() {
    String alarm =
        MqttShared.retryAlarm(
            url(), new MqttShared.Retry(2, 4000, untrusted(), 0, null));
    assertThat(alarm)
        .contains(MqttShared.UNTRUSTED_SHORT)
        .doesNotContain("modcron.tls.extra-certificates");
    assertThat(alarm.length()).isLessThanOrEqualTo(200);
    assertThat(alarm).doesNotEndWith("\u2026");
  }

  @Test
  void outWithTheOptionOnPublishesAndTheEngineSaysSo() throws Exception {
    h = out("tls-out-loose", true);
    h.send("\"x\"");
    assertThat(h.next("out").payload().asString()).isEqualTo("x");
    String line = SelfSigned.skipsLine("MQTT Out");
    assertThat(SelfSigned.warnings(h)).containsExactly(line);
    assertThat(h.log()).containsOnlyOnce(line);
    assertThat(SelfSigned.markedRunning(h)).isTrue();
  }

  @Test
  void inWithTheOptionOffIsRefusedInCoresWords() throws Exception {
    h = in("tls-in-strict", false);
    awaitLog(h, "No connection to " + url() + ": " + untrusted());
    assertThat(h.log()).noneMatch(l -> l.startsWith("Connected"));
    assertThat(SelfSigned.markedRunning(h)).isFalse();
  }

  @Test
  void inWithTheOptionOnReceivesAndTheEngineSaysSo() throws Exception {
    h = in("tls-in-loose", true);
    awaitLog(h, "Connected to " + url());
    var pub = new MqttClient(broker.url(), "tls-in-publisher", new MemoryPersistence());
    pub.connect(new MqttConnectOptions());
    pub.publish("t/in", "{\"n\":1}".getBytes(StandardCharsets.UTF_8), 1, false);
    pub.disconnect();
    pub.close();
    assertThat(h.next("out").payload().get("payload").get("n").asInt()).isEqualTo(1);
    String line = SelfSigned.skipsLine("MQTT In");
    assertThat(SelfSigned.warnings(h)).containsExactly(line);
    assertThat(h.log()).containsOnlyOnce(line);
    assertThat(SelfSigned.markedRunning(h)).isTrue();
  }

  @Test
  void withoutTlsTheOptionHasNoEffectAndNothingIsSaid() throws Exception {
    h =
        NodeHarness.of(MqttOut.class)
            .service("broker", new MqttBroker(broker.url(), "tls-plain", null, null, false, true))
            .config(Map.of("broker", "broker", "topic", "t/plain", "qos", 1))
            .start();
    h.send("\"x\"");
    h.next("out");
    assertThat(SelfSigned.warnings(h)).isEmpty();
    assertThat(SelfSigned.markedRunning(h)).isFalse();
  }
}
