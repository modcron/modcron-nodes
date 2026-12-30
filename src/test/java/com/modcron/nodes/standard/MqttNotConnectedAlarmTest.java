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
 * MQTT In and Out in a real engine with a broker that is never reached: one alarm from the first
 * failed try, naming the cause in short and no address, ended when a connection is made. A broker
 * that flaps keeps its own alarm (MqttFlappingTest).
 */
class MqttNotConnectedAlarmTest {
  NodeHarness h;
  EmbeddedBroker broker;
  long savedUnit;

  @BeforeEach
  void quickWaits() {
    savedUnit = MqttShared.unitMillis;
    MqttShared.unitMillis = 100; // 0.1, 0.2, 0.4 … s between tries
  }

  @AfterEach
  void stop() throws Exception {
    if (h != null) h.close();
    if (broker != null) broker.close();
    MqttShared.unitMillis = savedUnit;
  }

  static NodeHarness in(MqttBroker service) {
    return NodeHarness.of(MqttIn.class)
        .service("broker", service)
        .config(Map.of("broker", "broker", "topic", "t/in", "qos", 1))
        .start();
  }

  static NodeHarness out(MqttBroker service) {
    return NodeHarness.of(MqttOut.class)
        .service("broker", service)
        .config(Map.of("broker", "broker", "topic", "t/out", "qos", 1, "timeoutSeconds", 1))
        .start();
  }

  static void awaitTrue(String what, java.util.function.BooleanSupplier c) throws Exception {
    long end = System.currentTimeMillis() + 15_000;
    while (!c.getAsBoolean()) {
      if (System.currentTimeMillis() > end) throw new AssertionError("Not within 15 s: " + what);
      Thread.sleep(20);
    }
  }

  static long raises(NodeHarness h) {
    return h.alarmHistory().stream().filter(e -> e.kind().equals("node-alarm")).count();
  }

  @Test
  void inAtARefusedPortAlarmsUntilTheBrokerComesUpThenMessagesFlow() throws Exception {
    int port = EmbeddedBroker.freePort();
    h = in(new MqttBroker("tcp://127.0.0.1:" + port, "nc-in", null, null, false, false));
    String text = h.awaitAlarm().text();
    assertThat(text)
        .startsWith("Not connected to the broker since ")
        .contains(MqttShared.CAUSE_REFUSED)
        .contains("Trying again in ")
        .doesNotContain("127.0.0.1")
        .hasSizeLessThanOrEqualTo(200);
    // more tries move its text, never a second alarm
    awaitTrue("three tries", () -> h.alarm().text().contains(" tries)") && raises(h) == 1);

    broker = new EmbeddedBroker(port, null);
    awaitTrue("the alarm ended at the connection", () -> h.alarm() == null);
    assertThat(raises(h)).isEqualTo(1);
    assertThat(h.alarmHistory().getLast().kind()).isEqualTo("node-alarm-ended");

    awaitTrue("subscribed", () -> h.log().stream().anyMatch(l -> l.startsWith("Connected to")));
    var pub = new MqttClient(broker.url(), "nc-publisher", new MemoryPersistence());
    pub.connect(new MqttConnectOptions());
    pub.publish("t/in", "{\"n\":7}".getBytes(StandardCharsets.UTF_8), 1, false);
    pub.disconnect();
    pub.close();
    assertThat(h.next("out").payload().get("payload").get("n").asInt()).isEqualTo(7);
  }

  @Test
  void outAtARefusedPortAlarmsKeepsItsErrorOutputAndClearsOnConnect() throws Exception {
    int port = EmbeddedBroker.freePort();
    h = out(new MqttBroker("tcp://127.0.0.1:" + port, "nc-out", null, null, false, false));
    assertThat(h.awaitAlarm().text()).contains(MqttShared.CAUSE_REFUSED);
    h.send("\"x\"");
    assertThat(h.nextError().error().what())
        .startsWith("Not published within 1 second: Not connected to the broker");

    broker = new EmbeddedBroker(port, null);
    awaitTrue("the alarm ended at the connection", () -> h.alarm() == null);
    h.send("\"y\"");
    assertThat(h.next("out").payload().asString()).isEqualTo("y");
    assertThat(raises(h)).isEqualTo(1);
  }

  @Test
  void anUntrustedCertificateIsNamedShortTheLogHasTheSentence() throws Exception {
    broker = new EmbeddedBroker().withTls();
    h = in(new MqttBroker("ssl://127.0.0.1:" + broker.sslPort, "nc-tls", null, null, true, false));
    assertThat(h.awaitAlarm().text())
        .contains("the broker's certificate is not trusted: see the node log")
        .doesNotContain("modcron.tls.extra-certificates");
    assertThat(h.log()).anyMatch(l -> l.contains("modcron.tls.extra-certificates"));
  }

  @Test
  void aRefusedSignInIsNamedOnBothUntilTheyStop() throws Exception {
    MqttShared.unitMillis = 10; // the waits between refused sign-ins add up to 362 of them
    broker = new EmbeddedBroker((client, user, password) -> false);
    var service = new MqttBroker(broker.url(), "nc-sign-in", "someone", null, false, false);
    h = out(service);
    assertThat(h.awaitAlarm().text())
        .startsWith("Not connected to the broker since ")
        .contains(MqttShared.CAUSE_SIGN_IN);
    MqttNodesTest.awaitTrue(
        "MQTT Out stopped", () -> h.alarm().text().startsWith("Not trying again: "));
    h.close();
    h = in(new MqttBroker(broker.url(), "nc-sign-in-2", "someone", null, false, false));
    awaitTrue(
        "MQTT In stopped",
        () -> h.alarm() != null && h.alarm().text().startsWith("Not trying again: "));
  }

  @Test
  void anUnknownNameIsSaidAsSuch() {
    var e =
        new org.eclipse.paho.client.mqttv3.MqttException(
            32103, new java.net.UnknownHostException("broker.invalid"));
    assertThat(MqttShared.shortCause(e, "tcp://broker.invalid:1883"))
        .isEqualTo(MqttShared.CAUSE_UNKNOWN_HOST);
    var timeout = new org.eclipse.paho.client.mqttv3.MqttException(32000);
    assertThat(MqttShared.shortCause(timeout, "tcp://b:1883"))
        .isEqualTo(MqttShared.CAUSE_NO_ANSWER);
  }
}
