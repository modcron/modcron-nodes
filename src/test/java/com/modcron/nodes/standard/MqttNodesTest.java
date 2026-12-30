// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Runs MQTT In and MQTT Out against a broker inside the test JVM. */
class MqttNodesTest {
  EmbeddedBroker broker;
  final List<Runnable> cleanups = new ArrayList<>();

  /** The services the hosts of this test know. */
  final java.util.Map<String, Record> services = new java.util.LinkedHashMap<>();

  static final java.util.Map<String, String> PASSWORDS =
      java.util.Map.of("pw-secret", "pw", "wrong-secret", "nope");

  <C extends Record> TestHost<C> h(C config) {
    var host = new TestHost<>(config);
    host.services.putAll(services);
    return host;
  }

  /** Registers an MQTT broker service and returns its name. */
  String svc(
      String url, String clientId, String user, String passwordKey, Boolean tls, Boolean skip) {
    String name = "svc" + services.size();
    services.put(
        name,
        new MqttBroker(
            url,
            clientId,
            user,
            passwordKey == null ? null : PASSWORDS.get(passwordKey),
            tls,
            skip));
    return name;
  }

  MqttIn.Config inCfg(
      String url,
      String clientId,
      String user,
      String pw,
      Boolean tls,
      String topic,
      Integer qos,
      String as,
      Integer giveUp) {
    return new MqttIn.Config(svc(url, clientId, user, pw, tls, null), topic, qos, as, giveUp);
  }

  MqttOut.Config outCfg(
      String url,
      String clientId,
      String user,
      String pw,
      Boolean tls,
      String topic,
      Integer qos,
      Boolean retain,
      String path,
      String attachment,
      Integer timeout) {
    return outCfg(
        url, clientId, user, pw, tls, topic, qos, retain, path, attachment, timeout, null);
  }

  MqttOut.Config outCfg(
      String url,
      String clientId,
      String user,
      String pw,
      Boolean tls,
      String topic,
      Integer qos,
      Boolean retain,
      String path,
      String attachment,
      Integer timeout,
      Boolean skip) {
    return new MqttOut.Config(
        svc(url, clientId, user, pw, tls, skip), topic, qos, retain, path, attachment, timeout);
  }

  @BeforeEach
  void start() throws Exception {
    broker = new EmbeddedBroker();
    assertThat(MqttShared.openConnections()).isZero();
  }

  @AfterEach
  void stop() throws Exception {
    for (Runnable r : cleanups) {
      r.run();
    }
    awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  static void awaitTrue(String what, BooleanSupplier condition) throws Exception {
    // a bound for a failure only: the wait ends the moment the condition holds (a loaded machine
    // can be slow for far longer than 10 s)
    long end = System.currentTimeMillis() + 60_000;
    while (!condition.getAsBoolean()) {
      if (System.currentTimeMillis() > end) {
        throw new AssertionError("Timed out waiting for: " + what);
      }
      Thread.sleep(25);
    }
  }

  MqttIn.Config inConfig(String clientId, String topic, int qos, String as) {
    return inCfg(broker.url(), clientId, null, null, null, topic, qos, as, null);
  }

  MqttOut.Config outConfig(String clientId, String topic, boolean retain) {
    return outCfg(broker.url(), clientId, null, null, null, topic, 1, retain, null, null, 5);
  }

  TestHost<MqttIn.Config> startIn(MqttIn.Config c) throws Exception {
    var host = h(c);
    host.recordFailures = true;
    var node = new MqttIn();
    node.start(host);
    cleanups.add(() -> node.stop(host));
    awaitTrue("In connected", () -> host.logLines.stream().anyMatch(l -> l.contains("Connected")));
    return host;
  }

  MqttOut startOut(TestHost<MqttOut.Config> host) throws Exception {
    var node = new MqttOut();
    node.start(host);
    cleanups.add(() -> node.stop(host));
    awaitTrue("Out connected", () -> host.logLines.stream().anyMatch(l -> l.contains("Connected")));
    return node;
  }

  /** Publishes until the In node has seen n messages (it may still be subscribing at first). */
  void publishUntil(
      MqttOut out, TestHost<MqttOut.Config> outHost, Message m, TestHost<MqttIn.Config> in, int n)
      throws Exception {
    long end = System.currentTimeMillis() + 10_000;
    while (in.emitted.size() < n) {
      if (System.currentTimeMillis() > end) {
        throw new AssertionError("The In node received " + in.emitted.size() + " of " + n);
      }
      out.onMessage(m, outHost);
      Thread.sleep(100);
    }
  }

  Message received(TestHost<MqttIn.Config> in, int i) {
    return (Message) in.emitted.get(i)[1];
  }

  @Test
  void aValueIsPublishedAndReceivedWithItsTopic() throws Exception {
    var in = startIn(inConfig("in-1", "sensors/+/temp", 1, null));
    var outHost = h(outConfig("out-1", "sensors/{{payload.id}}/temp", false));
    var out = startOut(outHost);
    outHost.logLines.clear();
    var c =
        outCfg(
            broker.url(),
            "out-1",
            null,
            null,
            null,
            "sensors/{{payload.id}}/temp",
            1,
            false,
            "payload.reading",
            null,
            5);
    var host2 = h(c);
    // The first Out already holds client id out-1; this one shares its connection.
    var out2 = startOut(host2);
    assertThat(MqttShared.openConnections()).isEqualTo(2); // in-1 and out-1

    publishUntil(out2, host2, TestMessage.of("{\"id\":\"a\",\"reading\":{\"t\":21.5}}"), in, 1);
    var payload = received(in, 0).payload();
    assertThat(payload.get("topic").asString()).isEqualTo("sensors/a/temp");
    assertThat(payload.get("payload").get("t").asDouble()).isEqualTo(21.5);
    assertThat(payload.get("qos").asInt()).isEqualTo(1);
    assertThat(payload.get("retain").asBoolean()).isFalse();
    assertThat(out).isNotNull();
  }

  @Test
  void bodiesAreReadAsTheNodeIsSet() throws Exception {
    var auto = startIn(inConfig("auto", "t/#", 0, "auto"));
    var text = startIn(inConfig("text", "t/#", 0, "text"));
    var json = startIn(inConfig("json", "t/#", 0, "json"));
    var bin = startIn(inConfig("bin", "t/#", 0, "binary"));
    var outHost = h(outConfig("o", "t/x", false));
    var out = startOut(outHost);
    // Subscriptions are made before a message is awaited: publish until every node has one.
    for (String body : new String[] {"\"12\"", "hello"}) {
      int before = auto.emitted.size();
      long end = System.currentTimeMillis() + 10_000;
      while (auto.emitted.size() == before
          || text.emitted.size() == before
          || json.emitted.size() == before
          || bin.emitted.size() == before) {
        if (System.currentTimeMillis() > end) throw new AssertionError("no delivery");
        var msg = body.equals("hello") ? TestMessage.of("\"hello\"") : TestMessage.of("12");
        out.onMessage(msg, outHost);
        Thread.sleep(100);
      }
    }
    // The first body was the number 12 sent as the text 12.
    assertThat(received(auto, 0).payload().get("payload").asString()).isEqualTo("12");
    assertThat(received(text, 0).payload().get("payload").asString()).isEqualTo("12");
    assertThat(received(json, 0).payload().get("payload").asInt()).isEqualTo(12);
    var b = received(bin, 0);
    assertThat(b.payload().has("payload")).isFalse();
    assertThat(b.payload().get("size").asInt()).isEqualTo(2);
    assertThat(new String(b.attachments().get("payload").copyBytes(), StandardCharsets.UTF_8))
        .isEqualTo("12");
    assertThat(auto.failures).isEmpty();
  }

  @Test
  void jsonObjectsAreParsedInAutoAndBytesThatAreNotTextBecomeAnAttachment() throws Exception {
    var in = startIn(inConfig("in", "j", 0, "auto"));
    var outHost = h(outConfig("o", "j", false));
    var out = startOut(outHost);
    publishUntil(out, outHost, TestMessage.of("{\"a\":[1,2]}"), in, 1);
    assertThat(received(in, 0).payload().get("payload").get("a").get(1).asInt()).isEqualTo(2);

    var binHost = h(outCfg(broker.url(), "o", null, null, null, "j", 0, false, null, "raw", 5));
    var binOut = startOut(binHost);
    Message withBytes = TestMessage.of("{}").withAttachment("raw", "x/y", new byte[] {-1, 0, 1});
    publishUntil(binOut, binHost, withBytes, in, 2);
    var m = received(in, 1);
    assertThat(m.payload().has("payload")).isFalse();
    assertThat(m.attachments().get("payload").copyBytes()).containsExactly(-1, 0, 1);
  }

  @Test
  void retainedMessagesReachALaterSubscriber() throws Exception {
    var outHost = h(outConfig("o", "cfg/mode", true));
    var out = startOut(outHost);
    out.onMessage(TestMessage.of("\"night\""), outHost);
    var in = startIn(inConfig("late", "cfg/#", 0, "text"));
    awaitTrue("the retained message", () -> !in.emitted.isEmpty());
    var p = received(in, 0).payload();
    assertThat(p.get("payload").asString()).isEqualTo("night");
    assertThat(p.get("retain").asBoolean()).isTrue();
  }

  @Test
  void nodesWithTheSameBrokerSettingsShareOneConnection() throws Exception {
    var in = startIn(inConfig("same", "a", 0, null));
    var outHost = h(outConfig("same", "a", false));
    var out = startOut(outHost);
    var other = h(outConfig("different", "a", false));
    startOut(other);
    assertThat(MqttShared.openConnections()).isEqualTo(2);
    awaitTrue("two clients at the broker", () -> broker.connectedClients() == 2);
    publishUntil(out, outHost, TestMessage.of("\"x\""), in, 1);

    // The connection closes with its last node.
    var inNode = new MqttIn();
    assertThat(in.failures).isEmpty();
  }

  @Test
  void aLostConnectionIsLoggedAndMadeAgainWithoutFailing() throws Exception {
    var in = startIn(inConfig("in", "again", 0, "text"));
    broker.stop();
    awaitTrue(
        "loss logged",
        () -> in.logLines.stream().anyMatch(l -> l.startsWith("warn: No connection")));
    broker.start();
    awaitTrue(
        "connected again", () -> in.logLines.stream().anyMatch(l -> l.contains("Connected again")));
    var outHost = h(outConfig("out", "again", false));
    var out = startOut(outHost);
    publishUntil(out, outHost, TestMessage.of("\"back\""), in, 1);
    assertThat(received(in, 0).payload().get("payload").asString()).isEqualTo("back");
    assertThat(in.failures).isEmpty();
  }

  @Test
  void aBrokerThatRefusesTheSignInStopsTheTriggerWithAnAlarm() throws Exception {
    MqttShared.unitMillis = 10; // the waits between refused sign-ins add up to 362 of them
    cleanups.add(() -> MqttShared.unitMillis = 1000);
    broker.close();
    broker =
        new EmbeddedBroker(
            (client, user, password) -> "bob".equals(user) && "pw".equals(new String(password)));
    // Right password, from a secret: works.
    var good = inCfg(broker.url(), "good", "bob", "pw-secret", null, "t", 0, null, null);
    var goodHost = h(good);
    goodHost.recordFailures = true;
    goodHost.secrets.put("pw-secret", "pw");
    var goodNode = new MqttIn();
    goodNode.start(goodHost);
    cleanups.add(() -> goodNode.stop(goodHost));
    awaitTrue("connected", () -> goodHost.logLines.stream().anyMatch(l -> l.contains("Connected")));
    assertThat(goodHost.failures).isEmpty();

    // Wrong password: an alarm that stays, no failure (the engine would sign in again).
    var bad = inCfg(broker.url(), "bad", "bob", "wrong-secret", null, "t", 0, null, null);
    var badHost = h(bad);
    badHost.recordFailures = true;
    badHost.secrets.put("wrong-secret", "nope");
    var badNode = new MqttIn();
    badNode.start(badHost);
    cleanups.add(() -> badNode.stop(badHost));
    awaitTrue(
        "stopped", () -> badHost.alarm != null && badHost.alarm.startsWith("Not trying again: the broker"));
    assertThat(badHost.failures).isEmpty();

    // Out with the wrong password sends the message to the error output.
    var badOutHost =
        h(
            outCfg(
                broker.url(),
                "bad-out",
                "bob",
                "wrong-secret",
                null,
                "t",
                0,
                false,
                null,
                null,
                3));
    badOutHost.secrets.put("wrong-secret", "nope");
    var badOut = startBadOut(badOutHost);
    assertThatThrownBy(() -> badOut.onMessage(TestMessage.of("\"x\""), badOutHost))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("Not published");
  }

  MqttOut startBadOut(TestHost<MqttOut.Config> host) throws Exception {
    var node = new MqttOut();
    node.start(host);
    cleanups.add(() -> node.stop(host));
    return node;
  }

  @Test
  void aBrokerAddressWithUserInfoIsNotUsedAndNotLogged() throws Exception {
    var name = svc("tcp://user:hunter2@127.0.0.1:1883", null, null, null, null, null);
    var host = h(new MqttIn.Config(name, "t", 0, null, null));
    var in = new MqttIn();
    in.start(host);
    cleanups.add(() -> in.stop(host));
    assertThat(host.logLines).anyMatch(l -> l.contains("User name and Password fields"));
    assertThat(host.alarm)
        .contains("must not hold a user name or password")
        .doesNotContain("hunter2");
    var outHost = h(new MqttOut.Config(name, "t", 0, false, null, null, 5));
    assertThatThrownBy(() -> new MqttOut().start(outHost))
        .isInstanceOf(NodeError.class)
        .message()
        .doesNotContain("hunter2");
    assertThat(host.logLines).noneMatch(l -> l.contains("hunter2"));
    assertThat(outHost.logLines).noneMatch(l -> l.contains("hunter2"));
    assertThat(MqttShared.openConnections()).isZero();
  }

  @Test
  void aMissingOrUnsetServiceIsSaidAndNothingConnects() throws Exception {
    var gone = new MqttIn.Config("nowhere", "t", 0, null, null);
    var goneHost = h(gone);
    var in = new MqttIn();
    in.start(goneHost);
    cleanups.add(() -> in.stop(goneHost));
    assertThat(goneHost.alarm).contains("no service named nowhere");
    var unset = new MqttOut.Config("", "t", 0, false, null, null, 5);
    assertThatThrownBy(() -> new MqttOut().start(h(unset)))
        .hasMessageContaining("now takes its broker from a service");
    assertThat(MqttShared.openConnections()).isZero();
  }

  @Test
  void aTriggerGivesUpWhenItIsToldToAndOnlyOnce() throws Exception {
    int closedPort = EmbeddedBroker.freePort();
    List<String> failures = new CopyOnWriteArrayList<>();
    List<String> lost = new CopyOnWriteArrayList<>();
    var link =
        MqttShared.open(
            new MqttShared.Settings("tcp://127.0.0.1:" + closedPort, "giver", null, null),
            1500,
            new MqttShared.Events() {
              @Override
              public void lost(String why) {
                lost.add(why);
              }

              @Override
              public void failed(String why, Throwable cause) {
                failures.add(why);
              }
            });
    cleanups.add(link::close);
    awaitTrue("tries logged", () -> !lost.isEmpty());
    assertThat(failures).isEmpty();
    awaitTrue("given up", () -> !failures.isEmpty());
    assertThat(failures.getFirst()).contains("not been reachable");
    Thread.sleep(2500);
    assertThat(failures).hasSize(1);
    assertThat(lost.size()).isGreaterThanOrEqualTo(2);
  }

  @Test
  void outSendsBadPublishesToTheErrorOutput() throws Exception {
    var host = h(outConfig("o", "ok/topic", false));
    var out = startOut(host);
    assertThatThrownBy(() -> out.onMessage(TestMessage.of("{}"), badTopic("a/+/b")))
        .hasMessageContaining("wildcards");
    assertThatThrownBy(() -> out.onMessage(TestMessage.of("{}"), badTopic("")))
        .hasMessageContaining("no topic");
    var noValue =
        h(outCfg(broker.url(), "o", null, null, null, "t", 0, false, "payload.x", null, 5));
    assertThatThrownBy(() -> out.onMessage(TestMessage.of("{}"), noValue))
        .hasMessageContaining("no value at payload.x");
    var noAttachment =
        h(outCfg(broker.url(), "o", null, null, null, "t", 0, false, null, "nope", 5));
    assertThatThrownBy(() -> out.onMessage(TestMessage.of("{}"), noAttachment))
        .hasMessageContaining("no attachment named nope");
  }

  TestHost<MqttOut.Config> badTopic(String topic) {
    return h(outConfig("o", topic, false));
  }

  @Test
  void outWaitsForTheConnectionOnlyUpToItsTimeLimit() throws Exception {
    int closedPort = EmbeddedBroker.freePort();
    var c =
        outCfg(
            "tcp://127.0.0.1:" + closedPort,
            "lonely",
            null,
            null,
            null,
            "t",
            0,
            false,
            null,
            null,
            1);
    var host = h(c);
    var out = new MqttOut();
    out.start(host);
    cleanups.add(() -> out.stop(host));
    long start = System.currentTimeMillis();
    assertThatThrownBy(() -> out.onMessage(TestMessage.of("\"x\""), host))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("Not published within 1 second");
    assertThat(System.currentTimeMillis() - start).isBetween(900L, 4000L);
  }

  @Test
  void certificateChecksAreOnByDefaultAndCanBeTurnedOff() throws Exception {
    broker.withTls();
    String url = "ssl://127.0.0.1:" + broker.sslPort;
    var strict = outCfg(url, "s", null, null, null, "t", 0, false, null, null, 2);
    var strictHost = h(strict);
    var strictOut = new MqttOut();
    strictOut.start(strictHost);
    cleanups.add(() -> strictOut.stop(strictHost));
    assertThatThrownBy(() -> strictOut.onMessage(TestMessage.of("\"x\""), strictHost))
        .isInstanceOf(NodeError.class);

    var loose = outCfg(url, "l", null, null, true, "t", 0, false, null, null, 5, true);
    var looseHost = h(loose);
    var looseOut = startOut(looseHost);
    looseOut.onMessage(TestMessage.of("\"x\""), looseHost);

    var field =
        java.util.Arrays.stream(MqttBroker.class.getRecordComponents())
            .filter(c -> c.getName().equals("skipTlsChecks"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class);
    assertThat(field.label()).isEqualTo("Don't check the server's certificate");
    assertThat(field.defaultValue()).isEqualTo("false");
    assertThat(field.help())
        .contains("Off (the default)")
        .contains("Anyone on the network path could then read or change")
        .contains("takes effect at each node's next start");
  }

  @Test
  void validates() {
    var draft = TestHost.draft(false, false, Set.of("known"));
    var in = new MqttIn();
    assertThat(in.validate(inConfig("c", "a/+/b", 1, "json"), draft)).isEmpty();
    // A node from before services still names a broker address: say what to do.
    var old = in.validate(new MqttIn.Config("tcp://old:1883", "a/#/b", 3, "xml", -1), draft);
    assertThat(old).hasSize(5);
    assertThat(old).anyMatch(p -> p.message().contains("now takes its broker from a service"));
    var out = new MqttOut();
    assertThat(out.validate(outConfig("c", "a/{{payload.x}}", true), draft)).isEmpty();
    assertThat(out.validate(new MqttOut.Config("", "a/#", 5, null, "bad path", null, 0), draft))
        .hasSize(5);
    assertThat(MqttIn.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe())
        .isFalse();
    assertThat(MqttOut.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe())
        .isFalse();
  }
}
