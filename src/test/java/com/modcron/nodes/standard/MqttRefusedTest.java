// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.standard.MqttConnectNotReadTest.AtOnceBroker;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.DoubleSupplier;
import java.util.function.IntBinaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * MQTT In at a broker that refuses it. A refused sign-in used to fail the node at the first answer,
 * and the engine's restarts signed in again each time; a refused client id, protocol version or
 * subscription ended the same way, though it heals once somebody changes something.
 */
class MqttRefusedTest {

  /**
   * Answers each CONNECT with the code its script gives; grants what is asked after a 0. {@link
   * #CLOSED}: closes the connection without an answer; {@link #DROPPED}: accepts, then closes it at
   * the SUBSCRIBE, so only once the client has finished connecting: closed before that, it would be
   * a connect that is never answered.
   */
  static final class AnsweringBroker implements AutoCloseable {
    static final int CLOSED = -1;
    static final int DROPPED = -2;

    final ServerSocket server = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());

    /** The protocol level of each CONNECT received: 4 is MQTT 3.1.1, 3 is 3.1. */
    final List<Integer> levels = new CopyOnWriteArrayList<>();

    /** The CONNACK code for connect number n (from 1) at a protocol level. */
    volatile IntBinaryOperator code;

    AnsweringBroker(IntBinaryOperator code) throws IOException {
      this.code = code;
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  while (true) {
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
          return;
        }
        byte[] connect = body(in);
        int level = connect[2 + ((connect[0] & 0xff) << 8 | connect[1] & 0xff)];
        int number;
        synchronized (levels) {
          levels.add(level);
          number = levels.size();
        }
        int answer = code.applyAsInt(number, level);
        if (answer == CLOSED) {
          return;
        }
        out.write(new byte[] {0x20, 0x02, 0x00, (byte) Math.max(0, answer)});
        out.flush();
        if (answer > 0) {
          return;
        }
        int first;
        while ((first = in.read()) >= 0) {
          byte[] b = body(in);
          if (first >> 4 == 8 && answer == DROPPED) {
            return;
          }
          if (first >> 4 == 8) {
            out.write(new byte[] {(byte) 0x90, 0x03, b[0], b[1], 0x01});
          } else if (first >> 4 == 12) {
            out.write(new byte[] {(byte) 0xd0, 0x00});
          }
          out.flush();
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
  AnsweringBroker broker;
  AtOnceBroker subscribing;
  MqttIn node;
  TestHost<MqttIn.Config> host;

  @BeforeEach
  void quickWaits() {
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 10;
    MqttShared.jitter = () -> 1.0;
  }

  @AfterEach
  void stop() throws Exception {
    if (node != null) {
      node.stop(host);
    }
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    if (broker != null) {
      broker.close();
    }
    if (subscribing != null) {
      subscribing.close();
    }
  }

  private void start(String url) throws Exception {
    host = new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", 0));
    host.recordFailures = true;
    host.services.put("b", new MqttBroker(url, "refused", "someone", "wrong", false, false, false));
    node = new MqttIn();
    node.start(host);
  }

  private String what() {
    return "levels " + (broker == null ? List.of() : broker.levels) + ", alarm " + host.alarm
        + ", failures " + host.failures + ", log " + host.logLines;
  }

  private void awaitStopped() throws Exception {
    MqttNodesTest.awaitTrue(
        "stopped", () -> host.alarm != null && host.alarm.startsWith("Not trying again: "));
    int then = broker.levels.size();
    Thread.sleep(500); // 50 of the shortest waits: another sign-in would come now
    assertThat(broker.levels).as("no sign-in after it stopped: " + what()).hasSize(then);
    assertThat(host.failures).as(what()).isEmpty();
  }

  @Test
  void aRefusedSignInIsTriedFiveTimesThenTheNodeStopsWithItsAlarm() throws Exception {
    broker = new AnsweringBroker((n, level) -> 4);
    start(broker.url());
    awaitStopped();
    assertThat(broker.levels).as("CONNECTs the broker saw: " + what()).hasSize(5);
    assertThat(host.alarms.getFirst())
        .startsWith("Not connected to the broker since ")
        .contains(MqttShared.CAUSE_SIGN_IN);
    assertThat(host.alarm)
        .contains("Correct the password in the service (the node then goes on by itself), or the")
        .endsWith("If both are right, reset the node.")
        .hasSizeLessThanOrEqualTo(200);
  }

  /** The second answer, to Paho's own try at MQTT 3.1, must not hide the refused password. */
  @Test
  void aSignInRefusedByABrokerWithoutMqtt31StopsTheNodeToo() throws Exception {
    broker = new AnsweringBroker((n, level) -> level == 4 ? 5 : 1);
    start(broker.url());
    awaitStopped();
    assertThat(broker.levels.stream().filter(l -> l == 4)).as(what()).hasSize(5);
    assertThat(host.alarms.getFirst()).contains("that this user may connect");
    assertThat(host.alarm).contains("allow the user at the broker").hasSizeLessThanOrEqualTo(200);
  }

  /** Some brokers close the connection on a version they do not have: that hides an answer too. */
  @Test
  void aSignInRefusedByABrokerThatClosesOnMqtt31StopsTheNodeAfterFive() throws Exception {
    broker = new AnsweringBroker((n, level) -> level == 4 ? 4 : AnsweringBroker.CLOSED);
    start(broker.url());
    awaitStopped();
    // six if a connect failed on this side in between: both versions are asked for again then, and
    // of the two refusals hidden by the close one is counted
    assertThat(broker.levels.stream().filter(l -> l == 4)).as(what()).hasSizeBetween(5, 6);
  }

  /** The connection of a node that stays is used on: its count must start again. */
  @Test
  void aNodeThatJoinsAStoppedConnectionGetsFiveSignInsOfItsOwn() throws Exception {
    broker = new AnsweringBroker((n, level) -> 4);
    start(broker.url());
    awaitStopped();
    var second = new TestHost<>(new MqttIn.Config("b", "other/#", 1, "text", 0));
    second.services.putAll(host.services);
    var joining = new MqttIn();
    joining.start(second);
    try {
      MqttNodesTest.awaitTrue(
          "stopped again",
          () -> second.alarm != null && second.alarm.startsWith("Not trying again: "));
      assertThat(broker.levels).as(what()).hasSize(10);
    } finally {
      joining.stop(second);
    }
  }

  /** Drops before it must not hide what to change behind the alarm of a broker that drops. */
  @Test
  void aRefusalAfterDropsIsSaidWithItsCause() throws Exception {
    broker = new AnsweringBroker((n, level) -> AnsweringBroker.DROPPED);
    start(broker.url());
    MqttNodesTest.awaitTrue(
        "the drops said", () -> host.alarm != null && host.alarm.contains("times in a row"));
    broker.code = (n, level) -> 2;
    MqttNodesTest.awaitTrue(
        "the cause said",
        () -> host.alarm != null && host.alarm.contains(MqttShared.CAUSE_CLIENT_ID));
  }

  @Test
  void whatMustBeChangedIsTriedMoreSlowlyThanAnOutage() throws Exception {
    broker = new AnsweringBroker((n, level) -> 2);
    var waits = new CopyOnWriteArrayList<Long>();
    var link =
        MqttShared.open(
            new MqttShared.Settings(broker.url(), "refused", null, null),
            0,
            new MqttShared.Events() {
              @Override
              public void retrying(MqttShared.Retry retry) {
                waits.add(retry.waitMillis());
              }
            });
    try {
      long longestOfAnOutage = MqttShared.MAX_BACKOFF_SECONDS * MqttShared.unitMillis;
      MqttNodesTest.awaitTrue(
          "a longer wait", () -> waits.stream().anyMatch(w -> w > longestOfAnOutage));
    } finally {
      link.close();
    }
  }

  @Test
  void aNodeStartedAgainSignsInAgain() throws Exception {
    broker = new AnsweringBroker((n, level) -> 4);
    start(broker.url());
    awaitStopped();
    broker.code = (n, level) -> 0;
    node.stop(host);
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue(
        "connected", () -> host.logLines.stream().anyMatch(l -> l.contains("Connected to ")));
  }

  @Test
  void aRefusedClientIdIsTriedUntilTheBrokerTakesIt() throws Exception {
    broker = new AnsweringBroker((n, level) -> 2);
    start(broker.url());
    MqttNodesTest.awaitTrue("eight tries", () -> broker.levels.size() >= 8);
    assertThat(host.failures).as(what()).isEmpty();
    assertThat(host.alarm).as(what()).contains(MqttShared.CAUSE_CLIENT_ID);
    broker.code = (n, level) -> 0;
    MqttNodesTest.awaitTrue("the alarm ended", () -> host.alarm == null);
  }

  @Test
  void aRefusedProtocolVersionIsTriedUntilTheBrokerTakesIt() throws Exception {
    broker = new AnsweringBroker((n, level) -> 1);
    start(broker.url());
    MqttNodesTest.awaitTrue("eight tries", () -> broker.levels.size() >= 8);
    assertThat(host.failures).as(what()).isEmpty();
    assertThat(host.alarm).as(what()).contains(MqttShared.CAUSE_PROTOCOL);
    broker.code = (n, level) -> level == 3 ? 0 : 1; // a broker of MQTT 3.1 only
    MqttNodesTest.awaitTrue("the alarm ended", () -> host.alarm == null);
  }

  @Test
  void aRefusedSubscriptionIsAskedForAgainOnTheSameConnection() throws Exception {
    subscribing = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    var refuses = new java.util.concurrent.atomic.AtomicBoolean(true);
    subscribing.subackInstead =
        (n, id) ->
            refuses.get()
                ? new byte[] {(byte) 0x90, 0x03, id[0], id[1], (byte) 0x80}
                : null;
    start(subscribing.url());
    MqttNodesTest.awaitTrue("asked four times", () -> subscribing.subscribes.size() >= 4);
    assertThat(host.failures).as(what()).isEmpty();
    assertThat(host.alarm)
        .as(what())
        .startsWith("The broker refused the subscription to plant/#")
        .hasSizeLessThanOrEqualTo(200);
    assertThat(host.logLines).as(what()).noneMatch(l -> l.contains("subscribed to plant/#"));
    refuses.set(false);
    MqttNodesTest.awaitTrue("the alarm ended", () -> host.alarm == null);
    assertThat(subscribing.levels).as("one connection: " + what()).hasSize(1);
  }

  /** A start that throws is a crash: the engine leaves the node stopped after four. */
  @Test
  void settingsThatCannotBeUsedAreAnAlarmAndTheNodeGoesOnOnceTheyAreCorrected() throws Exception {
    broker = new AnsweringBroker((n, level) -> 0);
    start("gopher://127.0.0.1:1");
    assertThat(host.failures).isEmpty();
    assertThat(host.alarm)
        .startsWith("Not connected to the broker: correct the MQTT broker service")
        .contains("Unknown scheme 'gopher'")
        .hasSizeLessThanOrEqualTo(200);
    host.services.put(
        "b", new MqttBroker(broker.url(), "refused", null, null, false, false, false));
    MqttNodesTest.awaitTrue("the alarm ended", () -> host.alarm == null);
  }

  @Test
  void aNodeStoppedWhileItsSettingsCannotBeUsedDoesNotConnectLater() throws Exception {
    broker = new AnsweringBroker((n, level) -> 0);
    start("gopher://127.0.0.1:1");
    node.stop(host);
    host.services.put(
        "b", new MqttBroker(broker.url(), "refused", null, null, false, false, false));
    Thread.sleep(300); // 30 of the shortest waits
    assertThat(broker.levels).isEmpty();
  }

  /** The MQTT client refuses a client id over 65,535 bytes itself: its thread used to end. */
  @Test
  void aClientIdTheClientDoesNotTakeIsAnAlarmAndNoFailure() throws Exception {
    broker = new AnsweringBroker((n, level) -> 0);
    host = new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", 0));
    host.recordFailures = true;
    host.services.put(
        "b", new MqttBroker(broker.url(), "x".repeat(70_000), null, null, false, false, false));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue(
        "tried again",
        () -> host.logLines.stream().filter(l -> l.contains("Cannot set up")).count() >= 2);
    assertThat(host.alarm).startsWith("Not connected to the broker since ");
    assertThat(host.failures).isEmpty();
  }

  @Test
  void theSubscriptionAlarmKeepsWhatToDoWithALongTopic() {
    assertThat(MqttShared.subscriptionRefusedAlarm("x".repeat(500), 300_000))
        .hasSizeLessThanOrEqualTo(200)
        .contains("change the topic")
        .endsWith("Trying again in 300 seconds.");
  }

  /** A refused client id says the version is taken; a refused version is asked for at both. */
  @Test
  void theVersionToAskForNextFollowsWhatWasRefused() {
    int both = org.eclipse.paho.client.mqttv3.MqttConnectOptions.MQTT_VERSION_DEFAULT;
    int only311 = org.eclipse.paho.client.mqttv3.MqttConnectOptions.MQTT_VERSION_3_1_1;
    var clientId = new MqttRefusals();
    assertThat(clientId.version()).isEqualTo(both);
    assertThat(clientId.failed(2)).isEqualTo(MqttRefusals.Kind.ASK_AGAIN);
    assertThat(clientId.version()).isEqualTo(only311);
    assertThat(clientId.failed(2)).isEqualTo(MqttRefusals.Kind.MUST_CHANGE);
    assertThat(clientId.version()).isEqualTo(only311);
    var version = new MqttRefusals();
    assertThat(version.failed(1)).isEqualTo(MqttRefusals.Kind.ASK_AGAIN);
    assertThat(version.version()).isEqualTo(only311);
    assertThat(version.failed(1)).isEqualTo(MqttRefusals.Kind.MUST_CHANGE);
    assertThat(version.version()).isEqualTo(both);
  }

  /** An outage between two refused sign-ins must not start the count again. */
  @Test
  void anOutageBetweenRefusedSignInsKeepsTheCount() {
    var r = new MqttRefusals();
    r.failed(4);
    r.failed(4);
    r.failed(32103);
    r.failed(4);
    assertThat(r.givenUp()).isFalse();
    r.failed(4);
    assertThat(r.givenUp()).isTrue();
    r.clear();
    assertThat(r.givenUp()).isFalse();
  }

  private MqttShared.Link open(List<Long> waits, List<String> ends, long giveUpMillis) {
    return MqttShared.open(
        new MqttShared.Settings(broker.url(), "refused", "someone", "wrong"),
        giveUpMillis,
        new MqttShared.Events() {
          @Override
          public void retrying(MqttShared.Retry retry) {
            waits.add(retry.waitMillis());
          }

          @Override
          public void signInStopped(Throwable refusal) {
            ends.add("stopped");
          }

          @Override
          public void failed(String why, Throwable cause) {
            ends.add("failed: " + why);
          }
        });
  }

  /** The engine's restarts used to sign in at 0, 2 and 32 seconds and after 5 1/2 minutes. */
  @Test
  void theFiveSignInsAreSpreadOverMoreThanFiveAndAHalfMinutes() throws Exception {
    broker = new AnsweringBroker((n, level) -> 4);
    MqttShared.jitter = () -> 0.8; // never earlier
    var waits = new CopyOnWriteArrayList<Long>();
    var ends = new CopyOnWriteArrayList<String>();
    var link = open(waits, ends, 0);
    try {
      MqttNodesTest.awaitTrue("stopped", () -> !ends.isEmpty());
      // the first connect signs in twice: at MQTT 3.1.1 and at 3.1
      assertThat(waits).containsExactly(20L, 300L, 3300L);
      assertThat(broker.levels).hasSize(5);
    } finally {
      link.close();
    }
  }

  /** A broker of MQTT 3.1 only costs two sign-ins a connect: its last wait is as long. */
  @Test
  void theLastWaitIsTheLongOneHoweverManySignInsAConnectCosts() {
    var r = new MqttRefusals();
    r.failed(4);
    assertThat(r.signInWaitSeconds()).isEqualTo(2);
    assertThat(r.failed(1)).isEqualTo(MqttRefusals.Kind.ASK_AGAIN);
    r.failed(4);
    assertThat(r.givenUp()).isFalse();
    assertThat(r.signInWaitSeconds()).isEqualTo(330);
  }

  /** A failed node is started again by the engine three times, with four sign-ins each time. */
  @Test
  void giveUpAfterDoesNotFailTheNodeWhileItsSignInIsRefused() throws Exception {
    broker = new AnsweringBroker((n, level) -> 4);
    var ends = new CopyOnWriteArrayList<String>();
    var link = open(new CopyOnWriteArrayList<>(), ends, 200);
    try {
      MqttNodesTest.awaitTrue("an end", () -> !ends.isEmpty());
      assertThat(ends).containsExactly("stopped");
    } finally {
      link.close();
    }
  }

  /** Some brokers refuse every sign-in while they start. */
  @Test
  void aBrokerThatRefusesForAWhileIsConnectedToOnceItAccepts() throws Exception {
    // Within the long wait of 3.3 s, and after five sign-ins with short waits: a refused connect
    // alone takes up to 0.3 s.
    long accepts = System.nanoTime() + 3_000_000_000L;
    broker = new AnsweringBroker((n, level) -> System.nanoTime() < accepts ? 4 : 0);
    start(broker.url());
    MqttNodesTest.awaitTrue(
        "connected", () -> host.logLines.stream().anyMatch(l -> l.contains("Connected to ")));
    assertThat(host.alarm).as(what()).isNull();
    assertThat(host.failures).as(what()).isEmpty();
  }

  /** Both nodes of the service move, to one connection, and the old password is not tried again. */
  @Test
  void aPasswordCorrectedBetweenTheSignInsIsUsedForTheNextOne() throws Exception {
    var tried = new CopyOnWriteArrayList<String>();
    try (var checking =
        new EmbeddedBroker(
            (client, user, password) -> {
              tried.add(new String(password));
              return "right".equals(new String(password));
            })) {
      start(checking.url());
      var second = new TestHost<>(new MqttIn.Config("b", "other/#", 1, "text", 0));
      second.services.putAll(host.services);
      var other = new MqttIn();
      other.start(second);
      try {
        MqttNodesTest.awaitTrue("the long wait", () -> tried.size() == 4);
        var corrected =
            new MqttBroker(checking.url(), "refused", "someone", "right", false, false, false);
        long at = System.nanoTime();
        host.services.put("b", corrected);
        second.services.put("b", corrected);
        for (var h : List.of(host, second)) {
          MqttNodesTest.awaitTrue(
              "connected", () -> h.logLines.stream().anyMatch(l -> l.contains("Connected to ")));
          assertThat(h.alarm).isNull();
        }
        assertThat(System.nanoTime() - at).as("not after the long wait").isLessThan(3_000_000_000L);
        assertThat(tried).containsExactly("wrong", "wrong", "wrong", "wrong", "right");
        assertThat(MqttShared.openConnections()).isEqualTo(1);
        assertThat(host.failures).isEmpty();
      } finally {
        other.stop(second);
      }
      node.stop(host);
      node = null;
    }
  }

  /** The node was stopped in the long wait: the corrected password must not start it again. */
  @Test
  void aNodeStoppedBetweenTheSignInsDoesNotSignInLater() throws Exception {
    broker = new AnsweringBroker((n, level) -> 4);
    start(broker.url());
    MqttNodesTest.awaitTrue("the long wait", () -> broker.levels.size() == 4);
    node.stop(host);
    host.services.put(
        "b", new MqttBroker(broker.url(), "refused", "someone", "right", false, false, false));
    Thread.sleep(4500); // past the long wait of 3.3 s
    assertThat(broker.levels).hasSize(4);
  }

  /** Stopped: no sign-in with what was refused; another password gets five of its own. */
  @Test
  void aStoppedNodeSignsInAgainOnlyWithAnotherPassword() throws Exception {
    var tried = new CopyOnWriteArrayList<String>();
    try (var checking =
        new EmbeddedBroker(
            (client, user, password) -> {
              tried.add(new String(password));
              return "right".equals(new String(password));
            })) {
      start(checking.url());
      java.util.function.BooleanSupplier stopped =
          () -> host.alarm != null && host.alarm.startsWith("Not trying again: ");
      MqttNodesTest.awaitTrue("stopped", stopped);
      Thread.sleep(500); // ten looks at the service
      assertThat(tried).containsOnly("wrong").hasSize(5);
      host.services.put(
          "b", new MqttBroker(checking.url(), "refused", "someone", "new", false, false, false));
      MqttNodesTest.awaitTrue("tried", () -> tried.contains("new"));
      MqttNodesTest.awaitTrue("stopped again", () -> tried.size() == 10 && stopped.getAsBoolean());
      Thread.sleep(500);
      assertThat(tried.subList(5, tried.size())).containsOnly("new").hasSize(5);
      host.services.put(
          "b", new MqttBroker(checking.url(), "refused", "someone", "right", false, false, false));
      MqttNodesTest.awaitTrue(
          "connected", () -> host.logLines.stream().anyMatch(l -> l.contains("Connected to ")));
      assertThat(host.alarm).isNull();
      assertThat(host.failures).isEmpty();
      assertThat(tried).hasSize(11);
      node.stop(host);
      node = null;
    }
  }

  /** MQTT In and MQTT Out of one service: five sign-ins for both, and both go on by themselves. */
  @Test
  void mqttOutStopsAndGoesOnLikeMqttInOnTheSameConnection() throws Exception {
    var tried = new CopyOnWriteArrayList<String>();
    try (var checking =
        new EmbeddedBroker(
            (client, user, password) -> {
              tried.add(new String(password));
              return "right".equals(new String(password));
            })) {
      start(checking.url());
      var outHost = new TestHost<>(new MqttOut.Config("b", "plant/x", 0, false, null, null, 5));
      outHost.services.putAll(host.services);
      var out = new MqttOut();
      out.start(outHost);
      try {
        for (var h : List.of(host, outHost)) {
          MqttNodesTest.awaitTrue(
              "stopped", () -> h.alarm != null && h.alarm.startsWith("Not trying again: "));
        }
        assertThat(tried).containsOnly("wrong").hasSize(5);
        var corrected =
            new MqttBroker(checking.url(), "refused", "someone", "right", false, false, false);
        host.services.put("b", corrected);
        outHost.services.put("b", corrected);
        MqttNodesTest.awaitTrue("connected", () -> host.alarm == null && outHost.alarm == null);
        out.onMessage(TestMessage.of("\"on\""), outHost);
        MqttNodesTest.awaitTrue("received", () -> !host.emitted.isEmpty());
        assertThat(tried).hasSize(6);
        assertThat(MqttShared.openConnections()).isEqualTo(1);
      } finally {
        out.stop(outHost);
      }
      node.stop(host);
      node = null;
    }
  }

  /** A node may take a while to leave: what was refused is not tried again for it meanwhile. */
  @Test
  void theRefusedSignInWaitsForTheNodesThatLeave() throws Exception {
    broker = new AnsweringBroker((n, level) -> 4);
    var link = new java.util.concurrent.atomic.AtomicReference<MqttShared.Link>();
    var opened = new java.util.concurrent.CountDownLatch(1);
    link.set(
        MqttShared.open(
            new MqttShared.Settings(broker.url(), "refused", "someone", "wrong"),
            0,
            new MqttShared.Events() {
              @Override
              public boolean signInChanged() {
                Thread.ofVirtual()
                    .start(
                        () -> {
                          try {
                            opened.await();
                            Thread.sleep(1500); // the next try would come after 20 ms
                          } catch (InterruptedException e) {
                            return;
                          }
                          link.get().close();
                        });
                return true;
              }
            }));
    opened.countDown();
    MqttNodesTest.awaitTrue("left", () -> link.get().ended());
    assertThat(broker.levels).as("the first connect's two sign-ins alone").hasSize(2);
  }

  /** A service that cannot be read is no other sign-in: the node waits for one that can. */
  @Test
  void aStoppedNodeStaysStoppedWhileItsServiceCannotBeRead() throws Exception {
    broker = new AnsweringBroker((n, level) -> 4);
    start(broker.url());
    awaitStopped();
    host.services.remove("b");
    Thread.sleep(500); // ten looks at the service
    assertThat(host.logLines).noneMatch(l -> l.contains("sign-in has changed"));
    assertThat(host.alarm).startsWith("Not trying again: ");
    broker.code = (n, level) -> 0;
    host.services.put(
        "b", new MqttBroker(broker.url(), "refused", "someone", "right", false, false, false));
    MqttNodesTest.awaitTrue("connected", () -> host.alarm == null);
  }

  /** Stopped between the look that saw the new password and the connection with it. */
  @Test
  void aNodeStoppedWhileItsSignInChangesOpensNoConnection() throws Exception {
    broker = new AnsweringBroker((n, level) -> 4);
    start(broker.url());
    awaitStopped();
    var outHost = new TestHost<>(new MqttOut.Config("b", "plant/x", 0, false, null, null, 5));
    outHost.services.putAll(host.services);
    var out = new MqttOut();
    out.start(outHost);
    MqttNodesTest.awaitTrue(
        "MQTT Out stopped too",
        () -> outHost.alarm != null && outHost.alarm.startsWith("Not trying again: "));
    int tried = broker.levels.size();
    var corrected =
        new MqttBroker(broker.url(), "refused", "someone", "right", false, false, false);
    synchronized (node.startLock) {
      synchronized (out.startLock) {
        host.services.put("b", corrected);
        outHost.services.put("b", corrected);
        Thread.sleep(500); // both looks have seen it and wait for these locks
        node.stop(host);
        out.stop(outHost);
      }
    }
    node = null;
    Thread.sleep(500);
    assertThat(broker.levels).hasSize(tried);
    assertThat(MqttShared.openConnections()).isZero();
    assertThat(host.logLines).noneMatch(l -> l.contains("sign-in has changed"));
    assertThat(outHost.logLines).noneMatch(l -> l.contains("sign-in has changed"));
  }
}
