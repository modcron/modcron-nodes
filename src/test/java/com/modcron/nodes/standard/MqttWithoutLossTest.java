// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Configs;
import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.DoubleSupplier;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * MQTT In without loss: a QoS 1/2 message is acknowledged to the broker only once the flow has
 * taken it, and with 'Keep messages while away' the broker keeps what is published while the node
 * is away. A real broker (Moquette); the flow is a fake ({@link TestHost}) or the real engine
 * ({@link NodeHarness}).
 */
class MqttWithoutLossTest {
  static final String REASON =
      "MQTT In: the inbox of gate-node is closed for want of memory; try again later";

  EmbeddedBroker broker;
  MqttClient publisher;
  final List<MqttIn> started = new ArrayList<>();
  final List<TestHost<MqttIn.Config>> hosts = new ArrayList<>();
  DoubleSupplier savedJitter;

  @BeforeEach
  void start() throws Exception {
    broker = new EmbeddedBroker();
    publisher = new MqttClient(broker.url(), "publisher", new MemoryPersistence());
    publisher.connect();
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 20; // the busy back-off: 20, 40, 80 ... 600 ms
    MqttShared.jitter = () -> 1.0;
  }

  @AfterEach
  void stop() throws Exception {
    for (int i = 0; i < started.size(); i++) {
      started.get(i).stop(hosts.get(i));
    }
    MqttShared.beforeAck = null;
    MqttShared.afterAck = null;
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    publisher.disconnect();
    publisher.close();
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  /** A connections share with room for this many small messages, and half of one more. */
  static MqttNotReadLossTest.CountedShare roomFor(int messages) {
    long each =
        MqttShared.frameBytes(new MqttShared.Incoming("plant/a", new byte[8], 1, false, false, null));
    return new MqttNotReadLossTest.CountedShare(messages * each + each / 2);
  }

  /** A fake flow on a server whose connections share is this one. */
  static TestHost<MqttIn.Config> hostOn(
      com.modcron.node.NodeConnections share, MqttIn.Config config) {
    return new TestHost<>(config) {
      @Override
      public com.modcron.node.NodeConnections connections() {
        return share == null ? super.connections() : share;
      }
    };
  }

  /** An MQTT In on a fake flow, started, on a service of this client id. */
  TestHost<MqttIn.Config> node(String clientId, String topic, int qos) throws Exception {
    return node(clientId, topic, qos, null);
  }

  TestHost<MqttIn.Config> node(
      String clientId, String topic, int qos, com.modcron.node.NodeConnections share)
      throws Exception {
    var h = hostOn(share, new MqttIn.Config("b", topic, qos, "text", 0));
    h.services.put("b", new MqttBroker(broker.url(), clientId, null, null, false, false));
    var in = new MqttIn();
    hosts.add(h);
    started.add(in);
    in.start(h);
    MqttNodesTest.awaitTrue(
        "subscribed to " + topic, () -> broker.subscriptions().contains(clientId + ": " + topic));
    return h;
  }

  /**
   * Publishes and waits for the broker's acknowledgement. Paho's client frees a place in its window
   * of 10 unacknowledged publishes a moment after the acknowledgement has been handed to the waiter,
   * so a fast loop of publishes can meet "Too many publishes in progress" on the test's own
   * publisher: it asks again until the place is free (the window being full is not what the tests
   * are about).
   */
  void publish(String topic, String body, int qos) throws Exception {
    long end = System.nanoTime() + java.time.Duration.ofSeconds(30).toNanos();
    while (true) {
      try {
        publisher.publish(topic, body.getBytes(StandardCharsets.UTF_8), qos, false);
        return;
      } catch (org.eclipse.paho.client.mqttv3.MqttException e) {
        if (e.getReasonCode() != org.eclipse.paho.client.mqttv3.MqttException.REASON_CODE_MAX_INFLIGHT
            || System.nanoTime() > end) {
          throw e;
        }
        Thread.sleep(5);
      }
    }
  }

  static List<String> bodies(TestHost<?> h) {
    return h.emitted.stream()
        .map(e -> ((Message) e[1]).payload().path("payload").asString())
        .toList();
  }

  static String body(Message m) {
    return m.payload().path("payload").asString();
  }

  @Test
  void aBusyFlowAtQos1DropsNothingAndTheMessagesArriveInOrderOnceItTakesThemAgain()
      throws Exception {
    var h = node("acks-busy", "plant/#", 1);
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 1; i <= 5; i++) {
      publish("plant/a", "m" + i, 1);
    }
    MqttNodesTest.awaitTrue(
        "the waiting alarm",
        () ->
            h.alarm != null
                && h.alarm.matches(
                    "waiting for the flow to take messages: [1-5] held at the broker"));
    Thread.sleep(400); // a few offers again, all refused
    assertThat(h.emitted).as("nothing taken while the flow refuses").isEmpty();
    assertThat(h.alarm).doesNotContain("dropped");
    assertThat(h.logLines.stream().filter(l -> l.startsWith("warn: ")))
        .as("the refusal is in the node log, at most one line per 10 s")
        .singleElement()
        .asString()
        .contains("gate-node");

    h.emitRefusal = null;

    MqttNodesTest.awaitTrue("all five taken", () -> h.emitted.size() >= 5);
    MqttNodesTest.awaitTrue("the alarm ends", () -> h.alarm == null);
    Thread.sleep(300);
    assertThat(bodies(h)).as("none dropped, none twice, in order").containsExactly(
        "m1", "m2", "m3", "m4", "m5");
  }

  @Test
  void aSharedClientHoldsBackTheOtherNodeWhichSaysSoAndNamesTheCure() throws Exception {
    var refusing = node("acks-shared", "a/#", 1);
    var held = node("acks-shared", "b/#", 1);
    assertThat(MqttShared.openConnections()).as("one client for both").isEqualTo(1);
    refusing.emitRefusal = new Overloaded(REASON);
    publish("a/1", "x", 1);
    publish("b/1", "y", 1);

    MqttNodesTest.awaitTrue(
        "the held-back alarm", () -> held.alarm != null && held.alarm.startsWith("held back"));
    assertThat(held.alarm)
        .isEqualTo(
            "held back: another node on this broker connection (topic a/#) is not taking"
                + " messages, 1 waiting here. Give this node its own MQTT broker service with its"
                + " own client id.");
    // a reconnect on a starved machine may put its own alarm up for a moment: wait for this one
    MqttNodesTest.awaitTrue(
        "the waiting alarm",
        () -> refusing.alarm != null && refusing.alarm.startsWith("waiting for the flow to take messages: "));
    Thread.sleep(300);
    assertThat(held.emitted).as("behind the refused message, in line").isEmpty();

    refusing.emitRefusal = null;

    MqttNodesTest.awaitTrue(
        "both taken", () -> refusing.emitted.size() == 1 && held.emitted.size() == 1);
    assertThat(bodies(refusing)).containsExactly("x");
    assertThat(bodies(held)).containsExactly("y");
    MqttNodesTest.awaitTrue(
        "both alarms end", () -> refusing.alarm == null && held.alarm == null);
  }

  @Test
  void atQos0ABusyFlowStillDropsWithItsAlarm() throws Exception {
    var h = node("acks-qos0", "plant/#", 0);
    h.emitRefusal = new Overloaded(REASON);
    publish("plant/a", "lost", 0);
    MqttNodesTest.awaitTrue(
        "the dropped alarm",
        () ->
            h.alarm != null
                && h.alarm.startsWith("the flow is backed up: 1 message on plant/# dropped"));
    h.emitRefusal = null;
    publish("plant/a", "after", 0);
    MqttNodesTest.awaitTrue("taken", () -> h.emitted.size() == 1);
    Thread.sleep(300);
    assertThat(bodies(h)).as("not offered again: fire and forget").containsExactly("after");
    MqttNodesTest.awaitTrue("no alarm", () -> h.alarm == null);
  }

  /**
   * A refused QoS 1 head must not stop Paho's reading. QoS 0 traffic for
   * another node on the same client keeps flowing (out of the line), an MQTT Out on the same
   * service publishes at once, and the connection is not lost (MqttHeldLoadMeasure: 90 s).
   */
  @Test
  void aRefusedQos1HeadDoesNotStopQos0OrMqttOutOnTheSameClient() throws Exception {
    var refusing = node("acks-f1", "load/#", 1);
    var zero = node("acks-f1", "zero/#", 0);
    var lost = new java.util.concurrent.atomic.AtomicInteger();
    var out =
        MqttShared.open(
            refusing.services.get("b") instanceof MqttBroker b ? b.settings() : null,
            0,
            new MqttShared.Events() {
              @Override
              public void lost(String why) {
                lost.incrementAndGet();
              }
            });
    try {
      refusing.emitRefusal = new Overloaded(REASON);
      for (int i = 1; i <= 30; i++) {
        publish("load/a", "m" + i, 1); // past the broker's window of 10
      }
      MqttNodesTest.awaitTrue(
          "the waiting alarm",
          () -> refusing.alarm != null && refusing.alarm.startsWith("waiting for the flow"));
      Thread.sleep(300);
      for (int i = 0; i < 100; i++) {
        publish("zero/a", "z" + i, 0);
      }
      MqttNodesTest.awaitTrue("QoS 0 taken meanwhile", () -> zero.emitted.size() == 100);
      // acknowledged by the broker while the QoS 1 head is held (it throws at its 5 s limit if the
      // held message stopped it); how fast is no judgement on a loaded machine
      out.publish("outgoing/x", "p".getBytes(StandardCharsets.UTF_8), 1, false, 5_000);
      assertThat(lost.get()).isZero();

      refusing.emitRefusal = null;
      MqttNodesTest.awaitTrue("all 30 taken", () -> refusing.emitted.size() >= 30);
      Thread.sleep(300);
      List<String> want = new ArrayList<>();
      for (int i = 1; i <= 30; i++) want.add("m" + i);
      assertThat(bodies(refusing)).as("in order, once each").isEqualTo(want);
    } finally {
      out.close();
    }
  }

  /**
   * A full line, the broker's window as large as ours: once the head is taken and acknowledged, the
   * broker sends the next one at once, maybe before the head has left the line (a loaded machine).
   * That one is held, not found the line full and dropped.
   */
  @Test
  void theMessageAfterAnAcknowledgedHeadIsHeldEvenBeforeTheHeadLeavesTheLine() throws Exception {
    var h = node("acks-next", "plant/#", 1);
    var first = new AtomicBoolean();
    MqttShared.afterAck =
        () -> {
          if (first.compareAndSet(false, true)) {
            try {
              Thread.sleep(500); // the head acknowledged, still in line: the broker sends m11
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 1; i <= 12; i++) {
      publish("plant/a", "m" + i, 1); // the broker's window of 10 full, two queued behind it
    }
    MqttNodesTest.awaitTrue(
        "ten held",
        () -> h.alarm != null && h.alarm.startsWith("waiting for the flow to take messages: 10 "));
    h.emitRefusal = null;

    MqttNodesTest.awaitTrue(
        "all twelve taken, or one dropped",
        () -> h.emitted.size() >= 12 || started.get(0).refusedTotal.get() > 0);
    Thread.sleep(300);
    assertThat(started.get(0).refusedTotal.get()).as("none dropped as an overflow").isZero();
    List<String> want = new ArrayList<>();
    for (int i = 1; i <= 12; i++) want.add("m" + i);
    assertThat(bodies(h)).as("none dropped, in order, once each").isEqualTo(want);
  }

  /**
   * A broker window above what the server's connections share has room for (here Moquette's 10 above
   * 4), at a clean session: the messages past it are acknowledged and dropped, and that is said: a warn line of its own
   * (not under the refusals' limit), the ones in between counted on the next line, and the drop
   * alarm, which a take does not end; it stands until 10 minutes after the last drop.
   */
  @Test
  void dropsForWantOfRoomInTheShareAreSaidInTheLogAndTheAlarmStandsTenMinutes() throws Exception {
    var h = node("acks-over", "plant/#", 1, roomFor(4));
    MqttIn in = started.get(0);
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 1; i <= 10; i++) {
      publish("plant/a", "m" + i, 1); // all ten inside Moquette's window; room for four
    }
    MqttNodesTest.awaitTrue("six dropped", () -> in.refusedTotal.get() == 6);
    List<String> warns =
        h.logLines.stream().filter(l -> l.startsWith("warn: A message on plant/a")).toList();
    assertThat(warns)
        .as("the first drop said at once, its own line beside the refusal's")
        .singleElement()
        .asString()
        .contains("acknowledged and dropped: the server's connections memory");
    MqttNodesTest.awaitTrue(
        "the alarm counts all six at once",
        () -> h.alarm != null && h.alarm.startsWith("6 messages on plant/# dropped since "));

    h.emitRefusal = null;
    MqttNodesTest.awaitTrue("the four held taken", () -> h.emitted.size() >= 4);
    Thread.sleep(300);
    assertThat(bodies(h)).containsExactly("m1", "m2", "m3", "m4");
    assertThat(h.alarm).as("a take does not end the drop alarm").isNotNull();

    h.advance(Duration.ofMinutes(1));
    h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now()));
    assertThat(h.logLines)
        .as("the five the limit held back are written by the timer")
        .anyMatch(
            l ->
                l.startsWith("warn: 5 more messages (the last on plant/a) acknowledged and"
                    + " dropped since "));
    assertThat(h.alarm)
        .as("the alarm still says the count")
        .startsWith("6 messages on plant/# dropped since ")
        .endsWith("the server's connections memory had no room to hold them (see the node log)");

    publish("plant/a", "after", 1);
    MqttNodesTest.awaitTrue("taken", () -> h.emitted.size() >= 5);
    h.advance(Duration.ofMinutes(8));
    h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now()));
    assertThat(h.alarm).as("nine minutes after the last drop: it stands").isNotNull();

    h.advance(Duration.ofMinutes(1));
    h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now()));
    assertThat(h.alarm).as("ten minutes after the last drop: it ends").isNull();
    assertThat(h.registrationClosed).as("and its timer with it").isTrue();
  }

  /**
   * Gating test: the flow busy for longer than the keepalive (shortened to 2
   * s), at a clean session, the share's room below the broker's window. Every QoS 1 message published
   * arrives or is counted (refused, or lost at a drop), none silently missing, the connection is
   * not lost, and an MQTT Out on the same service keeps publishing meanwhile.
   */
  @Test
  void aFlowBusyLongerThanTheKeepaliveLosesNothingSilentlyAndMqttOutGoesOn() throws Exception {
    MqttShared.keepAliveSeconds = 2;
    try {
      var h = hostOn(roomFor(4), new MqttIn.Config("b", "load/#", 1, "text", 0));
      h.services.put("b", new MqttBroker(broker.url(), "acks-gate", null, null, false, false));
      var in = new MqttIn();
      hosts.add(h);
      started.add(in);
      in.start(h);
      MqttNodesTest.awaitTrue(
          "subscribed", () -> broker.subscriptions().contains("acks-gate: load/#"));
      var lost = new java.util.concurrent.atomic.AtomicInteger();
      var out =
          MqttShared.open(
              ((MqttBroker) h.services.get("b")).settings(),
              0,
              new MqttShared.Events() {
                @Override
                public void lost(String why) {
                  lost.incrementAndGet();
                }
              });
      try {
        h.emitRefusal = new Overloaded(REASON);
        int published = 0;
        int publishes = 0;
        long end = System.nanoTime() + 7_000_000_000L; // 3.5 keepalives
        while (System.nanoTime() < end) {
          for (int k = 0; k < 5; k++) {
            publish("load/a", "m" + ++published, 1);
          }
          // acknowledged within 3 s every time, or it throws: not held up by the held message
          // (how many fit in the window is no judgement on a loaded machine)
          out.publish("outgoing/x", "p".getBytes(StandardCharsets.UTF_8), 1, false, 3_000);
          publishes++;
          Thread.sleep(250);
        }
        h.emitRefusal = null;
        int total = published;
        MqttNodesTest.awaitTrue(
            "every message arrived or counted",
            () ->
                bodies(h).stream().distinct().count()
                        + in.refusedTotal.get()
                        + in.lostTotal.get()
                    >= total);
        Thread.sleep(500);
        long arrived = bodies(h).stream().distinct().count();
        System.out.printf(
            "GATE published %d: arrived %d, refused %d, lost at drop %d; MQTT Out %d publishes%n",
            total, arrived, in.refusedTotal.get(), in.lostTotal.get(), publishes);
        assertThat(arrived + in.refusedTotal.get() + in.lostTotal.get())
            .as(
                "published %d: arrived %d, refused %d, lost %d",
                total, arrived, in.refusedTotal.get(), in.lostTotal.get())
            .isEqualTo(total);
        assertThat(bodies(h)).as("no repeats").doesNotHaveDuplicates();
        assertThat(lost.get()).as("the connection was not lost").isZero();
        assertThat(publishes).as("MQTT Out went on through the whole window").isPositive();
      } finally {
        out.close();
      }
    } finally {
      MqttShared.keepAliveSeconds = 30;
    }
  }

  /**
   * More QoS 1 publishes at once than Paho's window of in-flight ones (10) are not refused with
   * Paho's "Too many publishes in progress": each waits for a free place and is published.
   */
  @Test
  void moreConcurrentQos1PublishesThanPahosWindowAreAllPublished() throws Exception {
    var out =
        MqttShared.open(
            new MqttBroker(broker.url(), "burst-out", null, null, false, false).settings(),
            0,
            new MqttShared.Events() {});
    try {
      int n = 60;
      var pool = java.util.concurrent.Executors.newFixedThreadPool(n);
      var go = new java.util.concurrent.CountDownLatch(1);
      List<java.util.concurrent.Future<Object>> results = new ArrayList<>();
      for (int i = 0; i < n; i++) {
        int k = i;
        results.add(
            pool.submit(
                () -> {
                  go.await();
                  out.publish("burst/x", ("p" + k).getBytes(StandardCharsets.UTF_8), 1, false, 30_000);
                  return null;
                }));
      }
      go.countDown();
      for (var r : results) r.get(60, TimeUnit.SECONDS);
      pool.shutdown();
    } finally {
      out.close();
    }
  }

  /** Paho's callback queue, which a clean reconnect clears, is read to count its loss. */
  @Test
  void pahosCallbackQueueCanBeReadToCountWhatADropLeaves() throws Exception {
    var c =
        new org.eclipse.paho.client.mqttv3.MqttAsyncClient(
            broker.url(), "acks-reflect", new MemoryPersistence());
    try {
      var comms = org.eclipse.paho.client.mqttv3.MqttAsyncClient.class.getDeclaredField("comms");
      comms.setAccessible(true);
      Object cc = comms.get(c);
      var cb = cc.getClass().getDeclaredField("callback");
      cb.setAccessible(true);
      Object callback = cb.get(cc);
      var q = callback.getClass().getDeclaredField("messageQueue");
      q.setAccessible(true);
      @SuppressWarnings("unchecked")
      var queue = (java.util.Vector<Object>) q.get(callback);
      var m = new org.eclipse.paho.client.mqttv3.MqttMessage("x".getBytes());
      m.setQos(1);
      queue.add(new org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish("t/1", m));
      var m0 = new org.eclipse.paho.client.mqttv3.MqttMessage("y".getBytes());
      m0.setQos(0);
      queue.add(new org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish("t/2", m0));
      assertThat(MqttShared.pahoInbound(c))
          .as("the QoS 1 one, not the QoS 0 one")
          .singleElement()
          .extracting(p -> p.getTopicName())
          .isEqualTo("t/1");
    } finally {
      c.close();
    }
  }

  /**
   * What a connection holds is bounded by the server's connections share; with a clean session a
   * QoS 1/2 message past it is acknowledged and dropped with the drop alarm, never by stopping Paho's reading. The
   * alarm stands 10 minutes after the last drop, a take does not end it.
   */
  @Test
  void pastWhatTheConnectionMayHoldAMessageIsDroppedWithTheAlarm() throws Exception {
    var h = node("acks-bound", "plant/#", 1, roomFor(1)); // only the head
    h.emitRefusal = new Overloaded(REASON);
    publish("plant/a", "m1", 1);
    MqttNodesTest.awaitTrue(
        "waiting", () -> h.alarm != null && h.alarm.startsWith("waiting for the flow"));
    publish("plant/a", "m2", 1);
    publish("plant/a", "m3", 1);
    MqttNodesTest.awaitTrue(
        "the alarm counts both drops",
        () -> h.alarm != null && h.alarm.startsWith("2 messages on plant/# dropped since "));
    h.emitRefusal = null;
    MqttNodesTest.awaitTrue("the head taken", () -> h.emitted.size() == 1);
    Thread.sleep(400);
    assertThat(bodies(h)).containsExactly("m1");
    assertThat(h.alarm).as("a take does not end it").isNotNull();
    h.advance(Duration.ofMinutes(10));
    h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now()));
    assertThat(h.alarm).as("ten minutes after the last drop").isNull();
  }

  /**
   * A node that stops while it is offered a message, the connection kept by another node:
   * the message is acknowledged and dropped with a warn line, not left holding a slot of the
   * broker's window (a clean session would never send it again).
   */
  @Test
  void aNodeStoppedBeforeTakingItsMessageOnASharedClientHasItDroppedAndSaid() throws Exception {
    var a = node("acks-f2", "a/#", 1);
    var b = node("acks-f2", "b/#", 1);
    a.emitRefusal = new Overloaded(REASON);
    publish("a/1", "x", 1);
    MqttNodesTest.awaitTrue(
        "waiting", () -> a.alarm != null && a.alarm.startsWith("waiting for the flow"));
    int i = hosts.indexOf(a);
    started.get(i).stop(a); // disabled while b keeps the client
    started.remove(i);
    hosts.remove(i);
    MqttNodesTest.awaitTrue(
        "the warn line",
        () -> a.logLines.stream().anyMatch(l -> l.startsWith("warn: ") && l.contains("stopped")));
    for (int k = 1; k <= 12; k++) {
      publish("b/1", "b" + k, 1);
    }
    MqttNodesTest.awaitTrue("b flows", () -> b.emitted.size() == 12);
    MqttNodesTest.awaitTrue("no alarm", () -> b.alarm == null);
  }

  // ---- with 'Keep messages while away' (the real engine)

  static final String ID = "keep-test";
  static final String TOPIC = "sensors/#";

  NodeHarness keeping() {
    return NodeHarness.of(MqttIn.class)
        .service("broker", new MqttBroker(broker.url(), ID, null, null, null, null, true))
        .config(new MqttIn.Config("broker", TOPIC, 1, "text", null))
        .start();
  }

  void awaitJoined() throws Exception {
    MqttNodesTest.awaitTrue(
        "connected and subscribed",
        () ->
            broker.clientIds().contains(ID) && broker.subscriptions().contains(ID + ": " + TOPIC));
  }

  @Test
  void keepingMessagesWhileAwayDeliversWhatWasPublishedWhileDisabled() throws Exception {
    try (NodeHarness h = keeping()) {
      awaitJoined();
      h.disable();
      MqttNodesTest.awaitTrue("gone from the broker", () -> !broker.clientIds().contains(ID));
      for (int i = 1; i <= 10; i++) {
        publish("sensors/a", "away " + i, 1);
      }
      h.expectNothing(Duration.ofMillis(300));

      h.enable();

      List<String> got = new ArrayList<>();
      for (int i = 1; i <= 10; i++) {
        got.add(body(h.next("out")));
      }
      assertThat(got)
          .containsExactly(
              "away 1", "away 2", "away 3", "away 4", "away 5", "away 6", "away 7", "away 8",
              "away 9", "away 10");
      h.expectNothing(Duration.ofMillis(300));
    }
  }

  /**
   * At least once: a stop between the emit and the acknowledgement leaves the message
   * unacknowledged at the broker, which sends it again once the node is back. Documented in MQTT
   * In's help ("may arrive twice"), the broker service's and the README.
   */
  @Test
  void aStopBetweenEmitAndAcknowledgementGetsTheMessageAgain() throws Exception {
    var inHook = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var first = new AtomicBoolean();
    MqttShared.beforeAck =
        () -> {
          if (first.compareAndSet(false, true)) {
            inHook.countDown();
            try {
              release.await(60, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };
    try (NodeHarness h = keeping()) {
      awaitJoined();
      publish("sensors/a", "once", 1);
      assertThat(inHook.await(60, TimeUnit.SECONDS)).as("emitted, not yet acknowledged").isTrue();
      Message taken = h.next("out");
      assertThat(body(taken)).isEqualTo("once");

      h.disable(); // the stop, between the emit and the acknowledgement
      release.countDown();
      MqttNodesTest.awaitTrue("gone from the broker", () -> !broker.clientIds().contains(ID));

      h.enable();

      Message again = h.next("out");
      assertThat(body(again)).as("sent again: at least once").isEqualTo("once");
      h.expectNothing(Duration.ofMillis(300));
      assertThat(h.received("out")).hasSize(2);
    }
  }

  /**
   * With a kept session the broker keeps sending for a filter no node uses any more
   * (the node redeployed on another topic). Such a message is acknowledged at once, so the line is
   * never blocked, and the filter is unsubscribed, with one info line.
   */
  @Test
  void aKeptFilterNoNodeWantsAnyMoreNeverBlocksTheLineAndIsUnsubscribed() throws Exception {
    var a = new TestHost<>(new MqttIn.Config("b", "a/#", 1, "text", 0));
    a.services.put("b", new MqttBroker(broker.url(), "keep-moved", null, null, null, null, true));
    var first = new MqttIn();
    first.start(a);
    MqttNodesTest.awaitTrue(
        "subscribed to a/#", () -> broker.subscriptions().contains("keep-moved: a/#"));
    first.stop(a); // redeployed on another topic: the session keeps a/#

    var h = new TestHost<>(new MqttIn.Config("b", "b/#", 1, "text", 0));
    h.services.put("b", new MqttBroker(broker.url(), "keep-moved", null, null, null, null, true));
    var moved = new MqttIn();
    hosts.add(h);
    started.add(moved);
    moved.start(h);
    MqttNodesTest.awaitTrue(
        "subscribed to b/#", () -> broker.subscriptions().contains("keep-moved: b/#"));

    publish("a/1", "for nobody", 1);
    publish("b/1", "one", 1);
    MqttNodesTest.awaitTrue("b taken", () -> h.emitted.size() == 1);
    MqttNodesTest.awaitTrue(
        "the info line",
        () -> h.logLines.stream().anyMatch(l -> l.contains("came for no node")));
    assertThat(h.logLines.stream().filter(l -> l.contains("came for no node")))
        .singleElement()
        .asString()
        .startsWith("info: ")
        .contains("unsubscribed a/#");

    // The broker's own record, not subscriptions(): that one forgets a client's filters when its
    // connection ends (the first node's, taken over), which can be before the kept a/# is
    // really unsubscribed, and a/2 then still reached the node.
    MqttNodesTest.awaitTrue(
        "unsubscribed at the broker", () -> broker.unsubscribes().contains("keep-moved: a/#"));
    publish("a/2", "for nobody again", 1); // unsubscribed: the broker no longer sends it
    for (int i = 2; i <= 12; i++) {
      publish("b/1", "b" + i, 1); // nothing is stuck in the line
    }
    // a/2 was published before b2..b12 on the same publisher, so a delivered a/2 would already be
    // in the node log by the time all b are taken: no sleep needed to see it
    MqttNodesTest.awaitTrue("all b taken", () -> h.emitted.size() == 12);
    assertThat(bodies(h)).first().isEqualTo("one");
    assertThat(bodies(h)).last().isEqualTo("b12");
    assertThat(h.logLines.stream().filter(l -> l.contains("came for no node")))
        .as("unsubscribed: no second one")
        .hasSize(1);
    MqttNodesTest.awaitTrue("no alarm", () -> h.alarm == null);
  }

  /**
   * A kept session from an earlier run may hold a wildcard (old/#) this run never
   * subscribed to; unsubscribing the topic does not end it, so the info line is one per topic per
   * 10 minutes, with a count.
   */
  @Test
  void aStaleWildcardFromAnEarlierRunDoesNotFloodTheNodeLog() throws Exception {
    var earlier = new MqttClient(broker.url(), "keep-stale", new MemoryPersistence());
    var o = new org.eclipse.paho.client.mqttv3.MqttConnectOptions();
    o.setCleanSession(false);
    earlier.connect(o);
    earlier.subscribe("old/#", 1);
    earlier.disconnect();
    earlier.close();

    var h = new TestHost<>(new MqttIn.Config("b", "b/#", 1, "text", 0));
    h.services.put("b", new MqttBroker(broker.url(), "keep-stale", null, null, null, null, true));
    var in = new MqttIn();
    hosts.add(h);
    started.add(in);
    in.start(h);
    MqttNodesTest.awaitTrue(
        "subscribed to b/#", () -> broker.subscriptions().contains("keep-stale: b/#"));
    long saved = MqttShared.noteEveryMillis;
    try {
      for (int i = 1; i <= 5; i++) {
        publish("old/x", "stale " + i, 1);
      }
      publish("b/1", "one", 1);
      MqttNodesTest.awaitTrue("b taken", () -> h.emitted.size() == 1);
      Thread.sleep(200);
      assertThat(h.logLines.stream().filter(l -> l.contains("came for no node")))
          .as("one line for five")
          .singleElement()
          .asString()
          .contains("unsubscribed old/x")
          .contains("clear the session at the broker");

      MqttShared.noteEveryMillis = 1;
      publish("old/x", "stale 6", 1);
      MqttNodesTest.awaitTrue(
          "the next line, with the count",
          () -> h.logLines.stream().filter(l -> l.contains("came for no node")).count() == 2);
      assertThat(h.logLines.get(h.logLines.size() - 1)).contains("; 4 more such since the last line");
      assertThat(bodies(h)).containsExactly("one");
    } finally {
      MqttShared.noteEveryMillis = saved;
    }
  }

  // ---- the service setting

  @Test
  void keepingMessagesWhileAwayNeedsAFixedClientIdAndSaysWhy() {
    assertThatThrownBy(() -> new MqttBroker("localhost", " ", null, null, null, null, true))
        .hasMessage(MqttBroker.KEEP_NEEDS_CLIENT_ID);
    var json =
        JsonMapper.builder().build().readTree("{\"url\":\"localhost\",\"keepWhileAway\":true}");
    assertThatThrownBy(() -> Configs.fromJson(MqttBroker.class, json))
        .isInstanceOf(Configs.ConfigError.class)
        .hasMessageContaining("needs a fixed Client id");
    // off by default; on with a client id it is a kept session
    assertThat(Configs.fromJson(MqttBroker.class, JsonMapper.builder().build().readTree(
                "{\"url\":\"localhost\"}"))
            .keepWhileAway())
        .isFalse();
    var kept =
        Configs.fromJson(
            MqttBroker.class,
            JsonMapper.builder()
                .build()
                .readTree("{\"url\":\"localhost\",\"clientId\":\"c1\",\"keepWhileAway\":true}"));
    assertThat(kept.keepWhileAway()).isTrue();
  }
}
