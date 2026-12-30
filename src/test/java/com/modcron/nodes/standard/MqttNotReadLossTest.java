// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.DoubleSupplier;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A QoS 1 message the server has no room to hold is not read: the connection ends before its body
 * arrives, unacknowledged, and is made again. With 'Keep messages while away' nothing may be lost
 * or handed over twice by that: each message is either taken once, or dropped and counted (said in
 * the node log and alarm). A real broker (Moquette); the flow is a fake that refuses while busy; the
 * server's connections share is a counted one with room for two messages.
 */
class MqttNotReadLossTest {
  static final String REASON =
      "MQTT In: the inbox of gate-node is closed for want of memory; try again later";

  EmbeddedBroker broker;
  MqttClient publisher;
  MqttIn node;
  TestHost<MqttIn.Config> host;
  DoubleSupplier savedJitter;

  /** A share of a fixed number of bytes, counted as a server counts it: take fails past it. */
  static final class CountedShare implements com.modcron.node.NodeConnections {
    final long capacity;
    final java.util.concurrent.atomic.AtomicLong used = new java.util.concurrent.atomic.AtomicLong();

    /** What the leases say is the most they could give; -1: not known. */
    final long says;

    CountedShare(long capacity) {
      this(capacity, -1);
    }

    CountedShare(long capacity, long says) {
      this.capacity = capacity;
      this.says = says;
    }

    @Override
    public com.modcron.node.ConnectionLease open(com.modcron.node.ConnectionNeed need) {
      return new com.modcron.node.ConnectionLease() {
        @Override
        public boolean take(long bytes) {
          while (true) {
            long u = used.get();
            if (u + bytes > capacity) {
              return false;
            }
            if (used.compareAndSet(u, u + bytes)) {
              return true;
            }
          }
        }

        @Override
        public void give(long bytes) {
          used.addAndGet(-bytes);
        }

        @Override
        public long capacity() {
          return says;
        }

        @Override
        public void close() {}
      };
    }
  }

  @BeforeEach
  void start() throws Exception {
    broker = new EmbeddedBroker();
    publisher = new MqttClient(broker.url(), "publisher", new MemoryPersistence());
    publisher.connect();
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 20;
    MqttShared.jitter = () -> 1.0;
  }

  @AfterEach
  void stop() throws Exception {
    if (node != null) {
      node.stop(host);
    }
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    publisher.disconnect();
    publisher.close();
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  static String head(Object[] emitted) {
    String s = ((com.modcron.node.Message) emitted[1]).payload().path("payload").asString();
    return s.indexOf('x') < 0 ? s : s.substring(0, s.indexOf('x'));
  }

  List<String> taken() {
    return host.emitted.stream().map(MqttNotReadLossTest::head).toList();
  }

  /**
   * Ten messages of 20 KB (counted before they are read), room for two, the flow busy and then
   * taking again, nothing more published; returns what was taken, in order, once every message was
   * taken or dropped-and-counted (or 60 s passed), and a moment after.
   */
  List<String> runShape(String clientId) throws Exception {
    var share = new CountedShare(2 * (20 * 1024 + 1000));
    host =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }
        };
    host.services.put("b", new MqttBroker(broker.url(), clientId, null, null, null, null, true));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue(
        "subscribed", () -> broker.subscriptions().contains(clientId + ": plant/#"));
    host.emitRefusal = new Overloaded(REASON);
    for (int i = 1; i <= 10; i++) {
      String head = "n" + i;
      publisher.publish(
          "plant/a", (head + "x".repeat(20 * 1024)).getBytes(StandardCharsets.UTF_8), 1, false);
    }
    MqttNodesTest.awaitTrue(
        "not read", () -> host.logLines.stream().anyMatch(l -> l.contains("was not read")));
    Thread.sleep(1_000);
    assertThat(host.emitted).as("nothing taken while the flow refuses").isEmpty();

    host.emitRefusal = null;
    alarmsAtResume = host.alarms.size();

    long end = System.currentTimeMillis() + 60_000;
    while (taken().stream().distinct().count() + node.refusedTotal.get() < 10
        && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    Thread.sleep(6_000); // longer than Moquette's resend of what is in flight (5 s)
    return taken();
  }

  /** How many alarms were raised when the flow took again. */
  int alarmsAtResume;

  String what(List<String> taken, String clientId) {
    return "taken "
        + taken
        + ", dropped and counted "
        + node.refusedTotal.get()
        + ", connects "
        + broker.connects(clientId);
  }

  /** Every message gets through (taken, or dropped and counted) once the flow takes again. */
  @Test
  void notReadForWantOfRoomStillLetsEveryMessageThrough() throws Exception {
    List<String> taken = runShape("notread-progress");
    assertThat(taken.stream().distinct().count() + node.refusedTotal.get())
        .as("each message taken or dropped-and-counted: " + what(taken, "notread-progress"))
        .isEqualTo(10);
  }

  /** And none is handed over twice: the acknowledgements of the ones taken reach the broker. */
  @Test
  void notReadForWantOfRoomHandsNothingOverTwice() throws Exception {
    List<String> taken = runShape("notread-twice");
    assertThat(taken).as("each taken once: " + what(taken, "notread-twice")).doesNotHaveDuplicates();
    assertThat(taken.size() + node.refusedTotal.get())
        .as("every message through: " + what(taken, "notread-twice"))
        .isEqualTo(10);
  }

  /**
   * The alarm of a message not read is up from the first connection ended for it, stays while the
   * connection keeps ending for it, and ends when a message is taken.
   */
  @Test
  void theNotReadAlarmIsUpFromTheFirstEndAndEndsWithATake() throws Exception {
    var share = new CountedShare(64 * 1024);
    share.used.set(64 * 1024); // other connections hold it all
    host =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }
        };
    host.services.put("b", new MqttBroker(broker.url(), "notread-alarm", null, null, null, null, true));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue(
        "subscribed", () -> broker.subscriptions().contains("notread-alarm: plant/#"));
    publisher.publish(
        "plant/a", ("big" + "x".repeat(20 * 1024)).getBytes(StandardCharsets.UTF_8), 1, false);
    MqttNodesTest.awaitTrue(
        "up after the first end", () -> host.alarm != null && host.alarm.contains("was not read"));
    assertThat(node.notReadTotal.get()).as("the first end").isEqualTo(1);
    String alarm = host.alarm;
    MqttNodesTest.awaitTrue("ended again", () -> broker.connects("notread-alarm") >= 3);
    assertThat(host.alarm).as("it stays while the connection keeps ending for it").isEqualTo(alarm);

    share.used.set(0); // room again
    MqttNodesTest.awaitTrue("taken", () -> host.emitted.size() == 1);
    MqttNodesTest.awaitTrue("the alarm ends with the take", () -> host.alarm == null);
  }

  /**
   * The advice of a message not read follows why there was no room, as far as it is known; the
   * words other code reads are an interface (test-rules 9.3).
   */
  @Test
  void theAdviceFollowsWhyThereWasNoRoomAndItsWordsArePinned() {
    assertThat(MqttReadGate.NOT_READ_NEVER_WORDS).isEqualTo("remove this client's session at the broker");
    assertThat(MqttReadGate.NOT_READ_HELD_WORDS)
        .isEqualTo("it is read once the flow has taken the messages before it");
    var never = MqttReadGate.notRead(20_000, "t", "why", MqttReadGate.Room0.NEVER);
    assertThat(never.words).contains(MqttReadGate.NOT_READ_NEVER_WORDS).doesNotContain("more memory");
    assertThat(never.getMessage()).endsWith("(too large for this server: see the node log)");
    var held = MqttReadGate.notRead(20_000, "t", "why", MqttReadGate.Room0.NOW_HELD);
    assertThat(held.words)
        .contains(MqttReadGate.NOT_READ_HELD_WORDS)
        .contains("modcron.connections.memory")
        .doesNotContain(MqttReadGate.NOT_READ_NEVER_WORDS);
    assertThat(held.getMessage()).endsWith("(no room on this server now: see the node log)");
    var qos0 = MqttReadGate.notRead(20_000, "t", "why", MqttReadGate.Room0.NOW_QOS0);
    assertThat(qos0.words).contains("At QoS 0 the broker does not send it again.").doesNotContain("session");
    var unknown = MqttReadGate.notRead(20_000, "t", "why", MqttReadGate.Room0.UNKNOWN);
    assertThat(unknown.words)
        .contains("it is read once there is room")
        .contains(MqttReadGate.NOT_READ_NEVER_WORDS);
    assertThat(unknown.getMessage()).endsWith("(no room on this server: see the node log)");
    var others = MqttReadGate.notRead(20_000, "t", "why", MqttReadGate.Room0.NOW_OTHERS);
    assertThat(others.words)
        .contains("once the server's other connections give back enough room")
        .contains("modcron.connections.memory")
        .doesNotContain(MqttReadGate.NOT_READ_NEVER_WORDS);
    assertThat(others.getMessage()).endsWith("(no room on this server now: see the node log)");
  }

  /**
   * The alarm of a message not read is up from the first connection ended for it (while the flow
   * is busy) until real progress: once the flow takes again, every message is taken, each once, and
   * the alarm has ended. (It may be raised again on the way, while the room is still short; a test
   * under load cannot hold the room long enough to say "never again".)
   */
  @Test
  void theNotReadAlarmStaysUntilRealProgressAndEndsWithIt() throws Exception {
    List<String> taken = runShape("notread-flap");
    assertThat(host.alarms.subList(0, alarmsAtResume))
        .as("up while the flow is busy")
        .anyMatch(a -> a.contains("was not read"));
    String what = what(taken, "notread-flap");
    assertThat(taken).as("each taken once: " + what).doesNotHaveDuplicates();
    assertThat(taken.size() + node.refusedTotal.get()).as("every message through: " + what).isEqualTo(10);
    MqttNodesTest.awaitTrue("ended", () -> host.alarm == null);
  }

  /**
   * The acknowledgements-first part on its own (no wait for its own room): once the flow takes
   * again, every message that reaches the node is taken once or dropped and counted, none twice.
   * (One that reached it while the flow refused is left unacknowledged for the broker to send
   * again: the kept session's.) What reached the node, not the ten published: Moquette (this
   * broker) loses a kept session's messages here. At the next connection it uses their packet ids
   * again for new messages although it never had their PUBACK, and never sends them again (MQTT
   * 3.1.1 4.4). So "all ten, end to end" is not shown by this test; a live run against Mosquitto
   * counts that.
   */
  @Test
  void withoutTheOwnRoomWaitEveryMessageThatReachedTheNodeIsTakenOnce() throws Exception {
    long saved = MqttReadGate.ownRoomWaitMillis;
    MqttReadGate.ownRoomWaitMillis = 0;
    java.util.Set<String> reached = java.util.concurrent.ConcurrentHashMap.newKeySet();
    MqttShared.onArrived =
        m -> {
          if (host != null && host.emitRefusal == null) { // the flow takes again
            String s = new String(m.getPayload(), StandardCharsets.UTF_8);
            reached.add(s.indexOf('x') < 0 ? s : s.substring(0, s.indexOf('x')));
          }
        };
    try {
      List<String> taken = runShape("notread-acks-only");
      String what =
          what(taken, "notread-acks-only") + ", reached the node once the flow took " + reached;
      assertThat(taken).as("each taken once: " + what).doesNotHaveDuplicates();
      assertThat(taken.size() + node.refusedTotal.get())
          .as("every message that reached the node once the flow took is taken or dropped and"
              + " counted: " + what)
          .isGreaterThanOrEqualTo(reached.size());
      assertThat(taken).as("what reached the node then is taken: " + what).containsAll(
          node.refusedTotal.get() == 0 ? reached : java.util.Set.of());
    } finally {
      MqttShared.onArrived = null;
      MqttReadGate.ownRoomWaitMillis = saved;
    }
  }

  /** The line saying a message waits for its own connection's room: through the real wiring, once per connection. */
  @Test
  void theOwnRoomLineIsSaidOncePerConnection() throws Exception {
    List<String> taken = runShape("notread-line");
    long lines = host.logLines.stream().filter(l -> l.contains("for room in this server's connections memory")).count();
    int connects = broker.connects("notread-line");
    assertThat(lines).as("said at least once: " + host.logLines).isPositive();
    assertThat(lines).as("at most once per connection (" + connects + "): " + host.logLines).isLessThanOrEqualTo(connects);
  }

  /** The node's link, to tell it what the connection tells it. */
  MqttShared.Events events() throws Exception {
    var f = MqttIn.class.getDeclaredField("link");
    f.setAccessible(true);
    return ((MqttShared.Link) f.get(node)).events;
  }

  /** Neither the waiting alarm nor a connection that stays up replaces or ends the not-read alarm. */
  @Test
  void theNotReadAlarmIsNotReplacedByTheWaitingAlarmNorEndedByAStayUp() throws Exception {
    var share = new CountedShare(64 * 1024);
    share.used.set(64 * 1024);
    host =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", 0)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }
        };
    host.services.put("b", new MqttBroker(broker.url(), "notread-kept-up", null, null, null, null, true));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue(
        "subscribed", () -> broker.subscriptions().contains("notread-kept-up: plant/#"));
    publisher.publish(
        "plant/a", ("u" + "x".repeat(20 * 1024)).getBytes(StandardCharsets.UTF_8), 1, false);
    MqttNodesTest.awaitTrue(
        "the not-read alarm", () -> host.alarm != null && host.alarm.contains("was not read"));
    String alarm = host.alarm;
    MqttShared.Events e = events();
    e.waiting(1);
    assertThat(host.alarm).as("not replaced by the waiting alarm").isEqualTo(alarm);
    e.stayedUp();
    assertThat(host.alarm).as("not ended by a connection that stays up").isEqualTo(alarm);
  }
}
