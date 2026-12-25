// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.function.DoubleSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A message dropped while the broker connection's alarm stands (not connected, or a broker that
 * keeps dropping the connection) is never hidden behind it: the alarm says the drop first, then the
 * connection, in one text of at most 200 characters, and a try to connect again keeps the drop in
 * it. Every kind of drop: acknowledged and dropped (more than the connection may hold, or never to
 * be taken), and a QoS 0 message the backed-up flow refused.
 */
class MqttDropWithLinkAlarmTest {

  static final String NOT_CONNECTED = "; not connected to the broker since ";

  DoubleSupplier savedJitter;
  TestHost<MqttIn.Config> h;
  MqttIn node;

  @BeforeEach
  void notConnected() throws Exception {
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 20;
    MqttShared.jitter = () -> 1.0;
    int port = EmbeddedBroker.freePort(); // nothing listens: every try is refused
    h = new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "auto", 0));
    h.clock =
        java.time.Clock.fixed(
            java.time.Instant.parse("2026-12-05T12:34:56Z"), java.time.ZoneOffset.UTC);
    h.services.put(
        "b", new MqttBroker("tcp://127.0.0.1:" + port, "drop-link", null, null, false, false));
    node = new MqttIn();
    node.start(h);
    MqttNodesTest.awaitTrue(
        "the not-connected alarm", () -> h.alarm != null && h.alarm.startsWith("Not connected"));
  }

  @AfterEach
  void stop() throws Exception {
    node.stop(h);
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
  }

  private static MqttShared.Incoming message(int qos) {
    return new MqttShared.Incoming(
        "plant/a", "{\"t\":1}".getBytes(StandardCharsets.UTF_8), qos, false, false);
  }

  private void assertDropFirstThenNotConnected(String drop) {
    assertThat(h.alarm)
        .as("the drop is not hidden behind the not-connected alarm")
        .startsWith(drop)
        .contains(NOT_CONNECTED)
        .endsWith("(see the node log)")
        .hasSizeLessThanOrEqualTo(200);
  }

  /** The next try to connect raises the connection's alarm again: the drop stays in it. */
  private void assertTheNextTryKeepsIt(String drop) throws Exception {
    long tries = h.logLines.stream().filter(l -> l.startsWith("warn: No connection to ")).count();
    MqttNodesTest.awaitTrue(
        "another try",
        () ->
            h.logLines.stream().filter(l -> l.startsWith("warn: No connection to ")).count()
                > tries + 1);
    assertDropFirstThenNotConnected(drop);
  }

  @Test
  void aMessageAcknowledgedAndDroppedForWantOfRoomShowsWithTheNotConnectedAlarm()
      throws Exception {
    node.overflowed(h, "plant/a");
    String drop = "1 message on plant/# dropped since 12:34 UTC: more waited for the flow";
    assertDropFirstThenNotConnected(drop);
    assertTheNextTryKeepsIt(drop);
  }

  @Test
  void aMessageThatCanNeverBeTakenShowsWithTheNotConnectedAlarm() throws Exception {
    h.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    assertThat(node.receive(h, null, message(1))).isEqualTo(MqttShared.Delivery.DROPPED);
    String drop = "1 message on plant/# can never be taken and was dropped since 12:34 UTC";
    assertDropFirstThenNotConnected(drop);
    assertTheNextTryKeepsIt(drop);
  }

  /**
   * The never drop stays in front of the connection's alarm until the next message is taken (as
   * the not-read alarm ends): then the connection's alarm stands alone.
   */
  @Test
  void theNeverDropLeavesTheNotConnectedAlarmAtTheNextMessageTaken() throws Exception {
    h.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    node.receive(h, null, message(1));
    assertDropFirstThenNotConnected("1 message on plant/# can never be taken");
    h.emitRefusal = null;
    assertThat(node.receive(h, null, message(1))).isEqualTo(MqttShared.Delivery.TAKEN);
    assertThat(h.alarm).as("the connection's alarm alone").startsWith("Not connected to the broker");
    long tries = h.logLines.stream().filter(l -> l.startsWith("warn: No connection to ")).count();
    MqttNodesTest.awaitTrue(
        "another try",
        () ->
            h.logLines.stream().filter(l -> l.startsWith("warn: No connection to ")).count()
                > tries + 1);
    assertThat(h.alarm).as("and at the next try").startsWith("Not connected to the broker");
  }

  /** Messages read and not yet taken, lost when a clean session's connection dropped. */
  @Test
  void messagesLostAtADropShowWithTheNotConnectedAlarm() throws Exception {
    Object link = field(node, "link");
    Object events = field(link, "events");
    java.lang.reflect.Method lost =
        events.getClass().getMethod("lostAtDrop", String.class, int.class);
    lost.setAccessible(true);
    lost.invoke(events, "plant/a", 2);
    String drop = "2 messages on plant/a lost when the broker connection dropped";
    assertDropFirstThenNotConnected(drop);
    assertTheNextTryKeepsIt(drop);
  }

  private static Object field(Object o, String name) throws Exception {
    for (Class<?> c = o.getClass(); c != null; c = c.getSuperclass()) {
      try {
        var f = c.getDeclaredField(name);
        f.setAccessible(true);
        return f.get(o);
      } catch (NoSuchFieldException e) {
        // the superclass's
      }
    }
    throw new NoSuchFieldException(name);
  }

  @Test
  void aQos0MessageTheBackedUpFlowRefusedShowsWithTheNotConnectedAlarm() throws Exception {
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    String drop = "the flow is backed up: 1 message on plant/# dropped since 12:34 UTC";
    assertDropFirstThenNotConnected(drop);
    assertTheNextTryKeepsIt(drop);
  }
}
