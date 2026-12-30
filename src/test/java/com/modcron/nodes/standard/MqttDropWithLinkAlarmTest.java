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
 * be taken), and a QoS 0 message a flow without room refused.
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
        .containsOnlyOnce("ee the node log")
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
    String drop = "1 message on plant/# dropped since 12:34 UTC: the server's";
    assertDropFirstThenNotConnected(drop);
    assertTheNextTryKeepsIt(drop);
  }

  @Test
  void aMessageThatCanNeverBeTakenShowsWithTheNotConnectedAlarm() throws Exception {
    h.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    assertThat(node.receive(h, null, message(1))).isEqualTo(MqttShared.Delivery.DROPPED);
    String drop = "See the node log for what to change: 1 message on plant/# can never be taken and was dropped since 12:34 UTC";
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
    assertDropFirstThenNotConnected("See the node log for what to change: 1 message on plant/# can never be taken");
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

  /**
   * The tries to connect stop for the test (the next wait is an hour): what the alarm says next comes
   * only from what the test does.
   */
  private void quiet() throws Exception {
    MqttShared.unitMillis = 3_600_000;
    long tries = tries();
    MqttNodesTest.awaitTrue("a try that waits an hour after it", () -> tries() > tries);
    long[] seen = {-1, -1};
    long[] since = {System.nanoTime()};
    MqttNodesTest.awaitTrue(
        "the alarms settled",
        () -> {
          long a = h.alarms.size();
          long t = tries();
          if (a != seen[0] || t != seen[1]) {
            seen[0] = a;
            seen[1] = t;
            since[0] = System.nanoTime();
            return false;
          }
          return System.nanoTime() - since[0] > 500_000_000L;
        });
  }

  private long tries() {
    return h.logLines.stream().filter(l -> l.startsWith("warn: No connection to ")).count();
  }

  private MqttShared.Events events() throws Exception {
    return (MqttShared.Events) field(field(node, "link"), "events");
  }

  private String linkAlarm() throws Exception {
    return (String) field(node, "linkAlarm");
  }

  private void neverDrop() {
    h.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    assertThat(node.receive(h, null, message(1))).isEqualTo(MqttShared.Delivery.DROPPED);
    h.emitRefusal = null;
  }

  private void taken(int qos) {
    h.emitRefusal = null;
    assertThat(node.receive(h, null, message(qos))).isEqualTo(MqttShared.Delivery.TAKEN);
  }

  static final String NEVER = "See the node log for what to change: 1 message on plant/# can never be taken and was dropped since 12:34 UTC";
  static final String BUSY = "the flow has no room: 1 message on plant/# dropped since 12:34 UTC";
  static final String OVERFLOW = "1 message on plant/# dropped since 12:34 UTC: the server's";

  /** The drop alarm ends while the connection's stands: the connection's is said alone again. */
  @Test
  void aDropAlarmThatEndsLeavesTheConnectionsAlarmStanding() throws Exception {
    quiet();
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    assertDropFirstThenNotConnected(BUSY);
    taken(0);
    assertThat(h.alarm).as("the connection's alarm alone").isEqualTo(linkAlarm());
  }

  /**
   * A never drop again, after a message taken moved the first one off the front: it is said in
   * front of the connection's alarm again, with both counted.
   */
  @Test
  void aNeverDropAfterAMessageTakenIsSaidInFrontAgain() throws Exception {
    quiet();
    neverDrop();
    assertDropFirstThenNotConnected(NEVER);
    taken(1);
    assertThat(h.alarm).as("off the front").isEqualTo(linkAlarm());
    neverDrop();
    assertDropFirstThenNotConnected(
        "See the node log for what to change: 2 messages on plant/# can never be taken and were dropped since 12:34 UTC");
  }

  /**
   * A message taken moves the never drop off the front, but a busy drop still stands: the
   * connection's alarm is not said alone over it.
   */
  @Test
  void aMessageTakenWhileABusyDropStandsKeepsADropInFront() throws Exception {
    quiet();
    neverDrop();
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    h.emitRefusal = null;
    taken(1);
    assertThat(h.alarm)
        .as("a drop still in front of the connection's alarm")
        .doesNotStartWith("Not connected")
        .contains(NOT_CONNECTED)
        .hasSizeLessThanOrEqualTo(200);
  }

  /** A connection made while a drop alarm stands: the drop is said alone, not cleared. */
  @Test
  void aConnectionMadeWhileADropStandsLeavesTheDropAlone() throws Exception {
    quiet();
    node.overflowed(h, "plant/a");
    assertDropFirstThenNotConnected(OVERFLOW);
    events().connected(true);
    assertThat(h.alarm)
        .as("the drop alone")
        .isEqualTo(MqttIn.overflowAlarm(1, "plant/#", h.now()));
  }

  /** A broker that keeps dropping the connection does not hide a drop: the drop is said first. */
  @Test
  void aBrokerThatKeepsDroppingTheConnectionDoesNotHideADrop() throws Exception {
    quiet();
    node.overflowed(h, "plant/a");
    events().retrying(new MqttShared.Retry(2, 1000, "dropped", 0, null));
    assertThat(h.alarm)
        .startsWith(OVERFLOW)
        .contains("; the broker drops the connection again and again (see the node log)")
        .hasSizeLessThanOrEqualTo(200);
    events().retrying(new MqttShared.Retry(0, 1000, "refused", 1, h.now(), true));
    assertThat(h.alarm)
        .startsWith(OVERFLOW)
        .contains("; this server has no room for the connection (see the node log)")
        .hasSizeLessThanOrEqualTo(200);
  }

  /** The overflow alarm ends while a never alarm stands: the never alarm stays. */
  @Test
  void theOverflowAlarmThatEndsLeavesTheNeverAlarmStanding() throws Exception {
    quiet();
    neverDrop();
    node.overflowed(h, "plant/a");
    h.advance(MqttIn.OVERFLOW_ALARM_STANDS.plusMinutes(1));
    node.overflowTick(h);
    assertDropFirstThenNotConnected(NEVER);
  }

  /** The overflow alarm ends while the connection's stands: the connection's stands alone. */
  @Test
  void theOverflowAlarmThatEndsLeavesTheConnectionsAlarmAlone() throws Exception {
    quiet();
    node.overflowed(h, "plant/a");
    assertDropFirstThenNotConnected(OVERFLOW);
    h.advance(MqttIn.OVERFLOW_ALARM_STANDS.plusMinutes(1));
    node.overflowTick(h);
    assertThat(h.alarm).as("the connection's alarm alone").isEqualTo(linkAlarm());
  }

  static final String LOST = "2 messages on plant/a lost when the broker connection dropped";

  /** Messages lost with the connection are not hidden by the next drop: said at least 10 s. */
  @Test
  void theAlarmOfMessagesLostStandsTenSecondsAgainstADrop() throws Exception {
    quiet();
    events().lostAtDrop("plant/a", 2);
    int raised = h.alarms.size();
    node.overflowed(h, "plant/a");
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    assertDropFirstThenNotConnected(LOST);
    assertThat(h.alarms).as("nothing raised for a drop held back").hasSize(raised);
    h.advance(java.time.Duration.ofMillis(9_999));
    node.overflowed(h, "plant/a");
    assertDropFirstThenNotConnected(LOST);
    h.advance(java.time.Duration.ofMillis(1));
    node.overflowed(h, "plant/a");
    assertDropFirstThenNotConnected("4 messages on plant/# dropped since 12:34 UTC");
  }

  /** The timer says only drops not said yet: it does not put an older drop over messages lost. */
  @Test
  void theTimerLeavesTheAlarmOfMessagesLostWhenEveryDropWasSaid() throws Exception {
    quiet();
    node.overflowed(h, "plant/a");
    assertDropFirstThenNotConnected(OVERFLOW);
    events().lostAtDrop("plant/a", 2);
    h.advance(java.time.Duration.ofMinutes(1));
    node.overflowTick(h);
    assertDropFirstThenNotConnected(LOST);
  }

  /** Every kind of drop waits for another one: too many waiting, and never taken at QoS 0. */
  @Test
  void theAlarmOfABackedUpFlowStandsTenSecondsAgainstTheOtherKindsOfDrop() throws Exception {
    quiet();
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    node.overflowed(h, "plant/a");
    h.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    node.receive(h, null, message(0));
    assertDropFirstThenNotConnected(BUSY);
    h.advance(java.time.Duration.ofSeconds(10));
    node.receive(h, null, message(0));
    assertDropFirstThenNotConnected("See the node log for what to change: 4 messages on plant/# can never be taken and were dropped");
  }

  /** Too large at QoS 1, then at QoS 0: both are said, and the node log is named once. */
  @Test
  void messagesTooLargeAtBothKindsOfDeliveryNameTheNodeLogOnce() throws Exception {
    quiet();
    neverDrop();
    h.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    node.receive(h, null, message(0));
    assertThat(h.alarm).startsWith(NEVER + "; 1 message on plant/#").contains(NOT_CONNECTED);
    assertThat(h.alarm).containsOnlyOnce("ee the node log").hasSizeLessThanOrEqualTo(200);
  }

  /** A drop not said because messages lost stood in the alarm is said by the timer. */
  @Test
  void aDropHeldBackByTheAlarmOfMessagesLostIsSaidByTheTimer() throws Exception {
    quiet();
    node.overflowed(h, "plant/a"); // an earlier alarm, ended: its count is not taken for this one's
    h.advance(MqttIn.OVERFLOW_ALARM_STANDS);
    node.overflowTick(h);
    assertThat(h.alarm).isEqualTo(linkAlarm());
    events().lostAtDrop("plant/a", 2);
    node.overflowed(h, "plant/a");
    node.overflowTick(h);
    assertDropFirstThenNotConnected(LOST);
    h.advance(java.time.Duration.ofMinutes(1));
    node.overflowTick(h);
    assertDropFirstThenNotConnected("1 message on plant/# dropped since 12:44 UTC: the server's");
  }

  /**
   * A message refused at QoS 0 while messages lost stand in the alarm, and nothing dropped after it:
   * the timer says its count (the fault: only the node log said it), then ends.
   */
  @Test
  void aRefusedMessageHeldBackByTheAlarmOfMessagesLostIsSaidByTheTimer() throws Exception {
    quiet();
    events().lostAtDrop("plant/a", 2);
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    assertDropFirstThenNotConnected(LOST);
    assertThat(h.tick).as("a timer runs").isNotNull();
    h.advance(java.time.Duration.ofMinutes(1));
    h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now()));
    assertDropFirstThenNotConnected(BUSY);
    assertThat(h.registrationClosed).as("the timer has ended").isTrue();
  }

  /** The timer comes while the other alarm still stands its ten seconds: it goes on, and says it later. */
  @Test
  void theTimerGoesOnWhileARefusedMessagesCountStillWaits() throws Exception {
    quiet();
    events().lostAtDrop("plant/a", 2);
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    h.advance(MqttIn.DROP_KIND_STANDS.minusMillis(1));
    h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now()));
    assertDropFirstThenNotConnected(LOST);
    assertThat(h.registrationClosed).as("the timer goes on").isFalse();
    h.advance(java.time.Duration.ofMinutes(1));
    h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now()));
    assertDropFirstThenNotConnected(BUSY);
    assertThat(h.registrationClosed).as("the timer has ended").isTrue();
  }

  /** Held back in the same way, messages that can never be taken: the timer says that of them. */
  @Test
  void messagesNeverToBeTakenHeldBackAreSaidAsSuchByTheTimer() throws Exception {
    quiet();
    events().lostAtDrop("plant/a", 2);
    h.emitRefusal = new RefusalNeverTest.TooLargeForAnyInbox();
    node.receive(h, null, message(0));
    node.receive(h, null, message(0));
    assertDropFirstThenNotConnected(LOST);
    h.advance(java.time.Duration.ofMinutes(1));
    h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now()));
    assertDropFirstThenNotConnected(
        "See the node log for what to change: 2 messages on plant/# can never be taken and were dropped since 12:34 UTC");
  }

  /**
   * A refused message held back, then counted in the overflow alarm: once that one has stood its
   * time, the timer does not bring the refused message back.
   */
  @Test
  void aRefusedMessageCountedInTheOverflowAlarmIsNotSaidAgainAfterIt() throws Exception {
    quiet();
    events().lostAtDrop("plant/a", 2);
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    h.advance(MqttIn.DROP_KIND_STANDS);
    node.overflowed(h, "plant/a");
    assertDropFirstThenNotConnected("2 messages on plant/# dropped since 12:34 UTC: the server's");
    h.advance(MqttIn.OVERFLOW_ALARM_STANDS);
    node.overflowTick(h);
    assertThat(h.alarm).as("the connection's alarm alone").isEqualTo(linkAlarm());
    h.advance(java.time.Duration.ofMinutes(1));
    node.overflowTick(h);
    assertThat(h.alarm).as("and it stays so").isEqualTo(linkAlarm());
  }

  /** A message taken meanwhile ends both: the timer raises no alarm of drops that are over. */
  @Test
  void aRefusedMessagesCountHeldBackIsNotSaidOnceTheFlowTakesAgain() throws Exception {
    quiet();
    events().lostAtDrop("plant/a", 2);
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    h.emitRefusal = null;
    node.receive(h, null, message(0));
    assertThat(h.alarm).isEqualTo(linkAlarm());
    h.advance(java.time.Duration.ofMinutes(1));
    h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now()));
    assertThat(h.alarm).isEqualTo(linkAlarm());
    assertThat(h.registrationClosed).as("the timer has ended").isTrue();
  }

  @Test
  void aDropRightAfterMessagesOnDiskWereDroppedDoesNotTakeTheirAlarm() throws Exception {
    quiet();
    node.overflowed(h, "plant/a"); // an earlier alarm of the same kind as the drop below, ended
    h.advance(MqttIn.OVERFLOW_ALARM_STANDS);
    node.overflowTick(h);
    String kept = "2 QoS 2 messages kept on disk were dropped";

    events().keptDropped(2, kept);
    node.overflowed(h, "plant/a");

    assertDropFirstThenNotConnected(kept);
    h.advance(MqttIn.DROP_KIND_STANDS);
    node.overflowTick(h);
    assertDropFirstThenNotConnected("1 message on plant/# dropped since 12:44 UTC: the server's connections memory");
  }

  /** A steady run of one kind of drop does not keep another kind out of the alarm. */
  @Test
  void aSteadyRunOfOneKindOfDropLetsAnotherKindInAfterTenSeconds() throws Exception {
    quiet();
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    for (int i = 0; i <= 10; i++) {
      node.receive(h, null, message(0));
      h.advance(java.time.Duration.ofSeconds(1));
    }
    node.overflowed(h, "plant/a");
    assertDropFirstThenNotConnected("12 messages on plant/# dropped since 12:34 UTC: the server's");
  }

  /** Several overflow drops at once: the alarm says them all, without waiting for the timer. */
  @Test
  void theOverflowAlarmCountsEveryDropAtOnceWhileTheConnectionsAlarmStands() throws Exception {
    quiet();
    node.overflowed(h, "plant/a");
    node.overflowed(h, "plant/a");
    assertDropFirstThenNotConnected("2 messages on plant/# dropped since 12:34 UTC");
  }

  @Test
  void aQos0MessageTheBackedUpFlowRefusedShowsWithTheNotConnectedAlarm() throws Exception {
    h.emitRefusal = new Overloaded(MqttBusyTest.REASON);
    node.receive(h, null, message(0));
    String drop = "the flow has no room: 1 message on plant/# dropped since 12:34 UTC";
    assertDropFirstThenNotConnected(drop);
    assertTheNextTryKeepsIt(drop);
  }

  static final String NOT_WRITTEN = "QoS 2 messages cannot be written to disk";

  private void assertNotWrittenStands() {
    assertThat(h.alarm).startsWith(NOT_WRITTEN);
  }

  @Test
  void theAlarmOfMessagesNotWrittenShowsOnceTheConnectionIsBack() throws Exception {
    quiet();
    events().notWritten("words");
    assertThat(h.alarm).startsWith("Not connected");

    events().connected(true);

    assertNotWrittenStands();
  }

  @Test
  void theAlarmOfMessagesNotWrittenShowsOnceTheConnectionHasStayedUp() throws Exception {
    quiet();
    events().notWritten("words");

    events().stayedUp();

    assertNotWrittenStands();
  }

  @Test
  void theAlarmOfMessagesNotWrittenShowsOnceADropAlarmHasEnded() throws Exception {
    quiet();
    events().connected(true);
    node.overflowed(h, "plant/a");
    events().notWritten("words");
    assertThat(h.alarm).startsWith("1 message on plant/# dropped");

    h.advance(MqttIn.OVERFLOW_ALARM_STANDS);
    node.overflowTick(h);

    assertNotWrittenStands();
  }

  @Test
  void theAlarmOfMessagesNotWrittenShowsOnceTheFlowTakesMessagesAgain() throws Exception {
    quiet();
    events().connected(true);
    events().waiting(1);
    String waiting = h.alarm;
    events().notWritten("words");
    assertThat(h.alarm).as("the flow first").isNotNull().isEqualTo(waiting);

    events().flowing();

    assertNotWrittenStands();
  }

  @Test
  void theAlarmOfMessagesNotWrittenShowsOnceAMessageIsTakenAfterOneNotRead() throws Exception {
    quiet();
    events().connected(true);
    events().notRead("A message of 1 KB was not read: no room");
    events().notWritten("words");
    assertThat(h.alarm).doesNotStartWith(NOT_WRITTEN);

    taken(1);

    assertNotWrittenStands();
  }
}
