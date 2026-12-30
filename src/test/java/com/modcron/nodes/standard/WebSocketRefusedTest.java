// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.TriggerDisabled;
import com.modcron.node.WebSocketHandler;
import java.util.List;
import org.junit.jupiter.api.Test;

/** WebSocket In (connect) when the server refuses a connection for want of memory (4013). */
class WebSocketRefusedTest {
  static final String REASON =
      "too many outbound WebSocket connections for this server's memory: no room for another (16"
          + " open) (1024 KB for all connections, setting"
          + " modcron.connections.memory)";

  static WebSocketIn.Config connect(boolean reconnect) {
    return new WebSocketIn.Config(
        "connect", null, "wss://example.test/feed", null, reconnect, null, null, null);
  }

  static void waitForConnects(TestHost<?> h, int n) throws Exception {
    long end = System.currentTimeMillis() + 60_000;
    while (h.wsConnects < n && System.currentTimeMillis() < end) {
      Thread.sleep(2);
    }
    assertThat(h.wsConnects).isGreaterThanOrEqualTo(n);
  }

  static List<String> waits(TestHost<?> h) {
    return h.logLines.stream()
        .filter(l -> l.contains("connecting again in"))
        .map(l -> l.replaceFirst("^.*connecting again in (\\d+ s).*$", "$1"))
        .toList();
  }

  @Test
  void aRefusalRaisesTheAlarmAndRetriesEvenWithReconnectOff() throws Exception {
    var h = new TestHost<>(connect(false));
    h.recordFailures = true;
    var node = new WebSocketIn();
    node.waitUnitMillis = 1;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);

    assertThat(h.failures).isEmpty();
    assertThat(h.alarms).hasSize(1);
    assertThat(h.alarms.getFirst())
        .contains("Refused by this server")
        .contains("use too much of its memory")
        .contains("even if Reconnect is off")
        .contains("modcron.connections.memory")
        .hasSizeLessThanOrEqualTo(200);
    assertThat(h.logLines)
        .anyMatch(l ->
            l.startsWith("warn: ")
                && l.contains("Refused by this server")
                && l.contains(
                    "even though Reconnect is off: that applies to the remote end closing, not to"
                        + " this server refusing")
                && l.contains(REASON));
    waitForConnects(h, 2);
    node.stop(h);
  }

  @Test
  void anAlarmShortOfRoomForTheReasonNeverStartsItInTheMiddleOfAWord() throws Exception {
    // each longer tail moves the cut one character further into the reason
    for (int extra = 1; extra <= 20; extra++) {
      String reason = REASON + " " + "y".repeat(extra);
      var h = new TestHost<>(connect(true));
      h.recordFailures = true;
      var node = new WebSocketIn();
      node.waitUnitMillis = 1;
      node.start(h);
      h.wsHandler.closed(
          TestHost.connection("c1", "wss://example.test/feed"),
          WebSocketHandler.REFUSED_BY_SERVER,
          reason);
      String alarm = h.alarms.getFirst();
      node.stop(h);

      String shown = alarm.substring(alarm.indexOf("Reason: \u2026") + "Reason: \u2026".length());
      assertThat(alarm).hasSizeLessThanOrEqualTo(200).contains("modcron.connections.memory");
      assertThat(reason).as("cut with %s more", extra).endsWith(" " + shown);
    }
  }

  @Test
  void aLastWordLongerThanTheRoomIsShownCutRatherThanDropped() throws Exception {
    var h = new TestHost<>(connect(true));
    h.recordFailures = true;
    var node = new WebSocketIn();
    node.waitUnitMillis = 1;
    node.start(h);
    h.wsHandler.closed(
        TestHost.connection("c1", "wss://example.test/feed"),
        WebSocketHandler.REFUSED_BY_SERVER,
        REASON + " " + "y".repeat(300));
    assertThat(h.alarms.getFirst()).hasSize(200).contains("Reason: \u2026yyy").endsWith("yyy");
    node.stop(h);
  }

  @Test
  void theBackOffGrowsToFiveMinutesAndStaysThereWithAnAlarmEachTime() throws Exception {
    var h = new TestHost<>(connect(false));
    h.recordFailures = true;
    var node = new WebSocketIn();
    node.waitUnitMillis = 1; // a "second" of waiting is a millisecond here
    node.jitter = () -> 1.0;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    for (int i = 1; i <= 10; i++) {
      h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
      waitForConnects(h, i + 1);
    }
    node.stop(h);
    assertThat(waits(h))
        .containsExactly(
            "1 s", "2 s", "4 s", "8 s", "16 s", "32 s", "64 s", "128 s", "256 s", "300 s");
    assertThat(h.alarms).hasSize(10);
    assertThat(h.alarms.getLast()).contains("10 times in a row").contains("in 300 s");
    assertThat(h.failures).isEmpty();
    assertThat(WebSocketIn.refusedBackOffSeconds(1000)).isEqualTo(300);
    assertThat(WebSocketIn.backOffSeconds(1000)).as("other closes: as before").isEqualTo(60);
  }

  @Test
  void aConnectionThatStaysOpenThirtySecondsClearsTheAlarmAndStartsTheBackOffAgain()
      throws Exception {
    var h = new TestHost<>(connect(true));
    var node = new WebSocketIn();
    node.waitUnitMillis = 1; // 30 "seconds" open is 30 ms here
    node.jitter = () -> 1.0;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
    h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
    waitForConnects(h, 2);
    assertThat(h.alarm).isNotNull();
    int cleared = h.alarmsCleared.get();
    h.wsHandler.opened(conn);
    assertThat(h.alarm).as("an open alone ends nothing").isNotNull();
    long end = System.currentTimeMillis() + 60_000;
    while (h.alarm != null && System.currentTimeMillis() < end) Thread.sleep(2);
    assertThat(h.alarmsCleared.get()).isGreaterThan(cleared);
    assertThat(h.alarm).isNull();
    h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
    assertThat(waits(h).getLast()).isEqualTo("1 s");
    node.stop(h);
  }

  /**
   * A connection this server refuses may open first and be closed with 4013 just after. That
   * open must not start the wait again from 1 s, nor end the alarm, or thousands of refused nodes
   * retry every second.
   */
  @Test
  void refusedAfterOpeningFiftyTimesTheWaitKeepsGrowingAndTheAlarmStaysUp() throws Exception {
    var h = new TestHost<>(connect(true));
    var node = new WebSocketIn();
    node.waitUnitMillis = 1_000_000; // waits never end in this test: it drives the opens itself
    node.jitter = () -> 1.0;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    int cleared = h.alarmsCleared.get();
    for (int i = 0; i < 50; i++) {
      h.wsHandler.opened(conn);
      h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
      assertThat(h.alarm).as("the alarm after refusal " + (i + 1)).isNotNull();
    }
    assertThat(h.alarmsCleared.get()).as("never cleared on the way").isEqualTo(cleared);
    List<String> w = waits(h);
    assertThat(w).hasSize(50);
    assertThat(w.subList(0, 10))
        .containsExactly(
            "1 s", "2 s", "4 s", "8 s", "16 s", "32 s", "64 s", "128 s", "256 s", "300 s");
    assertThat(w.subList(10, 50)).containsOnly("300 s");
    assertThat(h.alarm).contains("50 times in a row");
    node.stop(h);
    assertThat(WebSocketIn.queuedReconnects()).as("stop cancels the wait and the timer").isZero();
  }

  @Test
  void theWaitAfterARefusalIsSpreadByTwentyPercent() throws Exception {
    var h = new TestHost<>(connect(true));
    var node = new WebSocketIn();
    node.waitUnitMillis = 1_000_000;
    node.jitter = () -> 0.8;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    for (int i = 0; i < 10; i++)
      h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
    assertThat(waits(h).getLast()).isEqualTo("240 s");
    node.stop(h);
  }

  @Test
  void stopCancelsTheOpenTimerToo() throws Exception {
    var h = new TestHost<>(connect(true));
    var node = new WebSocketIn();
    node.waitUnitMillis = 1_000_000;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    h.wsHandler.opened(conn);
    assertThat(WebSocketIn.queuedReconnects()).as("the 30 s timer").isPositive();
    node.stop(h);
    assertThat(WebSocketIn.queuedReconnects()).isZero();
  }

  @Test
  void stopDuringTheWaitEndsItAtOnce() throws Exception {
    var h = new TestHost<>(connect(false));
    var node = new WebSocketIn();
    node.waitUnitMillis = 300; // a wait long enough to cancel, short enough to outlast below
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
    int queued = WebSocketIn.queuedReconnects();
    assertThat(queued).isPositive();
    long t0 = System.nanoTime();
    node.stop(h);
    assertThat((System.nanoTime() - t0) / 1_000_000).isLessThan(30_000);
    assertThat(WebSocketIn.queuedReconnects()).isLessThan(queued);
    Thread.sleep(500); // past the wait it had: nothing may connect
    assertThat(h.wsConnects).isEqualTo(1);
  }

  @Test
  void aStaleHostRefusingTheAlarmDoesNotBreakTheRetry() throws Exception {
    var h =
        new TestHost<>(connect(false)) {
          @Override
          public void alarm(String text) {
            throw new TriggerDisabled("stale");
          }

          @Override
          public void clearAlarm() {
            throw new TriggerDisabled("stale");
          }
        };
    h.recordFailures = true;
    var node = new WebSocketIn();
    node.waitUnitMillis = 1;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
    waitForConnects(h, 2);
    h.wsHandler.opened(conn);
    assertThat(h.failures).isEmpty();
    node.stop(h);
  }

  @Test
  void aNormalCloseWithReconnectOffStillFailsTheTriggerWithoutRetryOrAlarm() throws Exception {
    var h = new TestHost<>(connect(false));
    h.recordFailures = true;
    var node = new WebSocketIn();
    node.waitUnitMillis = 1;
    node.start(h);
    int queued = WebSocketIn.queuedReconnects();
    h.wsHandler.closed(TestHost.connection("c1", "wss://example.test/feed"), 1000, "bye");
    assertThat(h.failures).hasSize(1);
    assertThat(WebSocketIn.queuedReconnects()).isEqualTo(queued); // nothing was scheduled
    assertThat(h.wsConnects).isEqualTo(1);
    assertThat(h.alarms).isEmpty();
    node.stop(h);
  }

  /**
   * One alarm stands while the node is not connected, whatever the cause;
   * a 1006 between refusals neither ends it nor restarts the wait from 1 s. With Reconnect off, a
   * close that fails the trigger ends it (the failure takes over).
   */
  @Test
  void aDifferentCloseAfterARefusalKeepsTheOneAlarmAndTheGrowingWait() throws Exception {
    var h = new TestHost<>(connect(true));
    var node = new WebSocketIn();
    node.waitUnitMillis = 1_000_000;
    node.jitter = () -> 1.0;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    int cleared = h.alarmsCleared.get();
    for (int i = 0; i < 6; i++) {
      h.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
      h.wsHandler.closed(conn, 1006, "could not connect: Connection reset");
    }
    assertThat(h.alarmsCleared.get()).as("never ended on the way").isEqualTo(cleared);
    assertThat(h.alarm).isNotNull();
    assertThat(waits(h))
        .as("the long cap after any refusal in the run, never back to 1 s")
        .containsExactly(
            "1 s", "2 s", "4 s", "8 s", "16 s", "32 s", "64 s", "128 s", "256 s", "300 s", "300 s",
            "300 s");
    node.stop(h);

    var off = new TestHost<>(connect(false));
    off.recordFailures = true;
    var n2 = new WebSocketIn();
    n2.waitUnitMillis = 1;
    n2.start(off);
    off.wsHandler.closed(conn, WebSocketHandler.REFUSED_BY_SERVER, REASON);
    waitForConnects(off, 2);
    off.wsHandler.closed(conn, 1006, "gone");
    assertThat(off.alarm).isNull();
    assertThat(off.failures).hasSize(1); // Reconnect off: the usual failure
    n2.stop(off);
  }

  /** A node that cannot reach its remote says so after three failed tries in a row. */
  @Test
  void threeFailedConnectsRaiseTheNotConnectedAlarmUpdatedOnEachTryAndAThirtySecondOpenEndsIt()
      throws Exception {
    var h = new TestHost<>(connect(true));
    var node = new WebSocketIn();
    node.waitUnitMillis = 1_000_000;
    node.start(h);
    var conn = TestHost.connection("c1", "wss://example.test/feed");
    h.wsHandler.closed(conn, 1006, "could not connect: Connection refused");
    h.wsHandler.closed(conn, 1006, "could not connect: Connection refused");
    assertThat(h.alarm).as("two failures: nothing yet").isNull();
    h.wsHandler.closed(conn, 1006, "could not connect: Connection refused");
    assertThat(h.alarm)
        .startsWith("Not connected since ")
        .contains("UTC: could not connect: Connection refused")
        .contains("Trying again in 4 s (attempt 4)");
    int raised = h.alarms.size();
    h.wsHandler.closed(conn, 1006, "could not connect: Connection refused");
    assertThat(h.alarm).contains("Trying again in 8 s (attempt 5)");
    assertThat(h.alarms).as("the same alarm, its text updated").hasSize(raised + 1);
    assertThat(h.alarmsCleared.get()).isZero();
    node.stop(h);

    var h2 = new TestHost<>(connect(true));
    var n2 = new WebSocketIn();
    n2.waitUnitMillis = 1; // 30 "seconds" open is 30 ms here
    n2.start(h2);
    for (int i = 0; i < 3; i++) h2.wsHandler.closed(conn, 1006, "could not connect: refused");
    long end = System.currentTimeMillis() + 60_000;
    while (h2.alarm == null && System.currentTimeMillis() < end) Thread.sleep(2);
    assertThat(h2.alarm).isNotNull();
    h2.wsHandler.opened(conn);
    end = System.currentTimeMillis() + 60_000;
    while (h2.alarm != null && System.currentTimeMillis() < end) Thread.sleep(2);
    assertThat(h2.alarm).as("a connection open 30 s ends it").isNull();
    n2.stop(h2);
  }

  /** A token in the connect address never reaches an alarm or a log. */
  @Test
  void aTokenInTheConnectAddressNeverAppearsInTheAlarmOrTheLog() throws Exception {
    String secret = "tok-0123456789abcdef"; // not a real credential
    var cfg =
        new WebSocketIn.Config(
            "connect",
            null,
            "wss://user:pw@example.test:8443/feed?token=" + secret,
            null,
            true,
            null,
            null,
            null);
    var h =
        new TestHost<>(cfg) {
          @Override
          public com.modcron.node.WebSocketSource webSocket() {
            throw new IllegalStateException(
                "cannot reach wss://user:pw@example.test:8443/feed?token=" + secret);
          }
        };
    var node = new WebSocketIn();
    node.waitUnitMillis = 1; // each failed connect is tried again at once
    node.start(h);
    // the tries run on their own thread: wait for the alarm (a bound for a failure only)
    long end = System.currentTimeMillis() + 60_000;
    while (h.alarm == null && System.currentTimeMillis() < end) Thread.sleep(2);
    assertThat(h.alarm).isNotNull().doesNotContain(secret).doesNotContain("pw@");
    assertThat(h.alarms).noneMatch(a -> a.contains(secret));
    assertThat(h.logLines).noneMatch(l -> l.contains(secret) || l.contains("user:pw"));
    assertThat(h.logLines).anyMatch(l -> l.contains("wss://example.test:8443"));
    assertThat(h.alarm).contains("wss://example.test:8443");
    node.stop(h);
    assertThat(WebSocketIn.withoutAddresses("x ws://a.b/c?k=v y")).isEqualTo("x ws://a.b y");
    assertThat(WebSocketIn.withoutAddresses("GET https://u:p@a.b:9/c?t=1 failed"))
        .isEqualTo("GET https://a.b:9 failed");
  }

  @Test
  void aConnectThatCannotBeMadeAfterARefusalKeepsTheAlarmUp() throws Exception {
    var h =
        new TestHost<>(connect(true)) {
          volatile boolean broken;

          @Override
          public com.modcron.node.WebSocketSource webSocket() {
            if (broken) {
              throw new IllegalStateException("no route");
            }
            return super.webSocket();
          }
        };
    var node = new WebSocketIn();
    node.waitUnitMillis = 1;
    node.start(h);
    // before the close: it schedules the retry, which must not find a route however late we are
    h.broken = true;
    h.wsHandler.closed(
        TestHost.connection("c1", "wss://example.test/feed"),
        WebSocketHandler.REFUSED_BY_SERVER,
        REASON);
    assertThat(h.alarm).isNotNull();
    // the retry runs on its own thread: wait for its line (a bound for a failure only)
    long end = System.currentTimeMillis() + 60_000;
    while (h.logLines.stream().noneMatch(l -> l.contains("Cannot connect"))
        && System.currentTimeMillis() < end) {
      Thread.sleep(2);
    }
    assertThat(h.alarm).as("one alarm stands while not connected").isNotNull();
    assertThat(h.logLines).anyMatch(l -> l.contains("Cannot connect"));
    node.stop(h);
  }

  @Test
  void theFramesNoteAtTheEndOfTheReasonDoesNotCutTheSettingOutOfTheAlarm() throws Exception {
    for (String note :
        new String[] {
          "; 3 frames accepted but not sent (12 KB)", "; 1 frame accepted but not sent (700 bytes)"
        }) {
      var h = new TestHost<>(connect(false));
      h.recordFailures = true;
      var node = new WebSocketIn();
      node.waitUnitMillis = 1;
      node.start(h);
      h.wsHandler.closed(
          TestHost.connection("c1", "wss://example.test/feed"),
          WebSocketHandler.REFUSED_BY_SERVER,
          REASON + note);
      assertThat(h.alarms).hasSize(1);
      assertThat(h.alarms.getFirst())
          .contains("modcron.connections.memory")
          .doesNotContain("accepted but not sent")
          .hasSizeLessThanOrEqualTo(200);
      assertThat(h.logLines).anyMatch(l -> l.startsWith("warn: ") && l.contains(REASON + note));
      waitForConnects(h, 2);
      node.stop(h);
    }
  }

  @Test
  void aRemoteEndsOwn4013ArrivesAs4000AndIsNotTakenForTheServersRefusal() {
    var h = new TestHost<>(connect(false));
    h.recordFailures = true;
    var node = new WebSocketIn();
    node.waitUnitMillis = 1;
    node.start(h);
    // What the engine hands on for a remote that closed with 4013.
    h.wsHandler.closed(
        TestHost.connection("c1", "wss://example.test/feed"),
        4000,
        "the remote closed with 4013: " + REASON);
    assertThat(h.alarms).isEmpty();
    assertThat(h.failures).hasSize(1);
    assertThat(h.wsConnects).isEqualTo(1);
    node.stop(h);
  }

  @Test
  void a4013WithoutTheEnginesReasonIsStillNotTakenForTheServersRefusal() {
    var h = new TestHost<>(connect(false));
    h.recordFailures = true;
    var node = new WebSocketIn();
    node.waitUnitMillis = 1;
    node.start(h);
    h.wsHandler.closed(
        TestHost.connection("c1", "wss://example.test/feed"),
        WebSocketHandler.REFUSED_BY_SERVER,
        "my own reason");
    assertThat(h.alarms).isEmpty();
    assertThat(h.failures).hasSize(1); // Reconnect off: the usual failure
    assertThat(h.wsConnects).isEqualTo(1);
    node.stop(h);
  }
}
