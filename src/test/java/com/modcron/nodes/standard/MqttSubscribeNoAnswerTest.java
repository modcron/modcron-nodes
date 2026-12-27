// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.standard.MqttConnectNotReadTest.AtOnceBroker;
import java.util.List;
import java.util.function.DoubleSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A subscription whose answer (SUBACK) is not read within the subscribe wait. When this server's
 * own reading waited (a kept message waiting for its connection's own room), the broker did answer
 * and the answer is read once the wait is over: no failure. When the broker gives no answer at
 * all, that is a broker not answering, not a refusal: the connection is made again, the node does
 * not fail, and so nothing it was handing over is taken twice. A broker stand-in on a socket.
 */
class MqttSubscribeNoAnswerTest {

  DoubleSupplier savedJitter;
  long savedOwnRoomWait;
  int savedKeepAlive;
  AtOnceBroker broker;
  volatile MqttIn node;
  TestHost<MqttIn.Config> host;
  /** Runs once, on the deliverer, as the flow takes the first message (then cleared). */
  volatile Runnable firstTake;
  /** Whether a failure of the node restarts it, as the engine does after a crash. */
  volatile boolean restartOnFailure;
  final List<String> restarts = new java.util.concurrent.CopyOnWriteArrayList<>();

  @BeforeEach
  void start() {
    savedJitter = MqttShared.jitter;
    savedOwnRoomWait = MqttReadGate.ownRoomWaitMillis;
    savedKeepAlive = MqttShared.keepAliveSeconds;
    MqttShared.unitMillis = 50;
    MqttShared.jitter = () -> 1.0;
  }

  @AfterEach
  void stop() throws Exception {
    restartOnFailure = false;
    if (node != null) {
      node.stop(host);
    }
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    MqttReadGate.ownRoomWaitMillis = savedOwnRoomWait;
    MqttShared.keepAliveSeconds = savedKeepAlive;
    MqttShared.onHeldRoomPassed = null;
    MqttShared.beforeSubscribe = null;
    firstTake = null;
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    if (broker != null) {
      broker.close();
    }
  }

  private TestHost<MqttIn.Config> hostWith(MqttNotReadLossTest.CountedShare share) {
    return hostWith(share, 0);
  }

  /** As above, with 'Give up after' {@code giveUpMinutes}. */
  private TestHost<MqttIn.Config> hostWith(MqttNotReadLossTest.CountedShare share, int giveUpMinutes) {
    TestHost<MqttIn.Config> h =
        new TestHost<>(new MqttIn.Config("b", "plant/#", 1, "text", giveUpMinutes)) {
          @Override
          public com.modcron.node.NodeConnections connections() {
            return share;
          }

          @Override
          public void emit(String output, com.modcron.node.Message message) {
            Runnable once = firstTake;
            if (once != null) {
              firstTake = null;
              once.run();
            }
            super.emit(output, message);
          }

          @Override
          public void fail(Throwable cause) {
            super.fail(cause);
            if (restartOnFailure) {
              // as the engine after a crash: the listener stopped and started again, at once
              Thread.ofVirtual()
                  .start(
                      () -> {
                        restarts.add(String.valueOf(cause.getMessage()));
                        try {
                          node.stop(this);
                          MqttIn again = new MqttIn();
                          again.start(this);
                          node = again;
                        } catch (Exception e) {
                          restarts.add("restart failed: " + e);
                        }
                      });
            }
          }
        };
    h.recordFailures = true;
    h.services.put("b", new MqttBroker(broker.url(), "no-answer", null, null, null, null, true));
    return h;
  }

  private static void sleepQuietly(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private String what() {
    return "taken " + host.emitted.size() + ", connects " + broker.levels.size() + ", subscribes "
        + broker.subscribes + ", pubacks " + broker.pubacks + ", failures " + host.failures
        + ", restarts " + restarts + ", log " + host.logLines;
  }

  /**
   * A kept session: right after the CONNACK the broker sends two kept messages, then answers the
   * SUBSCRIBE. The second waits for its connection's own room (the first holds it while the flow
   * takes it, 16 s): the reading thread waits past the 15 s subscribe wait before it reaches the
   * SUBACK. The broker answered: the subscription stands, the node does not fail, both are taken
   * once, on one connection.
   */
  @Test
  void aSubackReadLateBecauseThisServerWaitedForItsOwnRoomIsNoFailure() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    var two = new java.io.ByteArrayOutputStream();
    two.writeBytes(AtOnceBroker.publish("plant/one", 8, false, 12 * 1024));
    two.writeBytes(AtOnceBroker.publish("plant/two", 9, false, 16 * 1024));
    broker.script = n -> n == 1 ? List.of(two.toByteArray()) : List.of();
    var share = new MqttNotReadLossTest.CountedShare(24 * 1024); // room for one at a time
    host = hostWith(share);
    MqttShared.keepAliveSeconds = 60;
    MqttReadGate.ownRoomWaitMillis = 20_000;
    firstTake = () -> sleepQuietly(16_000);
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 40_000;
    while (host.emitted.size() < 2 && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    Thread.sleep(1_000); // a failure or a second connect would come now
    assertThat(host.failures).as("no failure: " + what()).isEmpty();
    assertThat(String.join("\n", host.logLines))
        .as("not said as refused: " + what())
        .doesNotContain("refused the subscription");
    assertThat(host.emitted).as("both taken, once: " + what()).hasSize(2);
    assertThat(broker.levels).as("one connection: " + what()).hasSize(1);
    assertThat(broker.pubacks).as("both acknowledged there: " + what()).containsExactly("1:8", "1:9");
  }

  /**
   * The subscribe wait: 15 s, plus what the reading thread waited for its own room, and never more
   * than one and a half keepalives in all (15 s when that is less), however long the reading waits.
   */
  @Test
  void theSubscribeWaitGrowsByOurOwnWaitUpToOneAndAHalfKeepalives() {
    long s = 1_000_000_000L; // nanoseconds
    // no own wait: 15 s
    assertThat(MqttShared.subscribeWaitOver(0, 14 * s, 0, 30)).isFalse();
    assertThat(MqttShared.subscribeWaitOver(0, 15 * s, 0, 30)).isTrue();
    // 16 s of own wait: 31 s
    assertThat(MqttShared.subscribeWaitOver(0, 30 * s, 16 * s, 30)).isFalse();
    assertThat(MqttShared.subscribeWaitOver(0, 31 * s, 16 * s, 30)).isTrue();
    // the cap: keepalive 30 s → 45 s in all, whatever the own wait
    assertThat(MqttShared.subscribeWaitOver(0, 44 * s, 1_000 * s, 30)).isFalse();
    assertThat(MqttShared.subscribeWaitOver(0, 45 * s, 1_000 * s, 30)).isTrue();
    assertThat(MqttShared.subscribeWaitOver(0, 45 * s, Long.MAX_VALUE, 30)).isTrue();
    // keepalive 4 s: 1.5 keepalives is 6 s, so 15 s stays the floor
    assertThat(MqttShared.subscribeWaitOver(0, 14 * s, 1_000 * s, 4)).isFalse();
    assertThat(MqttShared.subscribeWaitOver(0, 15 * s, 1_000 * s, 4)).isTrue();
    // a start later than 0, and a negative own wait counts as none
    assertThat(MqttShared.subscribeWaitOver(100 * s, 114 * s, -5 * s, 30)).isFalse();
    assertThat(MqttShared.subscribeWaitOver(100 * s, 115 * s, -5 * s, 30)).isTrue();
  }

  /**
   * The connection is lost while a subscription waits for its answer (the broker cut it 500 ms
   * after the SUBSCRIBE, never answering). The subscription ends with the connection, at once:
   * not said as a broker that did not answer, and the next connection comes after the short
   * back-off, not after the 15 s subscribe wait.
   */
  @Test
  void aSubscriptionWaitingWhenTheConnectionIsLostEndsWithIt() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.subackAt = n -> n >= 2;
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20));
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 10_000;
    while (broker.subscribes.isEmpty() && System.currentTimeMillis() < end) {
      Thread.sleep(10);
    }
    Thread.sleep(500);
    long cut = System.nanoTime();
    broker.cut();
    end = System.currentTimeMillis() + 30_000;
    while (broker.subscribes.stream().noneMatch(n -> n >= 2) && System.currentTimeMillis() < end) {
      Thread.sleep(10);
    }
    long again = (System.nanoTime() - cut) / 1_000_000;
    Thread.sleep(300);
    assertThat(String.join("\n", host.logLines))
        .as("not said as no answer: " + what())
        .doesNotContain("did not answer");
    assertThat(again).as("connected and subscribed again soon, ms: " + what()).isLessThan(5_000);
    assertThat(host.failures).as("no failure: " + what()).isEmpty();
  }

  /**
   * As the late SUBACK above, with the moment a message's held room passes from the read gate to
   * the message handed to the nodes made 300 ms long (as a busy server can make it). The next
   * message, waiting for its connection's own room meanwhile, still sees that room held, as it is:
   * it waits, and is read once the first is taken; it is not refused as if no own room were held.
   */
  @Test
  void aMessageWaitingForOwnRoomSeesTheRoomHeldWhileItPassesToTheNodes() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    var two = new java.io.ByteArrayOutputStream();
    two.writeBytes(AtOnceBroker.publish("plant/one", 8, false, 12 * 1024));
    two.writeBytes(AtOnceBroker.publish("plant/two", 9, false, 16 * 1024));
    broker.script = n -> n == 1 ? List.of(two.toByteArray()) : List.of();
    host = hostWith(new MqttNotReadLossTest.CountedShare(24 * 1024)); // room for one at a time
    MqttShared.keepAliveSeconds = 60;
    MqttReadGate.ownRoomWaitMillis = 10_000;
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.onHeldRoomPassed =
        () -> {
          if (first.compareAndSet(false, true)) {
            sleepQuietly(300);
          }
        };
    firstTake = () -> sleepQuietly(1_000);
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 20_000;
    while (host.emitted.size() < 2 && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    Thread.sleep(500);
    assertThat(String.join("\n", host.logLines))
        .as("not refused: " + what())
        .doesNotContain("was not read");
    assertThat(host.emitted).as("both taken, once: " + what()).hasSize(2);
    assertThat(broker.levels).as("one connection: " + what()).hasSize(1);
  }

  /**
   * The broker never answers the SUBSCRIBE. That is no answer, not a refusal: said as such, the
   * connection is made again and the subscription asked again there, and the node does not fail.
   */
  @Test
  void aSubscriptionTheBrokerNeverAnswersIsNoAnswerAndTheConnectionIsMadeAgain() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.subackAt = n -> false;
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20));
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 45_000;
    while (broker.subscribes.stream().noneMatch(n -> n >= 2) && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    Thread.sleep(500);
    String log = String.join("\n", host.logLines);
    assertThat(host.failures).as("no failure: " + what()).isEmpty();
    assertThat(log).as("not said as refused: " + what()).doesNotContain("refused the subscription");
    assertThat(log)
        .as("said as no answer: " + what())
        .contains(": the broker did not answer the subscription to plant/# within 15 seconds. Trying again.");
    assertThat(broker.subscribes).as("asked again on the next connection: " + what()).contains(1, 2);
  }

  /**
   * A packet the MQTT client cannot read comes where the SUBACK should be. The client loses the
   * connection for it; nothing was refused. The connection is made again and the subscription asked
   * again there, and the node does not fail (it would be started again, and with a kept session
   * take a message twice that it was taking).
   */
  @Test
  void anUnreadablePacketInPlaceOfTheSubackIsALostConnectionNotARefusal() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.subackInstead = (n, id) -> n == 1 ? new byte[] {0x00, 0x00} : null; // packet type 0
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue(
        "connected again",
        () -> host.logLines.stream().anyMatch(l -> l.contains("Connected again to ")));
    assertThat(host.failures).as("no failure: " + what()).isEmpty();
    assertThat(String.join("\n", host.logLines))
        .as("said as a lost connection: " + what())
        .contains("No connection to ")
        .doesNotContain("refused the subscription");
    assertThat(broker.subscribes).as("asked again, once: " + what()).containsExactly(1, 2);
  }

  /** The broker refuses the subscription (a SUBACK with 0x80): said as refused, the node fails. */
  @Test
  void aSubscriptionTheBrokerRefusesFailsTheNode() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.subackInstead = (n, id) -> new byte[] {(byte) 0x90, 0x03, id[0], id[1], (byte) 0x80};
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20));
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue("the node failed", () -> !host.failures.isEmpty());
    assertThat(host.failures.get(0))
        .as(what())
        .hasMessageContaining("The broker refused the subscription to plant/#");
  }

  /**
   * A connection closed because the broker did not answer its subscription is not said as
   * connected: only the next one, which is answered, is.
   */
  @Test
  void aConnectionClosedForASubscriptionWithNoAnswerIsNotSaidAsConnected() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.subackAt = n -> n >= 2;
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20));
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 45_000;
    while (host.logLines.stream().noneMatch(l -> l.contains("Connected again to "))
        && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    Thread.sleep(500);
    assertThat(broker.subscribes).as("subscribed on both: " + what()).contains(1, 2);
    assertThat(host.logLines.stream().filter(l -> l.contains("Connected")))
        .as("said as connected once, for the second: " + what())
        .hasSize(1)
        .allMatch(l -> l.contains("Connected again to "));
  }

  /**
   * The connection was closed because the broker did not answer a subscription. Paho may then tell
   * of a lost connection too, and a second subscription whose wait ended at the same time comes to
   * the same end: the connection is said as lost once, for no answer, and made again once.
   */
  @Test
  void aConnectionClosedForNoAnswerIsSaidAsLostOnceWhateverElseEndsIt() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20));
    MqttShared.unitMillis = 1_000; // the next connect at least 1 s after the close
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 10_000;
    while (host.logLines.stream().noneMatch(l -> l.contains("Connected to "))
        && System.currentTimeMillis() < end) {
      Thread.sleep(20);
    }
    Object c = onlyConnection();
    var noAnswer = c.getClass().getDeclaredMethod("noAnswer", String.class, long.class);
    noAnswer.setAccessible(true);
    noAnswer.invoke(c, "plant/#", 15_000L); // closes the connection, said once
    noAnswer.invoke(c, "plant/#", 15_000L); // a second subscription's wait, ended together
    ((org.eclipse.paho.client.mqttv3.MqttCallback) c)
        .connectionLost(new java.io.IOException("Connection reset")); // Paho telling of it
    end = System.currentTimeMillis() + 10_000;
    while (broker.subscribes.stream().noneMatch(n -> n >= 2) && System.currentTimeMillis() < end) {
      Thread.sleep(20);
    }
    Thread.sleep(2_500); // a second loss would make one more connection by now
    assertThat(host.logLines.stream().filter(l -> l.contains("No connection to ")))
        .as("said as lost once, for no answer: " + what())
        .hasSize(1)
        .allMatch(
            l -> l.contains("the broker did not answer the subscription to plant/# within 15 seconds"));
    assertThat(broker.levels).as("made again once: " + what()).hasSize(2);
  }

  /**
   * The reading thread waited 10 s for its connection's own room before the subscribe is asked
   * (both kept messages are taken by then). That wait is not the subscription's: a broker that
   * does not answer it is no answer after the 15 s subscribe wait, not 25 s.
   */
  @Test
  void anOwnRoomWaitBeforeTheSubscribeDoesNotLengthenItsWait() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.subackAt = n -> n >= 2;
    var two = new java.io.ByteArrayOutputStream();
    two.writeBytes(AtOnceBroker.publish("plant/one", 8, false, 12 * 1024));
    two.writeBytes(AtOnceBroker.publish("plant/two", 9, false, 16 * 1024));
    broker.script = n -> n == 1 ? List.of(two.toByteArray()) : List.of();
    host = hostWith(new MqttNotReadLossTest.CountedShare(24 * 1024)); // room for one at a time
    MqttShared.keepAliveSeconds = 60;
    MqttReadGate.ownRoomWaitMillis = 20_000;
    firstTake = () -> sleepQuietly(10_000); // the second waits for its own room meanwhile
    var first = new java.util.concurrent.atomic.AtomicBoolean();
    MqttShared.beforeSubscribe =
        filter -> {
          if (first.compareAndSet(false, true)) {
            long until = System.currentTimeMillis() + 30_000;
            while (host.emitted.size() < 2 && System.currentTimeMillis() < until) {
              sleepQuietly(20); // the subscribe is asked once the wait is over
            }
          }
        };
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 60_000;
    while (host.logLines.stream().noneMatch(l -> l.contains("did not answer"))
        && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    assertThat(host.emitted).as("both taken before the subscribe: " + what()).hasSize(2);
    assertThat(String.join("\n", host.logLines))
        .as("no answer after 15 s: " + what())
        .contains("the broker did not answer the subscription to plant/# within 15 seconds");
  }

  private static Object onlyConnection() throws Exception {
    var f = MqttShared.class.getDeclaredField("CONNECTIONS");
    f.setAccessible(true);
    var map = (java.util.Map<?, ?>) f.get(null);
    synchronized (map) {
      assertThat(map).hasSize(1);
      return map.values().iterator().next();
    }
  }

  /**
   * A broker that never answers the SUBSCRIBE, with 'Give up after' 1 minute: it counts as not
   * reached (each connection ends before it stayed up), so after that minute the node fails once,
   * as documented, in the words of a broker not reachable, never as a refusal; and not again.
   */
  @Test
  void aBrokerThatNeverAnswersASubscriptionIsGivenUpOnOnceInWordsAfterTheGiveUpTime()
      throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.subackAt = n -> false;
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20), 1);
    long started = System.nanoTime();
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 110_000;
    while (host.failures.isEmpty() && System.currentTimeMillis() < end) {
      Thread.sleep(100);
    }
    long failedAfter = (System.nanoTime() - started) / 1_000_000;
    Thread.sleep(17_000); // past one more subscription with no answer: a second failure would come
    assertThat(host.failures).as("failed once: " + what()).hasSize(1);
    String words = String.valueOf(host.failures.get(0).getMessage());
    assertThat(words)
        .as("in the words of a broker not reachable: " + what())
        .contains("The broker has not been reachable for")
        .doesNotContain("refused");
    assertThat(failedAfter).as("not before the minute: " + what()).isGreaterThanOrEqualTo(60_000);
  }

  /**
   * A flow slower than the subscribe wait, with a kept session: a message is being taken (slowly)
   * when the subscription gets no answer. The engine restarts a failed node; a restart would forget
   * the message was taken and take it again when the broker sends it again. It is taken once, and
   * acknowledged when sent again.
   */
  @Test
  void aMessageBeingTakenWhenTheSubscriptionGetsNoAnswerIsTakenOnce() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    broker.subackAt = n -> n >= 2;
    byte[] first = AtOnceBroker.publish("plant/s", 8, false, 8);
    byte[] again = AtOnceBroker.publish("plant/s", 8, true, 8); // sent again: no PUBACK yet
    broker.script = n -> List.of(n == 1 ? first : again);
    host = hostWith(new MqttNotReadLossTest.CountedShare(1 << 20));
    restartOnFailure = true;
    firstTake = () -> sleepQuietly(16_000); // still being taken when the subscribe wait ends
    node = new MqttIn();
    node.start(host);
    long end = System.currentTimeMillis() + 45_000;
    while (broker.pubacks.stream().noneMatch(p -> !p.startsWith("1:"))
        && host.emitted.size() < 2
        && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    Thread.sleep(1_000); // a second hand-over would come now
    assertThat(host.failures).as("no failure, so no restart: " + what()).isEmpty();
    assertThat(host.emitted).as("taken once: " + what()).hasSize(1);
    assertThat(broker.pubacks)
        .as("acknowledged when sent again: " + what())
        .anyMatch(p -> !p.startsWith("1:") && p.endsWith(":8"));
  }
}
