// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.Overloaded;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * Waiting changes a stop does not keep are told where that outlasts the stop: the server log at the
 * stop, the count in the node's context, and the node's log and alarm at the next start. The alarm
 * stays while what was kept is sent, and ends once a change seen since the start is sent.
 */
class FileWatchNotKeptTest {
  private static final String REASON = "the flow is backed up";

  private final List<String> serverLines = new ArrayList<>();
  private final Logger serverLog = Logger.getLogger(FileWatch.class.getName());
  private final Handler handler =
      new Handler() {
        @Override
        public void publish(LogRecord r) {
          if (r.getLevel().intValue() >= Level.WARNING.intValue())
            synchronized (serverLines) {
              serverLines.add(r.getMessage());
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
      };

  @BeforeEach
  void listen() {
    serverLog.addHandler(handler);
  }

  @AfterEach
  void stopListening() {
    serverLog.removeHandler(handler);
  }

  /** A host whose node context refuses a value when {@code refuse} says so. */
  static FileWatchWaitingTest.Host host(Predicate<JsonNode> refuse) {
    return new FileWatchWaitingTest.Host() {
      @Override
      public Context context(Context.Level level) {
        Context real = super.context(level);
        return new Context() {
          public JsonNode get(String key) {
            return real.get(key);
          }

          public void set(String key, JsonNode value) {
            if (refuse.test(value)) throw new ContextFull("no room");
            real.set(key, value);
          }

          public void delete(String key) {
            real.delete(key);
          }

          public JsonNode update(String key, java.util.function.UnaryOperator<JsonNode> change) {
            return real.update(key, change);
          }

          public java.util.Set<String> keys() {
            return real.keys();
          }
        };
      }
    };
  }

  /** {@code n} changes refused by the flow, then a stop. */
  static void stopWithWaiting(FileWatchWaitingTest.Host h, int n) throws Exception {
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 0; i < n; i++) h.change("in/f-" + i + ".txt");
    node.stop(h);
  }

  @Test
  void pastTheThousandTheServerLogAndTheNextStartSayHowManyWereNotKept() throws Exception {
    var h = new FileWatchWaitingTest.Host();
    stopWithWaiting(h, FileWatch.MOST_KEPT + 899);
    assertThat(serverLines)
        .containsExactly(
            "File Watch 'Test node' (flow 'Flow' in namespace 'Namespace'): 899 waiting changes were not kept over the stop, so they are not sent:"
                + " more than the node keeps over a stop (at most 1,000 changes or 256 KB). The"
                + " node says so when it starts.");
    assertThat(h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY).path("notKept").asInt())
        .isEqualTo(899);
    // the next start (a deploy, a restart of the server), with room now
    h.emitRefusal = null;
    h.alarms.clear();
    h.start(new FileWatch());
    assertThat(h.logLines).contains("warn: 899 changes from before the stop were not kept.");
    assertThat(h.alarms).containsExactly("899 changes from before the stop were not kept");
    assertThat(h.emitted).as("the kept ones").hasSize(FileWatch.MOST_KEPT);
    assertThat(h.alarm)
        .as("sending what was kept does not end it")
        .isEqualTo("899 changes from before the stop were not kept");
    h.change("in/new.txt");
    assertThat(h.emitted).hasSize(FileWatch.MOST_KEPT + 1);
    assertThat(h.alarm).as("a change seen since the start was sent").isNull();
    h.change("in/new-2.txt");
    assertThat(h.alarms).as("said once").hasSize(1);
  }

  @Test
  void oneIsSaidInTheSingular() throws Exception {
    var h = new FileWatchWaitingTest.Host();
    stopWithWaiting(h, FileWatch.MOST_KEPT + 1);
    assertThat(serverLines.get(0)).startsWith("File Watch 'Test node' (flow 'Flow' in namespace 'Namespace'): 1 waiting change was not kept over the"
        + " stop, so it is not sent: ");
    h.emitRefusal = null;
    h.start(new FileWatch());
    assertThat(h.alarm).isEqualTo("1 change from before the stop was not kept");
    assertThat(FileWatch.notKeptWords(1_234)).isEqualTo("1,234 changes from before the stop were not kept");
  }

  @Test
  void aContextWithRoomForNoChangeStillKeepsTheCount() throws Exception {
    var h = host(v -> v.path("count").asInt() > 0);
    stopWithWaiting(h, 10);
    assertThat(serverLines)
        .containsExactly(
            "File Watch 'Test node' (flow 'Flow' in namespace 'Namespace'): 10 waiting changes were not kept over the stop, so they are not sent: the"
                + " node's context had no room. The node says so when it starts.");
    h.emitRefusal = null;
    h.start(new FileWatch());
    assertThat(h.emitted).isEmpty();
    assertThat(h.alarm).isEqualTo("10 changes from before the stop were not kept");
    assertThat(h.logLines).contains("warn: 10 changes from before the stop were not kept.");
  }

  @Test
  void aContextWithNoRoomAtAllLeavesTheServerLogToTellIt() throws Exception {
    var h = host(v -> true);
    stopWithWaiting(h, 10);
    assertThat(serverLines)
        .containsExactly(
            "File Watch 'Test node' (flow 'Flow' in namespace 'Namespace'): 10 waiting changes were not kept over the stop, so they are not sent: the"
                + " node's context had no room. The node's context had no room for this count"
                + " either, so only this line tells it.");
    h.emitRefusal = null;
    h.alarms.clear();
    h.start(new FileWatch());
    assertThat(h.alarms).isEmpty();
  }

  @Test
  void allKeptSaysNothingAnywhere() throws Exception {
    var h = new FileWatchWaitingTest.Host();
    stopWithWaiting(h, 3);
    assertThat(serverLines).isEmpty();
    h.emitRefusal = null;
    h.alarms.clear();
    h.start(new FileWatch());
    assertThat(h.emitted).hasSize(3);
    assertThat(h.alarms).isEmpty();
  }

  /**
   * The flow is backed up again after the start: the busy alarm takes the place of the one for the
   * changes not kept, and once the kept ones are sent that one is back until a new change is sent.
   */
  @Test
  void aBusyFlowAfterTheStartDoesNotEndTheAlarmForThoseNotKept() throws Exception {
    var h = new FileWatchWaitingTest.Host();
    stopWithWaiting(h, FileWatch.MOST_KEPT + 5);
    h.start(new FileWatch()); // still refused
    assertThat(h.alarm).startsWith("the flow is backed up: 1,000 changes wait");
    h.emitRefusal = null;
    h.look();
    assertThat(h.emitted).hasSize(FileWatch.MOST_KEPT);
    assertThat(h.alarm).isEqualTo("5 changes from before the stop were not kept");
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/new.txt");
    assertThat(h.alarm).startsWith("the flow is backed up: 1 change waits");
    h.emitRefusal = null;
    h.look();
    assertThat(h.emitted).hasSize(FileWatch.MOST_KEPT + 1);
    assertThat(h.alarm).as("the new change was sent: both end").isNull();
  }

  /**
   * A change seen since the start is sent while the busy alarm stands and others still wait: the
   * busy alarm stays, and once the last one is sent no alarm is left.
   */
  @Test
  void aChangeSentWhileOthersStillWaitLeavesTheBusyAlarm() throws Exception {
    var h = host(v -> v.path("count").asInt() > 0);
    stopWithWaiting(h, 10);
    h.emitRefusal = null;
    h.start(new FileWatch());
    assertThat(h.alarm).isEqualTo("10 changes from before the stop were not kept");
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    h.change("in/b.txt");
    assertThat(h.alarm).startsWith("the flow is backed up: ");
    h.emitRefusal = null;
    h.takesOnly = 1;
    h.look();
    assertThat(h.emitted).hasSize(1);
    assertThat(h.alarm).as("one still waits").startsWith("the flow is backed up: ");
    h.takesOnly = -1;
    h.look();
    assertThat(h.emitted).hasSize(2);
    assertThat(h.alarm).as("nothing waits, and a change seen since the start was sent").isNull();
  }

  /** What an earlier version kept has no count: the start says nothing of changes not kept. */
  @Test
  void keptByAnEarlierVersionRaisesNoAlarm() throws Exception {
    var h = new FileWatchWaitingTest.Host();
    stopWithWaiting(h, 2);
    var v = (tools.jackson.databind.node.ObjectNode) h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY);
    v.remove("notKept");
    h.context(Context.Level.NODE).set(FileWatch.WAITING_KEY, v);
    h.emitRefusal = null;
    h.alarms.clear();
    h.start(new FileWatch());
    assertThat(h.emitted).hasSize(2);
    assertThat(h.alarms).isEmpty();
  }
}
