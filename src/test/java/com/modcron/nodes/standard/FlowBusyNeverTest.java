// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Overloaded;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** The log line of a message that can never fit: its words, and its own limit of one in ten seconds. */
class FlowBusyNeverTest {

  private static final String ENGINE = "more than " + Refusal.EVER + ". Send a smaller one";

  @Test
  void theNeverLineIsPinned() {
    long[] now = {0};
    var busy = new FlowBusy(() -> now[0]);
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    busy.noteNever(host.log(), new Overloaded(ENGINE));
    assertThat(host.logLines)
        .containsExactly("warn: " + FlowBusy.NEVER_LINE + ENGINE);
    assertThat(FlowBusy.NEVER_LINE).doesNotContain("refused", "backed up", "has no room");
  }

  @Test
  void aFloodOfNeversLogsOneLineInTenSecondsWithACount() {
    long[] now = {0};
    var busy = new FlowBusy(() -> now[0]);
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    for (int i = 0; i < 20; i++) {
      busy.noteNever(host.log(), new Overloaded(ENGINE));
      now[0] += TimeUnit.MILLISECONDS.toNanos(100);
    }
    assertThat(host.logLines).hasSize(1);
    now[0] = FlowBusy.LOG_EVERY_NANOS + 1;
    busy.noteNever(host.log(), new Overloaded(ENGINE));
    assertThat(host.logLines).hasSize(2);
    assertThat(host.logLines.get(1)).endsWith(ENGINE + " (19 more like it since the last line)");
  }

  @Test
  void aNeverAndABusyRefusalEachHaveTheirOwnLimit() {
    long[] now = {0};
    var busy = new FlowBusy(() -> now[0]);
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    busy.noteNever(host.log(), new Overloaded(ENGINE));
    busy.note(host.log(), new Overloaded("the inbox of a node is full for now"));
    assertThat(host.logLines).hasSize(2);
    assertThat(host.logLines.get(1)).contains("backed up");
    busy.noteNever(host.log(), new Overloaded(ENGINE));
    busy.note(host.log(), new Overloaded("the inbox of a node is full for now"));
    assertThat(host.logLines).hasSize(2);
  }

  /**
   * The call TCP In, UDP In, File Watch, WebSocket In and MQTT In make on a refusal: a never is
   * written as the never line, a refusal that is "not now" as the busy line.
   */
  @Test
  void theSharedNoteWritesTheNeverLineForANeverAndTheBusyLineOtherwise() {
    var busy = new FlowBusy(() -> 0L);
    var host = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    Refusal.note(busy, host.log(), new Overloaded(ENGINE), 0);
    assertThat(host.logLines).containsExactly("warn: " + FlowBusy.NEVER_LINE + ENGINE);
    var other = new FlowBusy(() -> 0L);
    var host2 = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    Refusal.note(other, host2.log(), new Overloaded("the inbox of a node is full for now"), 0);
    assertThat(host2.logLines)
        .containsExactly(
            "warn: A message was refused, the flow is backed up: the inbox of a node is full for now");
    // a value larger than the whole heap is a never whatever the words say
    var third = new FlowBusy(() -> 0L);
    var host3 = new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30));
    Refusal.note(third, host3.log(), new Overloaded("no room now"), Long.MAX_VALUE);
    assertThat(host3.logLines).singleElement().asString().contains(FlowBusy.NEVER_LINE);
  }
}
