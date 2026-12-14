// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.Hop;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DelayAndBatchTest {
  static Message arrivedAgo(String json, Duration ago) {
    Hop hop =
        new Hop("n0", "Before", "x", "out", Instant.now().minus(ago), null, Set.of(), 5, Map.of());
    return TestMessage.of(json).withHistory(List.of(hop));
  }

  // ---- Delay

  @Test
  void ofEqualDueTimesTheOlderMessageLeavesBeforeTheNewerOneThatIsOffered() throws Exception {
    Instant base = Instant.now().minusSeconds(5);
    var host = new TestHost<>(new Delay.Config("path", null, "payload.wait", null));
    // waiting: arrived at base, due 50 ms later
    host.inbox.add(((TestMessage) TestMessage.of("{\"wait\":0.05}")).withId("older"));
    host.arrivals.put("older", base);
    // offered: arrived 10 ms later with 40 ms to wait, so due at the same moment
    Hop hop = new Hop("n0", "Before", "x", "out", base.plusMillis(10), null, Set.of(), 5, Map.of());
    Message offered =
        ((TestMessage) TestMessage.of("{\"wait\":0.04}")).withId("newer").withHistory(List.of(hop));
    var out = new Delay().onMessage(offered, host);
    // both are due: both leave in this call, the older first
    assertThat(out.emissions().stream().map(e -> e.message().id()).toList())
        .containsExactly("older", "newer");
    assertThat(out.notYet()).isEmpty();
  }

  @Test
  void theMessagesThatFallDueTogetherAreSentOnAsTheFlowBehindHasRoom() throws Exception {
    Instant base = Instant.now().minusSeconds(60);
    var host = new TestHost<>(new Delay.Config("path", null, "payload.wait", null));
    for (int i = 0; i < 200; i++) {
      String id = String.format("w%03d", i);
      host.inbox.add(
          ((TestMessage) TestMessage.of("{\"wait\":" + (i % 2 == 0 ? "1" : "0.5") + "}"))
              .withId(id));
      host.arrivals.put(id, base.plusMillis(i));
    }
    // offered: not due for a long time, so it is handed back after the share of the due ones
    var out = new Delay().onMessage(arrivedAgo("{\"wait\":600}", Duration.ZERO), host);
    assertThat(out.isAsRoomAllows()).isTrue();
    assertThat(out.emissions()).hasSize(200);
    // in due order: the odd ones (0.5 s) first, then the even ones (1 s), each by arrival
    List<String> expected = new java.util.ArrayList<>();
    for (int parity : new int[] {1, 0}) {
      for (int i = parity; i < 200; i += 2) {
        expected.add(String.format("w%03d", i));
      }
    }
    assertThat(out.emissions()).allMatch(e -> e.output().equals("out"));
    assertThat(out.emissions().stream().map(e -> e.message().id()).toList())
        .containsExactlyElementsOf(expected);
    assertThat(out.notYet()).hasSize(1);
  }

  @Test
  void nothingDueIsNotAResultToSendOn() throws Exception {
    var host = new TestHost<>(new Delay.Config("path", null, "payload.wait", null));
    var out = new Delay().onMessage(arrivedAgo("{\"wait\":600}", Duration.ZERO), host);
    assertThat(out.isAsRoomAllows()).isFalse();
    assertThat(out.emissions()).isEmpty();
  }

  @Test
  void aFixedDelayIsCountedFromTheArrival() throws Exception {
    var host = new TestHost<>(new Delay.Config("fixed", 5.0, null, null));
    var out = new Delay().onMessage(arrivedAgo("{\"a\":1}", Duration.ofSeconds(2)), host);
    assertThat(out.emissions().getFirst().output()).isEqualTo("out");
    assertThat(out.emissions().getFirst().message().payload().get("a").asInt()).isEqualTo(1);
    assertThat(host.sleeps).hasSize(1);
    assertThat(host.sleeps.getFirst().toMillis()).isBetween(2500L, 3100L);
  }

  @Test
  void aMessageThatHasWaitedLongEnoughIsNotHeld() throws Exception {
    var host = new TestHost<>(new Delay.Config("fixed", 1.0, null, null));
    new Delay().onMessage(arrivedAgo("{}", Duration.ofSeconds(10)), host);
    assertThat(host.sleeps).isEmpty();
  }

  @Test
  void theDelayCanComeFromAPath() throws Exception {
    var host = new TestHost<>(new Delay.Config("path", null, "payload.wait", null));
    var out = new Delay().onMessage(arrivedAgo("{\"wait\":0.5}", Duration.ZERO), host);
    assertThat(out.emissions()).isEmpty();
    assertThat(out.notYet().getFirst().recallAfter().toMillis()).isBetween(300L, 600L);
    assertThat(host.sleeps).isEmpty();
  }

  @Test
  void badDelaysGoToTheErrorOutput() {
    var path = new TestHost<>(new Delay.Config("path", null, "payload.wait", 60.0));
    var node = new Delay();
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), path))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("no value");
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"wait\":\"soon\"}"), path))
        .hasMessageContaining("not a number");
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"wait\":-1}"), path))
        .hasMessageContaining("negative");
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"wait\":61}"), path))
        .hasMessageContaining("longest delay");
    assertThat(path.sleeps).isEmpty();
  }

  @Test
  void delayValidatesAndRunsInAPreview() {
    var draft = TestHost.draft(false, false, Set.of());
    var node = new Delay();
    assertThat(node.validate(new Delay.Config("fixed", 1.0, null, null), draft)).isEmpty();
    assertThat(node.validate(new Delay.Config("path", null, "bad path", 0.0), draft)).hasSize(2);
    assertThat(node.validate(new Delay.Config("fixed", -1.0, null, null), draft)).hasSize(1);
    SimulationResult r = NodeTester.run(Delay.class, "{\"seconds\":30}", "{\"a\":1}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).hasSize(1);
  }

  // ---- Batch

  Message m(String json) {
    return TestMessage.of(json);
  }

  @Test
  void aCountBatchTakesMessagesUntilItIsFull() throws Exception {
    var host = new TestHost<>(new Batch.Config("count", 3, null, null));
    host.inbox.add(m("2"));
    host.inbox.add(m("3"));
    host.inbox.add(m("4"));
    var out = new Batch().onMessage(m("1"), host);
    assertThat(out.emissions()).hasSize(1);
    assertThat(out.emissions().getFirst().message().payload().toString()).isEqualTo("[1,2,3]");
    assertThat(host.inbox).hasSize(1);
    assertThat(out.emissions().getFirst().message().sources()).hasSize(3);
    assertThat(host.awaits).containsOnlyNulls(); // no time limit in count mode
  }

  @Test
  void aTimeBatchEndsWhenNothingMoreComes() throws Exception {
    var host = new TestHost<>(new Batch.Config("time", null, 5.0, null));
    host.inbox.add(m("2"));
    var out = new Batch().onMessage(m("1"), host);
    assertThat(out.emissions().getFirst().message().payload().toString()).isEqualTo("[1,2]");
    assertThat(host.awaits).hasSize(3 - 1); // one message, then the limit passed with nothing
    assertThat(host.awaits.getFirst().toMillis()).isBetween(4000L, 5000L);
  }

  @Test
  void eitherStopsAtTheCountBeforeTheInterval() throws Exception {
    var host = new TestHost<>(new Batch.Config("either", 2, 60.0, null));
    host.inbox.add(m("2"));
    host.inbox.add(m("3"));
    var out = new Batch().onMessage(m("1"), host);
    assertThat(out.emissions().getFirst().message().payload().toString()).isEqualTo("[1,2]");
    assertThat(host.inbox).hasSize(1);
  }

  @Test
  void eitherStopsAtTheIntervalBeforeTheCount() throws Exception {
    var host = new TestHost<>(new Batch.Config("either", 100, 0.2, null));
    host.inbox.add(m("2"));
    var out = new Batch().onMessage(m("1"), host);
    assertThat(out.emissions().getFirst().message().payload().toString()).isEqualTo("[1,2]");
  }

  @Test
  void aValuePathCollectsPartsAndTagsAreMerged() throws Exception {
    var host = new TestHost<>(new Batch.Config("count", 3, null, "payload.v"));
    host.inbox.add(m("{\"v\":\"b\"}").withTags(Set.of("two")));
    host.inbox.add(m("{}"));
    var out = new Batch().onMessage(m("{\"v\":\"a\"}").withTags(Set.of("one")), host);
    var message = out.emissions().getFirst().message();
    assertThat(message.payload().toString()).isEqualTo("[\"a\",\"b\",null]");
    assertThat(message.tags()).containsExactlyInAnyOrder("one", "two");
  }

  @Test
  void batchValidatesAndRunsInAPreview() {
    var draft = TestHost.draft(false, false, Set.of());
    var node = new Batch();
    assertThat(node.validate(new Batch.Config("count", 5, null, null), draft)).isEmpty();
    assertThat(node.validate(new Batch.Config("nope", 0, null, "bad path"), draft)).hasSize(4);
    assertThat(node.validate(new Batch.Config("time", null, 0.0, null), draft)).hasSize(1);
    SimulationResult r =
        NodeTester.run(Batch.class, "{\"mode\":\"count\",\"size\":3}", "{\"a\":1}");
    assertThat(r.error()).isNull();
    assertThat(r.toString()).contains("[{");
  }

  // ---- per-message delay and keyed batch hold nothing between calls

  static Message at(String id, String json, Duration ago) {
    Hop hop =
        new Hop("n0", "Before", "x", "out", Instant.now().minus(ago), null, Set.of(), 5, Map.of());
    return ((TestMessage) TestMessage.of(json).withId(id)).withHistory(List.of(hop));
  }

  static void wait(TestHost<?> h, Message m, Duration ago) {
    h.inbox.add(m);
    h.arrivals.put(m.id(), Instant.now().minus(ago));
  }

  @Test
  void aDelayFromAPathSendsOnWhicheverMessageIsDueFirst() throws Exception {
    var c = new Delay.Config("path", null, "payload.wait", null);
    var host = new TestHost<>(c);
    wait(host, at("short", "{\"wait\":1}", Duration.ofSeconds(5)), Duration.ofSeconds(5));
    wait(host, at("later", "{\"wait\":30}", Duration.ofSeconds(5)), Duration.ofSeconds(5));
    var out = new Delay().onMessage(at("long", "{\"wait\":60}", Duration.ZERO), host);
    // the short one (due 4 s ago) overtakes; the offered one goes back until it is itself due
    assertThat(out.emissions()).hasSize(1);
    assertThat(out.emissions().getFirst().message().id()).isEqualTo("short");
    assertThat(out.notYet()).hasSize(1);
    assertThat(out.notYet().getFirst().message().id()).isEqualTo("long");
    assertThat(out.notYet().getFirst().recallAfter().toSeconds())
        .isBetween(59L, 61L); // its own due time, whatever else waits
    assertThat(host.inbox).hasSize(1);
    assertThat(host.sleeps).isEmpty();
  }

  @Test
  void aMessageNotYetDueIsHandedBackUntilItIs() throws Exception {
    var host = new TestHost<>(new Delay.Config("path", null, "payload.wait", null));
    var out = new Delay().onMessage(at("a", "{\"wait\":10}", Duration.ofSeconds(4)), host);
    assertThat(out.emissions()).isEmpty();
    assertThat(out.notYet().getFirst().recallAfter().toSeconds()).isBetween(5L, 6L);
    var due = new Delay().onMessage(at("a", "{\"wait\":10}", Duration.ofSeconds(11)), host);
    assertThat(due.emissions().getFirst().message().id()).isEqualTo("a");
    assertThat(due.notYet()).isEmpty();
  }

  @Test
  void aDelayFromAPathSendsEveryDueMessageInOneCallInDueOrder() throws Exception {
    var host = new TestHost<>(new Delay.Config("path", null, "payload.wait", null));
    Instant base = Instant.now().minusSeconds(100);
    // due at base+10 (c), base+5 (b), base+5 but arrived later (d), base+50 (not due: 'e' waits)
    wait(host, at("c", "{\"wait\":10}", Duration.ZERO), Duration.ofSeconds(100));
    wait(host, at("b", "{\"wait\":5}", Duration.ZERO), Duration.ofSeconds(100));
    wait(host, at("d", "{\"wait\":3}", Duration.ZERO), Duration.ofSeconds(98));
    wait(host, at("e", "{\"wait\":900}", Duration.ZERO), Duration.ofSeconds(100));
    host.seqs.put("c", 1L);
    host.seqs.put("b", 2L);
    host.seqs.put("d", 3L);
    var out = new Delay().onMessage(at("a", "{\"wait\":20}", Duration.ZERO), host);
    var ids = out.emissions().stream().map(e -> e.message().id()).toList();
    // a arrives now with 20 s to wait: not due. Due: b and d (base+5, by arrival b first), then c
    assertThat(ids).containsExactly("b", "d", "c");
    assertThat(out.notYet()).hasSize(1);
    assertThat(out.notYet().getFirst().message().id()).isEqualTo("a");
    assertThat(out.notYet().getFirst().recallAfter().toSeconds()).isBetween(19L, 21L);
    assertThat(host.inbox).extracting(Message::id).containsExactly("e");
  }

  @Test
  void anOfferedDueMessageLeavesWithTheOtherDueOnesInOrder() throws Exception {
    var host = new TestHost<>(new Delay.Config("path", null, "payload.wait", null));
    wait(host, at("w1", "{\"wait\":10}", Duration.ZERO), Duration.ofSeconds(60));
    wait(host, at("w2", "{\"wait\":1}", Duration.ZERO), Duration.ofSeconds(60));
    var out = new Delay().onMessage(at("f", "{\"wait\":30}", Duration.ZERO), host);
    // offered 'f' arrived now with 30 s: it is not due, but w2 then w1 are
    assertThat(out.emissions().stream().map(e -> e.message().id()).toList())
        .containsExactly("w2", "w1");
    assertThat(out.notYet().getFirst().recallAfter().toSeconds()).isBetween(29L, 31L);
    var due = new Delay().onMessage(at("g", "{\"wait\":1}", Duration.ofSeconds(60)), host);
    assertThat(due.emissions().stream().map(e -> e.message().id()).toList()).containsExactly("g");
    assertThat(due.notYet()).isEmpty();
  }

  @Test
  void aKeyedBatchHandedBackIsRecalledWhenItsKeyIsDue() throws Exception {
    var c = new Batch.Config("either", 100, 10.0, "payload.v", "payload.topic");
    var host = new TestHost<>(c);
    wait(host, at("a2", "{\"topic\":\"a\",\"v\":2}", Duration.ZERO), Duration.ofSeconds(4));
    var out = new Batch().onMessage(at("a1", "{\"topic\":\"a\",\"v\":1}", Duration.ZERO), host);
    // oldest of key a arrived 4 s ago, interval 10 s: due in 6 s (a1 itself arrived now)
    assertThat(out.emissions()).isEmpty();
    assertThat(out.notYet().getFirst().recallAfter().toSeconds()).isBetween(5L, 7L);
  }

  @Test
  void aFullKeyedBatchLeavesOnTheArrivalThatFillsItAmongManyWaitingKeys() throws Exception {
    var c = new Batch.Config("count", 2, null, "payload.v", "payload.topic");
    var host = new TestHost<>(c);
    for (int i = 0; i < 4000; i++) {
      wait(
          host,
          at("m" + i, "{\"topic\":\"k" + i + "\",\"v\":" + i + "}", Duration.ZERO),
          Duration.ZERO);
    }
    var out =
        new Batch().onMessage(at("last", "{\"topic\":\"k3999\",\"v\":0}", Duration.ZERO), host);
    assertThat(out.emissions()).hasSize(1);
    assertThat(host.inbox).hasSize(3999);
  }

  @Test
  void aKeyedBatchIsInArrivalOrderWhenTheOfferedMessageIsNewerThanItsMate() throws Exception {
    var c = new Batch.Config("count", 2, null, "payload.v", "payload.topic");
    var host = new TestHost<>(c);
    Instant t = Instant.now().minusSeconds(10);
    host.inbox.add(
        JoinTest.stamped(at("old", "{\"topic\":\"a\",\"v\":\"old\"}", Duration.ZERO), t, 3));
    host.arrivals.put("old", t);
    var offered =
        JoinTest.stamped(
            at("new", "{\"topic\":\"a\",\"v\":\"new\"}", Duration.ZERO), t.plusSeconds(2), 9);
    var out = new Batch().onMessage(offered, host);
    var m = out.emissions().getFirst().message();
    assertThat(m.payload().toString()).isEqualTo("[\"old\",\"new\"]");
    assertThat(m.sources()).extracting(r -> r.id()).containsExactly("old", "new");
    assertThat(m.id()).isEqualTo("old");
  }

  @Test
  void keyedBatchesWaitInTheInboxPerKey() throws Exception {
    var c = new Batch.Config("count", 2, null, "payload.v", "payload.topic");
    var host = new TestHost<>(c);
    wait(host, at("b1", "{\"topic\":\"b\",\"v\":10}", Duration.ZERO), Duration.ZERO);
    wait(host, at("a2", "{\"topic\":\"a\",\"v\":2}", Duration.ZERO), Duration.ZERO);
    var out = new Batch().onMessage(at("a1", "{\"topic\":\"a\",\"v\":1}", Duration.ZERO), host);
    assertThat(out.emissions().getFirst().message().payload().toString()).isEqualTo("[1,2]");
    assertThat(out.emissions().getFirst().message().sources()).hasSize(2);
    assertThat(host.inbox).hasSize(1); // topic b keeps waiting
    var alone = new Batch().onMessage(at("a3", "{\"topic\":\"a\",\"v\":3}", Duration.ZERO), host);
    assertThat(alone.emissions()).isEmpty();
    assertThat(alone.notYet().getFirst().recallAfter()).isNull(); // count only: wait for another
  }

  @Test
  void aKeyedBatchByTimeGoesWhenItsOldestMessageHasWaitedTheInterval() throws Exception {
    var c = new Batch.Config("either", 100, 10.0, "payload.v", "payload.topic");
    var host = new TestHost<>(c);
    wait(
        host,
        at("a2", "{\"topic\":\"a\",\"v\":2}", Duration.ofSeconds(12)),
        Duration.ofSeconds(12));
    wait(
        host,
        at("b1", "{\"topic\":\"b\",\"v\":9}", Duration.ofSeconds(12)),
        Duration.ofSeconds(12));
    var out =
        new Batch().onMessage(at("a1", "{\"topic\":\"a\",\"v\":1}", Duration.ofSeconds(1)), host);
    assertThat(out.emissions().getFirst().message().payload().toString()).isEqualTo("[1,2]");
    var young =
        new Batch().onMessage(at("c1", "{\"topic\":\"c\",\"v\":1}", Duration.ofSeconds(3)), host);
    assertThat(young.notYet().getFirst().recallAfter().toSeconds()).isBetween(6L, 8L);
    assertThat(
            new Batch()
                .validate(
                    new Batch.Config("count", 2, null, null, "history[-1]"),
                    TestHost.draft(false, false, Set.of())))
        .hasSize(1);
  }
}
