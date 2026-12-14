// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.Hop;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class JoinTest {
  final Join node = new Join();

  static Join.Config split(Integer timeout, String onTimeout) {
    return new Join.Config("split", null, null, null, null, null, null, null, timeout, onTimeout);
  }

  Split.Config splitConfig(String mode, String delimiter) {
    return new Split.Config(mode, null, null, delimiter, null, null, null);
  }

  static List<Message> parts(Split.Config c, String json) throws Exception {
    return new Split()
        .onMessage(TestMessage.of(json), new TestHost<>(c)).emissions().stream()
            .map(Outputs.Emission::message)
            .toList();
  }

  /** Gives each message its own id (m0, m1, ...) and says when it left the node before. */
  static List<Message> arrived(List<Message> messages, Duration ago) {
    List<Message> out = new ArrayList<>();
    for (int i = 0; i < messages.size(); i++) {
      Hop hop =
          new Hop(
              "n0", "Before", "x", "out", Instant.now().minus(ago), null, Set.of(), 5, Map.of());
      out.add(((TestMessage) messages.get(i)).withId("m" + i).withHistory(List.of(hop)));
    }
    return out;
  }

  /** The engine offers the first message; the rest are waiting in the inbox. */
  static final class Run {
    final TestHost<Join.Config> host;
    final Outputs outputs;

    Run(TestHost<Join.Config> host, Outputs outputs) {
      this.host = host;
      this.outputs = outputs;
    }

    List<Message> sent() {
      return outputs.emissions().stream().map(Outputs.Emission::message).toList();
    }
  }

  Run run(Join.Config c, List<Message> messages) throws Exception {
    var host = new TestHost<>(c);
    for (int i = 1; i < messages.size(); i++) {
      host.inbox.add(messages.get(i));
      host.arrivals.put(
          messages.get(i).id(), ((TestMessage) messages.get(i)).history().getFirst().at());
    }
    return new Run(host, node.onMessage(messages.getFirst(), host));
  }

  @Test
  void aCompleteGroupIsTakenAndJoinedInOrderWhateverOrderThePartsCame() throws Exception {
    var p = new ArrayList<>(parts(splitConfig("array", null), "[\"a\",{\"b\":1},3]"));
    p.set(1, p.get(1).withTags(Set.of("extra", "split:1:1:3:array:m1")));
    Collections.reverse(p);
    var r = run(split(30, null), arrived(p, Duration.ofSeconds(1)));
    assertThat(r.sent()).hasSize(1);
    var m = r.sent().getFirst();
    assertThat(m.payload().toString()).isEqualTo("[\"a\",{\"b\":1},3]");
    assertThat(m.tags()).containsExactly("extra");
    assertThat(m.sources()).hasSize(3);
    assertThat(r.host.inbox).isEmpty();
    assertThat(r.outputs.notYet()).isEmpty();
  }

  @Test
  void anIncompleteGroupIsHandedBackAndComesBackWhenTheTimeIsUp() throws Exception {
    var p = arrived(parts(splitConfig("array", null), "[1,2,3]"), Duration.ofSeconds(2));
    var r = run(split(30, null), List.of(p.get(0), p.get(2)));
    assertThat(r.sent()).isEmpty();
    assertThat(r.outputs.notYet()).hasSize(1);
    assertThat(r.outputs.notYet().getFirst().message()).isSameAs(p.get(0));
    // recalled when the oldest part has waited 30 s: about 28 s from now
    assertThat(r.outputs.notYet().getFirst().recallAfter().toSeconds()).isBetween(27L, 29L);
    assertThat(r.host.inbox).hasSize(1); // the mate stays where it is
  }

  @Test
  void whenTimeRunsOutTheGroupIsJoinedFromWhatCameOrItsPartsGoToTheErrorOutput() throws Exception {
    var p = arrived(parts(splitConfig("array", null), "[1,2,3]"), Duration.ofSeconds(60));
    var partial = run(split(30, null), List.of(p.get(0), p.get(2)));
    assertThat(partial.sent()).hasSize(1);
    assertThat(partial.sent().getFirst().payload().toString()).isEqualTo("[1,3]");
    assertThat(partial.sent().getFirst().tags()).containsExactly("join-incomplete");
    assertThat(partial.host.inbox).isEmpty();

    var error = run(split(30, "error"), List.of(p.get(0), p.get(2)));
    assertThat(error.sent()).isEmpty();
    assertThat(error.outputs.failures()).hasSize(2);
    assertThat(error.outputs.failures().getFirst().what())
        .contains("did not complete")
        .contains("2 of 3");
    assertThat(error.host.inbox).isEmpty();
  }

  @Test
  void otherGroupsInTheInboxAreNotTouched() throws Exception {
    var a = parts(splitConfig("array", null), "[1,2]");
    var b =
        parts(splitConfig("array", null), "[8,9]").stream()
            .map(m -> m.withTags(Set.of(m.tags().iterator().next().replace(":m1", ":other"))))
            .toList();
    // a0 is offered; a1 and both b parts wait: a is complete, b stays
    var all = arrived(List.of(a.get(0), b.get(0), a.get(1), b.get(1)), Duration.ofSeconds(1));
    var r = run(split(30, null), all);
    assertThat(r.sent().getFirst().payload().toString()).isEqualTo("[1,2]");
    assertThat(r.host.inbox).hasSize(2);
  }

  @Test
  void putsTextAndObjectsBack() throws Exception {
    var lines =
        run(
            split(30, null),
            arrived(parts(splitConfig("string", null), "\"one\\ntwo\\nthree\""), Duration.ZERO));
    assertThat(lines.sent().getFirst().payload().asString()).isEqualTo("one\ntwo\nthree");
    var commas =
        run(
            split(30, null),
            arrived(parts(splitConfig("string", ", "), "\"a, b, , c\""), Duration.ZERO));
    assertThat(commas.sent().getFirst().payload().asString()).isEqualTo("a, b, , c");
    var object =
        run(
            split(30, null),
            arrived(parts(splitConfig("object", null), "{\"x y\":1,\"z\":[2]}"), Duration.ZERO));
    assertThat(object.sent().getFirst().payload().toString()).isEqualTo("{\"x y\":1,\"z\":[2]}");
  }

  @Test
  void aPartPathAndAResultPathKeepTheRestOfThePayload() throws Exception {
    var sc = new Split.Config("array", "payload.items", "payload.item", null, null, null, null);
    var p = new ArrayList<>(parts(sc, "{\"id\":7,\"items\":[1,2]}"));
    p.set(0, p.get(0).withValueAt("payload.item", TestMessage.JSON.readTree("10")));
    var c =
        new Join.Config(
            "split", null, null, null, null, null, "payload.item", "payload.items", 30, null);
    var m = run(c, arrived(p, Duration.ZERO)).sent().getFirst();
    assertThat(m.payload().get("id").asInt()).isEqualTo(7);
    assertThat(m.payload().get("items").toString()).isEqualTo("[10,2]");
  }

  @Test
  void aNestedSplitIsJoinedOneLevelAtATime() throws Exception {
    var outer = parts(splitConfig("array", null), "[[1,2],[3]]");
    // parts of outer part 0, split again: depth 2
    var deeper =
        new Split()
                .onMessage(
                    TestMessage.of("[10,20]").withTags(outer.get(0).tags()),
                    new TestHost<>(splitConfig("array", null)))
                .emissions()
                .stream()
                .map(Outputs.Emission::message)
                .toList();
    var r = run(split(30, null), arrived(deeper, Duration.ZERO));
    assertThat(r.sent().getFirst().payload().toString()).isEqualTo("[10,20]");
    assertThat(SplitParts.find(r.sent().getFirst()).depth()).isEqualTo(1);
  }

  @Test
  void messagesThatAreNotPartsPassOn() throws Exception {
    var r = run(split(30, null), arrived(List.of(TestMessage.of("\"plain\"")), Duration.ZERO));
    assertThat(r.sent().getFirst().payload().asString()).isEqualTo("plain");
    assertThat(r.outputs.notYet()).isEmpty();
  }

  @Test
  void countModeJoinsEveryNMessagesInInboxOrder() throws Exception {
    var c = new Join.Config("count", 2, null, "array", null, null, null, null, 0, null);
    var four =
        arrived(
            List.of(
                TestMessage.of("1"), TestMessage.of("2"), TestMessage.of("3"), TestMessage.of("4")),
            Duration.ZERO);
    var r = run(c, four);
    assertThat(r.sent().getFirst().payload().toString()).isEqualTo("[1,2]");
    assertThat(r.host.inbox).hasSize(2);
    // a lone message waits for ever with limit 0
    var lone = run(c, arrived(List.of(TestMessage.of("5")), Duration.ofDays(1)));
    assertThat(lone.outputs.notYet().getFirst().recallAfter()).isNull();
    // with a limit it goes on partial
    var timed = new Join.Config("count", 2, null, "array", null, null, null, null, 5, null);
    var partial = run(timed, arrived(List.of(TestMessage.of("5")), Duration.ofSeconds(10)));
    assertThat(partial.sent().getFirst().payload().toString()).isEqualTo("[5]");
    assertThat(partial.sent().getFirst().tags()).contains("join-incomplete");
  }

  @Test
  void countModeCanJoinAsTextOrObject() throws Exception {
    var text = new Join.Config("count", 3, null, "string", "-", null, "payload.v", null, 0, null);
    var out =
        run(
            text,
            arrived(
                List.of(
                    TestMessage.of("{\"v\":\"a\"}"),
                    TestMessage.of("{\"v\":\"b\"}"),
                    TestMessage.of("{\"v\":3}")),
                Duration.ZERO));
    assertThat(out.sent().getFirst().payload().asString()).isEqualTo("a-b-3");

    var obj =
        new Join.Config(
            "count", 2, null, "object", null, "payload.k", "payload.v", "payload.joined", 0, null);
    var o =
        run(
            obj,
            arrived(
                List.of(
                    TestMessage.of("{\"k\":\"x\",\"v\":1}"),
                    TestMessage.of("{\"k\":\"y\",\"v\":2}")),
                Duration.ZERO));
    assertThat(o.sent().getFirst().payload().get("joined").toString())
        .isEqualTo("{\"x\":1,\"y\":2}");
  }

  /** The message as the engine hands it over: it says when and in which place it arrived. */
  static Message stamped(Message m, Instant at, long seq) {
    return (Message)
        java.lang.reflect.Proxy.newProxyInstance(
            Message.class.getClassLoader(),
            new Class<?>[] {Message.class},
            (proxy, method, args) -> {
              if (method.getName().equals("arrivedAt")) {
                return at;
              }
              if (method.getName().equals("arrivalSeq")) {
                return seq;
              }
              if (method.getName().equals("equals")) {
                return proxy == args[0];
              }
              if (method.getName().equals("hashCode")) {
                return System.identityHashCode(proxy);
              }
              try {
                return method.invoke(m, args);
              } catch (java.lang.reflect.InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  /** The offered message is newer than its mate, which waits in the inbox. */
  Run runWithNewerOffered(Join.Config c, String older, String newer) throws Exception {
    Instant t = Instant.now().minusSeconds(10);
    var mate = stamped(TestMessage.of(older).withId("old"), t, 3);
    var offered = stamped(TestMessage.of(newer).withId("new"), t.plusSeconds(2), 9);
    var host = new TestHost<>(c);
    host.inbox.add(mate);
    host.arrivals.put("old", t);
    host.seqs.put("old", 3L);
    return new Run(host, node.onMessage(offered, host));
  }

  @Test
  void countModeJoinsInArrivalOrderWhenTheOfferedMessageIsNewerThanItsMate() throws Exception {
    var c = new Join.Config("count", 2, null, "array", null, null, "payload.v", null, 0, null);
    var r = runWithNewerOffered(c, "{\"v\":\"old\"}", "{\"v\":\"new\"}");
    var joined = r.sent().getFirst();
    assertThat(joined.payload().toString()).isEqualTo("[\"old\",\"new\"]");
    assertThat(joined.sources()).extracting(s -> s.id()).containsExactly("old", "new");
    assertThat(joined.id()).isEqualTo("old"); // the base is the earliest part
  }

  @Test
  void keyModeJoinsInArrivalOrderWhenTheOfferedMessageIsNewerThanItsMate() throws Exception {
    var c = new Join.Config("key", 2, "payload.k", "string", "+", null, "payload.v", null, 5, null);
    var r = runWithNewerOffered(c, "{\"k\":\"a\",\"v\":\"old\"}", "{\"k\":\"a\",\"v\":\"new\"}");
    var joined = r.sent().getFirst();
    assertThat(joined.payload().asString()).isEqualTo("old+new");
    assertThat(joined.sources()).extracting(s -> s.id()).containsExactly("old", "new");
    assertThat(joined.id()).isEqualTo("old");
  }

  @Test
  void equalArrivalTimesAreOrderedByArrivalSeq() throws Exception {
    var c = new Join.Config("count", 3, null, "array", null, null, "payload.v", null, 0, null);
    Instant t = Instant.now().minusSeconds(10);
    var host = new TestHost<>(c);
    var b = stamped(TestMessage.of("{\"v\":\"b\"}").withId("b"), t, 2);
    var c3 = stamped(TestMessage.of("{\"v\":\"c\"}").withId("c"), t, 3);
    host.inbox.add(c3);
    host.inbox.add(b);
    host.arrivals.put("b", t);
    host.arrivals.put("c", t);
    host.seqs.put("b", 2L);
    host.seqs.put("c", 3L);
    var a = stamped(TestMessage.of("{\"v\":\"a\"}").withId("a"), t, 1);
    var out = node.onMessage(a, host).emissions().getFirst().message();
    assertThat(out.payload().toString()).isEqualTo("[\"a\",\"b\",\"c\"]");
  }

  @Test
  void withoutArrivedAtTheOfferedMessageComesFirstThenTheOthersInInboxOrder() throws Exception {
    var c = new Join.Config("count", 2, null, "array", null, null, "payload.v", null, 0, null);
    var r =
        run(
            c,
            arrived(
                List.of(TestMessage.of("{\"v\":1}"), TestMessage.of("{\"v\":2}")), Duration.ZERO));
    assertThat(r.sent().getFirst().payload().toString()).isEqualTo("[1,2]");
  }

  /** A TestHost whose inbox() calls are counted. */
  static final class CountingHost extends TestHost<Join.Config> {
    int inboxCalls;

    CountingHost(Join.Config c) {
      super(c);
    }

    @Override
    public List<com.modcron.node.WaitingMessage> inbox() {
      inboxCalls++;
      return super.inbox();
    }
  }

  @Test
  void aHandedBackIncompleteGroupIsRecalledAtTheGroupsOwnDeadline() throws Exception {
    // count mode: the oldest part waited 20 s of a 30 s limit
    var c = new Join.Config("count", 3, null, "array", null, null, null, null, 30, null);
    var host = new TestHost<>(c);
    Instant now = host.now();
    host.inbox.add(TestMessage.of("1").withId("old"));
    host.arrivals.put("old", now.minusSeconds(20));
    var out = node.onMessage(TestMessage.of("2").withId("new"), host);
    assertThat(out.emissions()).isEmpty();
    assertThat(out.notYet().getFirst().recallAfter().toSeconds()).isBetween(9L, 11L);
    // key mode: another group's older part does not matter, only this group's
    var k = new Join.Config("key", 2, "payload.k", "array", null, null, null, null, 30, null);
    var kh = new TestHost<>(k);
    kh.inbox.add(TestMessage.of("{\"k\":\"x\"}").withId("x0"));
    kh.arrivals.put("x0", now.minusSeconds(25));
    kh.inbox.add(TestMessage.of("{\"k\":\"y\"}").withId("y0"));
    kh.arrivals.put("y0", now.minusSeconds(5));
    var y = node.onMessage(TestMessage.of("{\"k\":\"z\"}").withId("z0"), kh);
    assertThat(y.notYet().getFirst().recallAfter().toSeconds()).isBetween(29L, 31L);
    // time limit 0: wait for ever
    var forever = new Join.Config("key", 2, "payload.k", "array", null, null, null, null, 0, null);
    var f = node.onMessage(TestMessage.of("{\"k\":\"z\"}").withId("z1"), new TestHost<>(forever));
    assertThat(f.notYet().getFirst().recallAfter()).isNull();
  }

  @Test
  void aGroupTimesOutWhenItsRecallFiresWithNothingElseArriving() throws Exception {
    var c = new Join.Config("count", 3, null, "array", null, null, null, null, 30, null);
    var host = new TestHost<>(c);
    host.inbox.add(TestMessage.of("2").withId("b"));
    host.arrivals.put("b", host.now().minusSeconds(40));
    // the recalled message is offered alone; the group is joined from what came
    var out = node.onMessage(TestMessage.of("1").withId("a"), host);
    assertThat(out.emissions()).hasSize(1);
    assertThat(out.emissions().getFirst().message().tags()).contains("join-incomplete");
    assertThat(host.inbox).isEmpty();
  }

  @Test
  void aCompletedKeyGroupAtTheTailOf4000IsJoinedOnTheArrivalThatCompletesItScanningOnce()
      throws Exception {
    var c =
        new Join.Config("key", 2, "payload.k", "array", null, null, "payload.v", null, 60, null);
    var host = new CountingHost(c);
    for (int i = 0; i < 4000; i++) {
      host.inbox.add(TestMessage.of("{\"k\":\"g" + i + "\",\"v\":" + i + "}").withId("m" + i));
    }
    var older = Instant.now().minusSeconds(5);
    host.inbox.removeLast();
    host.inbox.add(
        stamped(TestMessage.of("{\"k\":\"g3999\",\"v\":3999}").withId("m3999"), older, 4000));
    host.arrivals.put("m3999", older);
    var last =
        stamped(TestMessage.of("{\"k\":\"g3999\",\"v\":-1}").withId("last"), Instant.now(), 9999);
    var out = node.onMessage(last, host);
    assertThat(out.emissions()).hasSize(1);
    assertThat(out.emissions().getFirst().message().payload().toString()).isEqualTo("[3999,-1]");
    assertThat(host.inbox).hasSize(3999);
    assertThat(host.inboxCalls).isEqualTo(1); // the inbox is read once; the key path parsed once
  }

  @Test
  void keyModeGroupsMessagesWithTheSameKey() throws Exception {
    var c = new Join.Config("key", 2, "payload.k", "array", null, null, "payload.v", null, 5, null);
    var all =
        arrived(
            List.of(
                TestMessage.of("{\"k\":\"a\",\"v\":1}"),
                TestMessage.of("{\"k\":\"b\",\"v\":10}"),
                TestMessage.of("{\"k\":\"a\",\"v\":2}"),
                TestMessage.of("{\"k\":\"b\",\"v\":20}")),
            Duration.ZERO);
    var r = run(c, all);
    assertThat(r.sent().getFirst().payload().toString()).isEqualTo("[1,2]");
    assertThat(r.host.inbox).hasSize(2); // the b messages wait for their own turn
    assertThatThrownBy(() -> run(c, arrived(List.of(TestMessage.of("{}")), Duration.ZERO)))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("no key");
  }

  @Test
  void validatesAndRunsInAPreview() {
    var draft = TestHost.draft(false, false, Set.of());
    assertThat(node.validate(split(30, null), draft)).isEmpty();
    assertThat(node.validate(split(0, null), draft)).isEmpty();
    assertThat(
            node.validate(
                new Join.Config(
                    "key", 2, "history[-1]", "object", null, null, "bad path", "tags", 5, "x"),
                draft))
        .hasSize(5);
    SimulationResult r =
        NodeTester.run(
            Join.class, "{\"mode\":\"count\",\"count\":2,\"timeoutSeconds\":0}", "{\"a\":1}");
    assertThat(r.error()).isNull();
  }
}
