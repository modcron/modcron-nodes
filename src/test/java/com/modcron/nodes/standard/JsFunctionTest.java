// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Context;
import com.modcron.node.Hop;
import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

class JsFunctionTest {
  final JsFunction node = new JsFunction();

  JsFunction.Config cfg(String code) {
    return new JsFunction.Config(code, null, null, JsTestLimits.GENEROUS_MILLIS);
  }

  Outputs run(String code, TestMessage m, TestHost<JsFunction.Config> host) throws Exception {
    return node.onMessage(m, host);
  }

  Outputs run(String code, String payload) throws Exception {
    return run(code, TestMessage.of(payload), new TestHost<>(cfg(code)));
  }

  @Test
  void changesThePayload() throws Exception {
    Outputs o =
        run(
            "message.payload.n = message.payload.n * 2; message.tags.push('js'); message.priority ="
                + " 1; return message;",
            "{\"n\":21}");
    var m = o.emissions().getFirst().message();
    assertThat(o.emissions().getFirst().output()).isEqualTo("out");
    assertThat(m.payload().get("n").asInt()).isEqualTo(42);
    assertThat(m.tags()).contains("js");
    assertThat(m.priority()).isEqualTo(1);
  }

  static final com.modcron.node.ErrorRecord ERROR =
      new com.modcron.node.ErrorRecord(
          "n7", "Fetch customer", "HTTP 503", false, Instant.parse("2026-12-02T10:15:30Z"));

  @Test
  void showsTheErrorRecordOfAMessageThatLeftByAnErrorOutput() throws Exception {
    var m = TestMessage.of("{}").withError(ERROR);
    String code =
        "return {payload: {what: message.error.what, node: message.error.nodeName,"
            + " id: message.error.nodeId, crash: message.error.crash, at: message.error.at,"
            + " path: message.valueAt('error.what')}};";
    var out = run(code, m, new TestHost<>(cfg(code))).emissions().getFirst().message().payload();
    assertThat(out.get("what").asString()).isEqualTo("HTTP 503");
    assertThat(out.get("node").asString()).isEqualTo("Fetch customer");
    assertThat(out.get("id").asString()).isEqualTo("n7");
    assertThat(out.get("crash").asBoolean()).isFalse();
    assertThat(out.get("at").asString()).isEqualTo("2026-12-02T10:15:30Z");
    assertThat(out.get("path").asString()).isEqualTo("HTTP 503");
  }

  @Test
  void errorIsNullWithoutAnErrorRecord() throws Exception {
    var out = run("return {payload: {e: message.error}};", "{}");
    assertThat(out.emissions().getFirst().message().payload().get("e").isNull()).isTrue();
  }

  @Test
  void theErrorRecordIsReadOnlyAndNeverTakenFromTheResult() throws Exception {
    var m = TestMessage.of("{\"n\":1}").withError(ERROR);
    String code =
        "message.error.what = 'changed'; message.error.nodeName = 'x';"
            + " message.payload.frozen = Object.isFrozen(message.error); return message;";
    var out = run(code, m, new TestHost<>(cfg(code))).emissions().getFirst().message();
    assertThat(out.payload().get("frozen").asBoolean()).isTrue();
    assertThat(out.error()).isEqualTo(ERROR);

    // Replacing the whole property, or adding one where there was none, changes nothing either.
    String replace = "message.error = {what: 'forged', nodeName: 'x'}; return message;";
    var replaced = run(replace, m, new TestHost<>(cfg(replace)));
    assertThat(replaced.emissions().getFirst().message().error()).isEqualTo(ERROR);
    String forge = "message.error = {what: 'forged'}; return message;";
    assertThat(run(forge, "{}").emissions().getFirst().message().error()).isNull();

    // In strict mode the write is an error in the script.
    String strict = "'use strict'; message.error.what = 'changed'; return message;";
    assertThatThrownBy(() -> run(strict, m, new TestHost<>(cfg(strict))))
        .isInstanceOf(NodeError.class);
  }

  @Test
  void nullEmitsNothing() throws Exception {
    assertThat(run("return null;", "{}").emissions()).isEmpty();
    assertThat(run("var x = 1;", "{}").emissions()).isEmpty();
  }

  @Test
  void pairsGoToNamedOutputs() throws Exception {
    var config =
        new JsFunction.Config(
            "var a = {payload: 'A'}; var b = {payload: 'B'}; return [['one', a], ['two', b]];",
            null,
            List.of("one", "two"),
            JsTestLimits.GENEROUS_MILLIS);
    Outputs o = node.onMessage(TestMessage.of("{}"), new TestHost<>(config));
    assertThat(o.emissions()).extracting(Outputs.Emission::output).containsExactly("one", "two");
    assertThat(o.emissions().get(1).message().payload().asString()).isEqualTo("B");
    assertThat(node.outputs(config)).containsExactly("one", "two");
    var bad =
        new JsFunction.Config(
            "return [['nope', message]];", null, List.of("one"), JsTestLimits.GENEROUS_MILLIS);
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(bad)))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("nope");
  }

  @Test
  void aThousandPairsToTwoOutputsAreSentOnAsTheFlowBehindHasRoomInTheOrderReturned()
      throws Exception {
    var config =
        new JsFunction.Config(
            "var r = []; for (var i = 0; i < 1000; i++) {"
                + " r.push([i % 3 == 0 ? 'two' : 'one', {payload: i}]); } return r;",
            null,
            List.of("one", "two"),
            JsTestLimits.GENEROUS_MILLIS);
    Outputs o = node.onMessage(TestMessage.of("{}"), new TestHost<>(config));
    assertThat(o.isAsRoomAllows()).isTrue();
    assertThat(o.emissions()).hasSize(1000);
    for (int i = 0; i < 1000; i++) {
      assertThat(o.emissions().get(i).output()).isEqualTo(i % 3 == 0 ? "two" : "one");
      assertThat(o.emissions().get(i).message().payload().asInt()).isEqualTo(i);
    }
  }

  @Test
  void aSingleReturnedMessageAndAnEmptyArrayAreNotSentOnAsTheFlowBehindHasRoom()
      throws Exception {
    Outputs one = run("return message;", "{}");
    assertThat(one.isAsRoomAllows()).isFalse();
    assertThat(one.emissions()).hasSize(1);
    Outputs none = run("return [null];", "{}");
    assertThat(none.isAsRoomAllows()).isFalse();
    assertThat(none.emissions()).isEmpty();
  }

  @Test
  void seesHistoryAndLogs() throws Exception {
    var hop =
        new Hop(
            "n0",
            "Fetch",
            "http-request",
            "out",
            Instant.now(),
            TestMessage.JSON.readTree("{\"x\":5}"),
            Set.of(),
            5,
            Map.of());
    var m = TestMessage.of("{}").withHistory(List.of(hop));
    String code =
        "log.info('hi'); message.payload = {a: message.previous(1).payload.x, b:"
            + " message.previousByName('Fetch').nodeTypeId, c:"
            + " message.previousByType('http-request').payload.x, d: message.previous(9), e:"
            + " message.valueAt('payload.zz')}; return message;";
    var host = new TestHost<>(cfg(code));
    var p = node.onMessage(m, host).emissions().getFirst().message().payload();
    assertThat(p.toString())
        .isEqualTo("{\"a\":5,\"b\":\"http-request\",\"c\":5,\"d\":null,\"e\":null}");
    assertThat(host.logLines).containsExactly("info: hi");
  }

  @Test
  void usesNodeAndFlowContext() throws Exception {
    String code =
        "var n = context.node.update('count', function(v){ return (v || 0) + 1; });"
            + " context.flow.set('last', {n: n}); message.payload = {n: n, keys:"
            + " context.flow.keys(), got: context.flow.get('last')}; return message;";
    var host = new TestHost<>(cfg(code));
    node.onMessage(TestMessage.of("{}"), host);
    var p = node.onMessage(TestMessage.of("{}"), host).emissions().getFirst().message().payload();
    assertThat(p.get("n").asInt()).isEqualTo(2);
    assertThat(p.get("got").get("n").asInt()).isEqualTo(2);
    assertThat(host.contexts.get(Context.Level.NODE).get("count").asInt()).isEqualTo(2);
    assertThat(host.contexts.get(Context.Level.FLOW)).containsKey("last");
  }

  @Test
  void errorsGoToTheErrorOutput() {
    assertThatThrownBy(() -> run("throw new Error('boom');", "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("boom");
    // the plain name "Error" is left out; every other name stays
    assertThatThrownBy(() -> run("throw new Error('Order 1042 has no customer');", "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessage("The script failed: Order 1042 has no customer");
    assertThatThrownBy(() -> run("throw new TypeError('Order 1042 has no customer');", "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessage("The script failed: TypeError: Order 1042 has no customer");
    assertThatThrownBy(() -> run("throw new Error();", "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessage("The script failed.");
    assertThatThrownBy(() -> run("throw new RangeError('too far');", "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessage("The script failed: RangeError: too far");
    assertThatThrownBy(() -> run("return 5;", "{}")).isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> run("return {foo: 1};", "{}")).isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> run("return [[1]];", "{}")).isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> run("var = ;", "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("Syntax");
  }

  @Test
  void hasNoHostAccess() {
    assertThatThrownBy(() ->
            run("return {payload: Java.type('java.lang.System').getProperty('user.home')};", "{}"))
        .isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> run("return {payload: require('fs').readdirSync('/')};", "{}"))
        .isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> run("return {payload: new java.io.File('/').list()};", "{}"))
        .isInstanceOf(NodeError.class);
  }

  @Test
  void timeLimitStopsARunawayScript() {
    // The script never ends, so only the limit can stop it: load changes how long that takes,
    // not whether it happens, and the test does not time it.
    var config = new JsFunction.Config("while(true){}", null, null, JsTestLimits.RUNAWAY_MILLIS);
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(config)))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("time limit");
    // The node still works afterwards.
    assertThat(node.outputs(config)).containsExactly("out");
  }

  @Test
  void validatesSyntaxAndOutputNames() {
    assertThat(node.validate(cfg("return message;"), null)).isEmpty();
    var p = node.validate(cfg("var = 1;"), null);
    assertThat(p).hasSize(1);
    assertThat(p.getFirst().field()).isEqualTo("code");
    assertThat(
            node.validate(
                new JsFunction.Config(
                    "return message;",
                    null,
                    List.of("ok", "error", "has space"),
                    JsTestLimits.GENEROUS_MILLIS),
                null))
        .hasSize(2);
    assertThat(node.validate(cfg(""), null)).hasSize(1);
  }

  @Test
  void isNotSimulateSafe() {
    assertThat(JsFunction.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe())
        .isFalse();
  }

  @Test
  void validationNeverRunsTheCode() {
    // Breaks out of the function wrapper and loops: must be refused without running.
    var p = node.validate(cfg("}); while(true){} (function(){"), null);
    assertThat(p).hasSize(1);
    assertThat(p.getFirst().field()).isEqualTo("code");
    var q = node.validate(cfg("})(); while(true){} (function(){"), null);
    assertThat(q).hasSize(1);
    assertThat(node.validate(cfg("while(true){}"), null)).isEmpty();
  }

  private static com.modcron.node.Message withPayload(String json) throws Exception {
    return TestMessage.of(json);
  }

  @Test
  void numbersTheScriptDoesNotChangeComeOutExact() throws Exception {
    String code = "message.payload.n = (message.payload.n || 0) + 1; return message;";
    var host = new TestHost<>(cfg(code));
    var out =
        node.onMessage(
                withPayload("{\"big\":9007199254740993,\"id\":1234567890123456789,\"dec\":1.10}"),
                host)
            .emissions()
            .getFirst()
            .message()
            .payload();
    assertThat(out.get("big").toString()).isEqualTo("9007199254740993");
    assertThat(out.get("id").toString()).isEqualTo("1234567890123456789");
    assertThat(out.get("dec").doubleValue()).isEqualTo(1.1);
    assertThat(out.get("n").asInt()).isEqualTo(1);
    assertThat(host.logLines).isEmpty();
  }

  @Test
  void decimalsKeepTheScaleTheInputNodeHad() throws Exception {
    // Jackson reads 1.10 as a double by default (scale gone before the node sees it). A message
    // whose payload carries a BigDecimal keeps its scale: the input's own node is put back.
    var payload = TestMessage.JSON.createObjectNode();
    payload.put("dec", new java.math.BigDecimal("1.10"));
    payload.put("long", new java.math.BigDecimal("0.1000000000000000055511151231257827"));
    var m = TestMessage.of("{}").withPayload(payload);
    var out =
        node.onMessage(m, new TestHost<>(cfg("return message;")))
            .emissions()
            .getFirst()
            .message()
            .payload();
    assertThat(out.get("dec").decimalValue().toPlainString()).isEqualTo("1.10");
    assertThat(out.get("long").decimalValue().toPlainString())
        .isEqualTo("0.1000000000000000055511151231257827");
  }

  @Test
  void bigNumbersNestedInArraysAndObjectsComeOutExact() throws Exception {
    String code = "message.payload.list[1].x = 'changed'; return message;";
    var out =
        run(
                code,
                "{\"list\":[1234567890123456789,{\"x\":1,\"ids\":[9007199254740993,"
                    + "18446744073709551617]}],\"o\":{\"p\":{\"q\":9223372036854775807}}}")
            .emissions()
            .getFirst()
            .message()
            .payload();
    assertThat(out.toString())
        .isEqualTo(
            "{\"list\":[1234567890123456789,{\"x\":\"changed\",\"ids\":[9007199254740993,"
                + "18446744073709551617]}],\"o\":{\"p\":{\"q\":9223372036854775807}}}");
  }

  @Test
  void changingABigIdWarnsOncePerMessage() throws Exception {
    String code =
        "message.payload.id = message.payload.id + 1000000; message.payload.k ="
            + " message.payload.k + 1000000; return message;";
    var host = new TestHost<>(cfg(code));
    var out =
        node.onMessage(
                withPayload("{\"id\":1234567890123456789,\"k\":9007199254740993,\"s\":1}"), host)
            .emissions()
            .getFirst()
            .message()
            .payload();
    assertThat(out.get("id").doubleValue()).isEqualTo(1234567890123456789.0 + 1000000);
    assertThat(host.logLines)
        .containsExactly(
            "warn: A whole number above 2^53 at payload.id was changed by the script and may have"
                + " lost precision; carry such ids as text");
  }

  @Test
  void changingASafeIntegerOrReplacingABigIdByTextDoesNotWarn() throws Exception {
    String code =
        "message.payload.s = message.payload.s + 1; message.payload.id = String(1); return"
            + " message;";
    var host = new TestHost<>(cfg(code));
    node.onMessage(withPayload("{\"id\":1234567890123456789,\"s\":1}"), host);
    assertThat(host.logLines).isEmpty();
  }

  @Test
  void aMovedValueKeepsItsRounding() throws Exception {
    // Values are matched by place, not tracked: b gets a's rounded double, a stays exact.
    var out =
        run(
                "message.payload.b = message.payload.a; return message;",
                "{\"a\":1234567890123456789,\"b\":1}")
            .emissions()
            .getFirst()
            .message()
            .payload();
    assertThat(out.get("a").toString()).isEqualTo("1234567890123456789");
    assertThat(out.get("b").toString()).isEqualTo("1234567890123456800");
  }

  /**
   * Restoring numbers after a script mapped or filtered 1 MB of rows allocates little: before,
   * a projection string was built for every element (33 MiB for a map, 52 MiB for a filter).
   */
  @Test
  void restoringAMappedOrFilteredMegabyteOfRowsAllocatesLittle() throws Exception {
    var json = tools.jackson.databind.json.JsonMapper.builder().build();
    StringBuilder b = new StringBuilder("[");
    for (int i = 0; b.length() < 1_000_000; i++) {
      if (i > 0) b.append(',');
      b.append("{\"id\":").append(i).append(",\"name\":\"item-").append(i)
          .append("\",\"value\":").append(i * 7919 % 1000)
          .append(",\"tags\":[\"a\",\"b\"],\"note\":\"").append("x".repeat(20)).append("\"}");
    }
    String rows = b.append("]").toString();
    var mx = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
    assertThat(Thread.currentThread().isVirtual()).isFalse();
    var host = new TestHost<>(cfg("return message;"));
    for (String kind : List.of("map", "filter")) {
      long best = Long.MAX_VALUE;
      for (int k = 0; k < 3; k++) {
        JsonNode in = json.readTree(rows);
        var out = json.createArrayNode();
        for (JsonNode x : in) {
          if (kind.equals("map")) {
            var o = out.addObject();
            o.put("id", x.get("id").asDouble());
            o.put("v", x.get("value").asDouble() * 2);
          } else if (x.get("value").asInt() > 500) {
            out.add(json.readTree(x.toString()));
          }
        }
        long before = mx.getCurrentThreadAllocatedBytes();
        new JsFunction.Restorer(host.log()).restore(out, in);
        best = Math.min(best, mx.getCurrentThreadAllocatedBytes() - before);
      }
      assertThat(best).as(kind).isLessThan(8L * 1024 * 1024);
    }
  }

  @Test
  void projectionsCompareNumbersByTheirDoubleValueAndNothingElse() {
    var json = tools.jackson.databind.json.JsonMapper.builder().build();
    var a = json.readTree("{\"id\":1,\"v\":[1.5,\"x\",true,null]}");
    var same = json.readTree("{\"id\":1.0,\"v\":[1.50,\"x\",true,null]}");
    assertThat(JsFunction.Restorer.projectionHash(a))
        .isEqualTo(JsFunction.Restorer.projectionHash(same));
    assertThat(JsFunction.Restorer.sameProjection(a, same)).isTrue();
    for (String other :
        List.of(
            "{\"v\":[1.5,\"x\",true,null],\"id\":1}",
            "{\"id\":2,\"v\":[1.5,\"x\",true,null]}",
            "{\"id\":1,\"v\":[1.5,\"y\",true,null]}",
            "{\"id\":\"1\",\"v\":[1.5,\"x\",true,null]}",
            "{\"id\":1,\"v\":[1.5,\"x\",true]}",
            "{\"id\":-0.0,\"v\":[1.5,\"x\",true,null]}")) {
      assertThat(JsFunction.Restorer.sameProjection(a, json.readTree(other))).as(other).isFalse();
    }
    assertThat(JsFunction.Restorer.sameProjection(json.readTree("0.0"), json.readTree("-0.0")))
        .isFalse();
  }

  @Test
  void everyPairOfAMultiOutputResultIsRestored() throws Exception {
    var config =
        new JsFunction.Config(
            "var a = {payload: message.payload}; var b = {payload: {id: message.payload.id, n: 2}};"
                + " return [['one', a], ['two', b]];",
            null,
            List.of("one", "two"),
            JsTestLimits.GENEROUS_MILLIS);
    var host = new TestHost<>(config);
    Outputs o = node.onMessage(withPayload("{\"id\":1234567890123456789}"), host);
    assertThat(o.emissions().get(0).message().payload().get("id").toString())
        .isEqualTo("1234567890123456789");
    assertThat(o.emissions().get(1).message().payload().get("id").toString())
        .isEqualTo("1234567890123456789");
    assertThat(host.logLines).isEmpty();
  }

  @Test
  void handledMessagesLeaveNoWatchdogTaskQueued() throws Exception {
    var host = new TestHost<>(cfg("return message;"));
    node.start(host);
    for (int i = 0; i < 100; i++) {
      node.onMessage(TestMessage.of("{}"), host);
    }
    assertThat(JsFunction.watchdogQueued()).isZero(); // none for the time limit
    node.stop(host);
  }

  @Test
  void arraysAreOnlyRestoredByIndexWhenTheLengthIsUnchangedAndTheValueIsUnambiguous()
      throws Exception {
    // 2^53 + 1 and 2^53 have the same double value: a reorder must never swap them.
    String ids = "{\"ids\":[9007199254740993,9007199254740992,5]}";
    var sorted =
        run("message.payload.ids.sort(function(a, b) { return b - a; }); return message;", ids)
            .emissions()
            .getFirst()
            .message()
            .payload()
            .get("ids");
    // The script's order is kept; the two colliding values keep the script's (rounded) numbers.
    assertThat(sorted.get(0).doubleValue()).isEqualTo(9007199254740992.0);
    assertThat(sorted.get(1).doubleValue()).isEqualTo(9007199254740992.0);
    assertThat(sorted.get(2).asInt()).isEqualTo(5);

    // A unique big id in an array of the same length is still put back exactly.
    var kept =
        run("message.payload.ids[1] = 7; return message;", "{\"ids\":[1234567890123456789,2]}")
            .emissions()
            .getFirst()
            .message()
            .payload()
            .get("ids");
    assertThat(kept.get(0).toString()).isEqualTo("1234567890123456789");
    assertThat(kept.get(1).asInt()).isEqualTo(7);

    // A changed length (unshift, filter): nothing is restored by index.
    var shifted =
        run(
                "message.payload.ids.unshift(1234567890123456800); return message;",
                "{\"ids\":[1234567890123456789,2]}")
            .emissions()
            .getFirst()
            .message()
            .payload()
            .get("ids");
    assertThat(shifted.get(0).toString()).isEqualTo("1234567890123456800");
    assertThat(shifted.get(1).toString()).isEqualTo("1234567890123456800");
  }

  @Test
  void theJsonThatCrossesIntoAndOutOfAScriptIsCapped() throws Exception {
    String bigText = "x".repeat(JsFunction.MAX_JSON_CHARS);
    // Too large going in: the message never reaches the script.
    var in =
        TestMessage.of("{}").withPayload(TestMessage.JSON.createObjectNode().put("t", bigText));
    var host = new TestHost<>(cfg("return message;"));
    assertThatThrownBy(() -> node.onMessage(in, host))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("The message is")
        .hasMessageContaining("at most 16 million");
    // Too large coming out.
    String grow =
        "message.payload.t = 'x'.repeat(" + JsFunction.MAX_JSON_CHARS + "); return message;";
    var small = TestMessage.of("{}");
    assertThatThrownBy(() -> node.onMessage(small, new TestHost<>(cfg(grow))))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("The returned message is");
    // Just under the cap is fine.
    String fits = "message.payload.t = 'x'.repeat(1000000); return message;";
    assertThat(
            node.onMessage(small, new TestHost<>(cfg(fits)))
                .emissions()
                .getFirst()
                .message()
                .payload()
                .get("t")
                .asString()
                .length())
        .isEqualTo(1000000);
  }

  @Test
  void aContextValueOverTheCapIsAnErrorAndNothingIsStored() throws Exception {
    String code =
        "context.node.set('big', 'x'.repeat(" + JsFunction.MAX_JSON_CHARS + ")); return message;";
    var host = new TestHost<>(cfg(code));
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("The context value for big is")
        .hasMessageContaining("at most 16 million");
    assertThat(host.contexts.getOrDefault(Context.Level.NODE, Map.of())).doesNotContainKey("big");
    String ok = "context.node.set('ok', 'x'.repeat(1000)); return message;";
    node.onMessage(TestMessage.of("{}"), new TestHost<>(cfg(ok)));
  }

  @Test
  void theDescriptionAndTheCodeHelpSayWhatTheScriptMemoryCheckDoes() throws Exception {
    String description = JsFunction.class.getAnnotation(com.modcron.node.NodeType.class).description();
    assertThat(description)
        .contains("- Memory: while a script runs, the server's memory is checked every few milliseconds.")
        .contains("more than 87% still in use after the server has freed what it can; 85% on a server"
            + " that uses G1")
        .contains("the scripts running then that took a fifth of the server's memory or more since they"
            + " started are stopped, whatever their time limit")
        .contains("A script that runs while something else fills the memory is not stopped.")
        .contains("A script that keeps growing ends in words, not in a stopped server, except in the four"
            + " cases below.")
        .contains("The fourth is texts and ordinary objects, which are not asked for before they are made:"
            + " a script that makes a great many of them very quickly can stop the server before the node"
            + " can step in.")
        .contains("A stopped script normally lets go of its memory within a few milliseconds. Until it"
            + " has, the scripts that were already running are not stopped on its account; after 200"
            + " milliseconds they are judged again.")
        .contains("Four cases are not caught. One is one very large text made in one step")
        .doesNotContain("which the server is not asked about")
        .contains("The block stays held until the script returns, whether the script keeps it or not.")
        .contains("script may hold at most `Big arrays and buffers (MB)` (8 MB unless set) in such blocks at once, per worker")
        .contains("The second is a script that keeps growing while other work already holds 60% or more"
            + " of the memory: the server can run out of memory before the script has taken a fifth of"
            + " it, and then exits.")
        .contains("The third is several scripts that keep growing at the same time on a small server, at"
            + " a raised time limit: now and then the server runs out of memory before they are stopped,"
            + " and then exits.")
        .contains("- Big arrays and buffers: when an array grows by a step to a new copy of about 0.5 MB or more")
        .contains("or a script makes a typed array or ArrayBuffer of about 0.5 MB or more (`transfer` to a"
            + " larger length too), the node's working memory is asked first (the size is 1 MB on a server started with 4 GB or more of memory).")
        .contains("less while other scripts run at the same time")
        .doesNotContain("keeps pushing plain numbers onto one array")
        .contains(
            "A server that runs out of memory exits, stopping every flow, and starts again only if"
                + " something restarts it (systemd, Docker)")
        .contains("Keep waiting messages on disk")
        .contains("previousByName(name)` (the most recent hop through a node with that name)")
        .contains(
            "a message too big for the server's working memory goes to the error output in"
                + " words.")
        .doesNotContain("no memory limit")
        .doesNotContain("not in memory");
    var code = JsFunction.Config.class.getRecordComponents()[0];
    assertThat(code.getAnnotation(com.modcron.node.Field.class).help())
        .contains("A script is stopped at its time limit, or when the server's memory runs short while it runs.")
        .doesNotContain("not in memory");
  }

  @Test
  void draftChecksReuseOneEngineWhileNoNodeRuns() {
    // No timing: every engine build starts its own watchdog thread, so the live watchdog threads
    // show which engine served a check.
    JsFunction.closeIdleEngine();
    node.validate(cfg("return message;"), null); // builds the engine, which then lingers
    var built = watchdogThreadSet();
    assertThat(built).hasSize(1);
    for (int i = 0; i < 20; i++) {
      node.validate(cfg("return message;"), null);
    }
    assertThat(watchdogThreadSet())
        .as("20 more checks reuse the lingering engine")
        .isEqualTo(built);
    // The probe does see a build: after the engine is closed, a check starts a new watchdog.
    JsFunction.closeIdleEngine();
    node.validate(cfg("return message;"), null);
    assertThat(watchdogThreadSet()).anyMatch(t -> !built.contains(t));
    JsFunction.closeIdleEngine();
  }

  static java.util.Set<Thread> watchdogThreadSet() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(th -> th.getName().equals("modcron-js-watchdog") && th.isAlive())
        .collect(java.util.stream.Collectors.toSet());
  }

  private String ids(JsonNode list) {
    var b = new StringBuilder();
    list.forEach(r -> b.append(r.get("id")).append(' '));
    return b.toString().strip();
  }

  @Test
  void recordsInAnArrayKeepTheirOwnIdsWhenTheScriptSortsReversesOrFiltersThem() throws Exception {
    String input =
        "{\"list\":[{\"id\":1234567890123456789,\"k\":2},{\"id\":2234567890123456789,\"k\":1},"
            + "{\"id\":3234567890123456789,\"k\":3}]}";
    var sorted =
        run(
                "message.payload.list.sort(function(a, b) { return a.k - b.k; }); return message;",
                input)
            .emissions()
            .getFirst()
            .message()
            .payload()
            .get("list");
    assertThat(ids(sorted))
        .isEqualTo("2234567890123456789 1234567890123456789 3234567890123456789");
    var reversed =
        run("message.payload.list.reverse(); return message;", input)
            .emissions()
            .getFirst()
            .message()
            .payload()
            .get("list");
    assertThat(ids(reversed))
        .isEqualTo("3234567890123456789 2234567890123456789 1234567890123456789");
    var filtered =
        run(
                "message.payload.list = message.payload.list.filter(function(r) { return r.k > 1;"
                    + " }); return message;",
                input)
            .emissions()
            .getFirst()
            .message()
            .payload()
            .get("list");
    assertThat(ids(filtered)).isEqualTo("1234567890123456789 3234567890123456789");

    // Records whose ids have the same double value are told apart by their other fields.
    String twins =
        "{\"list\":[{\"id\":9007199254740993,\"k\":1},{\"id\":9007199254740992,\"k\":2}]}";
    var swapped =
        run("message.payload.list.reverse(); return message;", twins)
            .emissions()
            .getFirst()
            .message()
            .payload()
            .get("list");
    assertThat(ids(swapped)).isEqualTo("9007199254740992 9007199254740993");

    // A record the script edited keeps its ids too, when the array keeps its length.
    var edited =
        run("message.payload.list.forEach(function(r) { r.seen = true; }); return message;", input)
            .emissions()
            .getFirst()
            .message()
            .payload()
            .get("list");
    assertThat(ids(edited))
        .isEqualTo("1234567890123456789 2234567890123456789 3234567890123456789");
  }

  @Test
  void aLogLineIsPassedToTheEngineUncutSoItCanBlankSecretsBeforeItCuts() throws Exception {
    // 200,000 characters: past the engine's default line length, far below our own bound
    String code = "log.info('x'.repeat(200000)); log.warn('short'); return message;";
    var host = new TestHost<>(cfg(code));
    node.onMessage(TestMessage.of("{}"), host);
    assertThat(host.logLines).hasSize(2);
    assertThat(host.logLines.get(0)).hasSize("info: ".length() + 200000);
    assertThat(host.logLines.get(1)).isEqualTo("warn: short");
    // only a huge string is bounded, at 1 MB, to protect the heap
    String big = "log.info('y'.repeat(3000000)); return message;";
    var h2 = new TestHost<>(cfg(big));
    node.onMessage(TestMessage.of("{}"), h2);
    assertThat(h2.logLines.get(0)).hasSize("info: ".length() + JsFunction.MAX_LOG_INPUT_CHARS);
    String description =
        JsFunction.class.getAnnotation(com.modcron.node.NodeType.class).description();
    assertThat(description).contains("about 4 times its size in memory").doesNotContain("64 KB");
  }

  /** Runs the body with System.out and System.err captured; returns what was written to them. */
  static String capturingProcessStreams(ThrowingRunnable body) throws Exception {
    var captured = new java.io.ByteArrayOutputStream();
    java.io.PrintStream out = System.out;
    java.io.PrintStream err = System.err;
    var to = new java.io.PrintStream(captured, true, java.nio.charset.StandardCharsets.UTF_8);
    System.setOut(to);
    System.setErr(to);
    try {
      // A fresh engine, so it cannot have kept the streams it saw before the capture.
      JsFunction.closeIdleEngine();
      body.run();
    } finally {
      System.setOut(out);
      System.setErr(err);
    }
    return captured.toString(java.nio.charset.StandardCharsets.UTF_8);
  }

  interface ThrowingRunnable {
    void run() throws Exception;
  }

  /** A host whose log counts lines and keeps only the first few, for a script that floods it. */
  static final class CountingHost extends TestHost<JsFunction.Config> {
    final java.util.concurrent.atomic.AtomicLong lines =
        new java.util.concurrent.atomic.AtomicLong();

    CountingHost(JsFunction.Config config) {
      super(config);
    }

    @Override
    public com.modcron.node.Logger log() {
      return new com.modcron.node.Logger() {
        void keep(String level, String m) {
          if (lines.incrementAndGet() <= 3) {
            logLines.add(level + ": " + (m.length() < 300 ? m : String.valueOf(m.length())));
          }
        }

        public void debug(String m) {
          keep("debug", m);
        }

        public void info(String m) {
          keep("info", m);
        }

        public void warn(String m) {
          keep("warn", m);
        }

        public void error(String m, Throwable t) {
          keep("error", m);
        }
      };
    }
  }

  @Test
  void aScriptPrintingInALoopWritesNothingToTheServersOwnOutput() throws Exception {
    // Repro: 91 MB on stdout in 200 ms before the fix.
    String code = "var s='Z'.repeat(1000000); while(true){ print(s); }";
    var host =
        new CountingHost(new JsFunction.Config(code, null, null, JsTestLimits.RUNAWAY_WITH_WORK_MILLIS));
    String written =
        capturingProcessStreams(
            () -> {
              // warm the fresh engine, so the loop gets to print early
              var warm = new TestHost<>(cfg("print('warm'); return message;"));
              node.onMessage(TestMessage.of("{}"), warm);
              assertThat(warm.logLines).containsExactly("info: warm");
              assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), host))
                  .isInstanceOf(NodeError.class)
                  .hasMessageContaining("time limit");
            });
    assertThat(written).isEmpty();
    // the first line is passed whole (the engine cuts it); the rest is counted in one line
    assertThat(host.lines.get()).isEqualTo(2);
    assertThat(host.logLines).hasSize(2);
    assertThat(host.logLines.getFirst()).isEqualTo("info: 1000000");
    assertThat(host.logLines.getLast())
        .matches(
            "warn: …[0-9]+ more lines left out: a script writes at most 1,000 lines or 256 KB"
                + " to the log for each message");
  }

  @Test
  void aScriptWritesAtMostAThousandLinesPerMessageThenOneOutputCutLine() throws Exception {
    String code =
        "for (var i = 0; i < 5000; i++) { if (i % 2) { console.log('line', i); }"
            + " else { log.warn('w' + i); } } return message;";
    var host = new TestHost<>(cfg(code));
    node.onMessage(TestMessage.of("{}"), host);
    assertThat(host.logLines).hasSize(JsFunction.MAX_OUTPUT_LINES + 1);
    assertThat(host.logLines.get(999)).isEqualTo("info: line 999");
    assertThat(host.logLines.getLast()).isEqualTo("warn: " + JsFunction.outputCut(4000));
    // the budget is per message: the next message writes again
    var again = new TestHost<>(cfg("log.info('again'); return message;"));
    node.onMessage(TestMessage.of("{}"), again);
    assertThat(again.logLines).containsExactly("info: again");
  }

  @Test
  void aScriptWritesAtMost256KbPerMessage() throws Exception {
    String code =
        "var s = 'x'.repeat(100000); for (var i = 0; i < 10; i++) { print(s); } return message;";
    var host = new TestHost<>(cfg(code));
    node.onMessage(TestMessage.of("{}"), host);
    assertThat(host.logLines).hasSize(4); // 3 x 100,000 passes 262,144, the other 7 are cut
    assertThat(host.logLines.getLast()).isEqualTo("warn: " + JsFunction.outputCut(7));
  }

  @Test
  void theContextsStreamsGoToTheNodeLogLineByLine() throws Exception {
    var host = new TestHost<>(cfg("return message;"));
    var output = new JsFunction.ScriptOutput(host.log());
    var out = output.stream("info");
    var err = output.stream("warn");
    out.write("one\ntwo\r\nthr".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    err.write("é – ".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    err.write("ok\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    out.write("ee".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    output.close(); // a last line without a newline is written on close
    out.write("after close\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    assertThat(host.logLines)
        .containsExactly("info: one", "info: two", "warn: é – ok", "info: three");
  }

  @Test
  void aStreamLineWithoutANewlineStaysBounded() throws Exception {
    var host = new CountingHost(cfg("return message;"));
    var output = new JsFunction.ScriptOutput(host.log());
    var out = output.stream("info");
    byte[] chunk = new byte[1 << 20];
    java.util.Arrays.fill(chunk, (byte) 'z');
    for (int i = 0; i < 50; i++) {
      out.write(chunk);
    }
    output.close();
    assertThat(host.logLines)
        .containsExactly(
            "info: " + JsFunction.MAX_LOG_INPUT_CHARS, "warn: " + JsFunction.outputCut(1));
  }

  @Test
  void theScriptsOwnLogSharesTheBudget() throws Exception {
    String code = "var s = 'L'.repeat(1000000); while (true) { log.info(s); }";
    var host =
        new CountingHost(new JsFunction.Config(code, null, null, JsTestLimits.RUNAWAY_WITH_WORK_MILLIS));
    String written =
        capturingProcessStreams(
            () -> {
              node.onMessage(TestMessage.of("{}"), new TestHost<>(cfg("return message;")));
              assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), host))
                  .isInstanceOf(NodeError.class);
            });
    assertThat(written).isEmpty();
    assertThat(host.lines.get()).isEqualTo(2);
    assertThat(host.logLines.getLast()).startsWith("warn: …").contains("more lines left out");
  }

  @Test
  void aStreamLineAfterTheBudgetIsCountedAsLeftOut() throws Exception {
    var host = new TestHost<>(cfg("return message;"));
    var output = new JsFunction.ScriptOutput(host.log());
    for (int i = 0; i < JsFunction.MAX_OUTPUT_LINES; i++) {
      output.line("info", "x");
    }
    var err = output.stream("warn");
    err.write("a\nb\n\nc".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    output.line("error", "y");
    output.close();
    assertThat(host.logLines).hasSize(JsFunction.MAX_OUTPUT_LINES + 1);
    assertThat(host.logLines.getLast()).isEqualTo("warn: " + JsFunction.outputCut(4));
  }

  @Test
  void everyConsoleMethodWritesToTheNodeLog() throws Exception {
    String code =
        "console.trace('t'); console.dir({d: 1}); console.dirxml('x'); console.table([1, 2]);"
            + " console.assert(true, 'no'); console.assert(false, 'yes', 1); console.assert(0);"
            + " console.count(); console.count('c'); console.count(); console.countReset();"
            + " console.count(); console.group('g'); console.groupCollapsed('gc');"
            + " console.groupEnd(); console.time('t1'); console.timeLog('t1', 'mid');"
            + " console.timeEnd('t1'); console.timeEnd('none'); console.clear();"
            + " console.timeStamp(); console.profile(); console.profileEnd();"
            + " console.someday('new'); return message;";
    var host = new TestHost<>(cfg(code));
    String written = capturingProcessStreams(() -> node.onMessage(TestMessage.of("{}"), host));
    assertThat(written).isEmpty();
    assertThat(host.logLines.subList(0, 13))
        .containsExactly(
            "info: Trace: t",
            "info: {\"d\":1}",
            "info: x",
            "info: [1,2]",
            "error: Assertion failed: yes 1",
            "error: Assertion failed",
            "info: default: 1",
            "info: c: 1",
            "info: default: 2",
            "info: default: 1",
            "info: g",
            "info: gc",
            host.logLines.get(12));
    assertThat(host.logLines.get(12)).matches("info: t1: [0-9]+ ms mid");
    assertThat(host.logLines.get(13)).matches("info: t1: [0-9]+ ms");
    assertThat(host.logLines.get(14)).isEqualTo("info: new");
    assertThat(host.logLines).hasSize(15);
  }

  @Test
  void everyWayAScriptCanWriteGoesToTheNodeLogAndNeverToTheServersOutput() throws Exception {
    String code =
        "console.log('a', {b:1}); console.info('i', 2); console.debug('d', [1, 'x'], null);"
            + " console.warn('w', undefined); console.error('e', new Error('boom'));"
            + " print('p'); printErr('pe'); console.log(); return message;";
    var host = new TestHost<>(cfg(code));
    String written = capturingProcessStreams(() -> node.onMessage(TestMessage.of("{}"), host));
    assertThat(written).isEmpty();
    assertThat(host.logLines)
        .containsExactly(
            "info: a {\"b\":1}",
            "info: i 2",
            "debug: d [1,\"x\"] null",
            "warn: w undefined",
            "error: e Error: boom",
            "info: p",
            "error: pe",
            "info: ");
  }

  @Test
  void aForgedServerLogLineEndsUpOnlyInTheNodeLog() throws Exception {
    String forged =
        "\\n2026-12-03T20:30:00.000Z  INFO 257 --- [modcron] [main] c.m.server.AccessKeys : FORGED";
    String code =
        "print('" + forged + "'); console.error('" + forged + "'); return message;";
    var host = new TestHost<>(cfg(code));
    String written = capturingProcessStreams(() -> node.onMessage(TestMessage.of("{}"), host));
    assertThat(written).isEmpty();
    assertThat(host.logLines).hasSize(2);
    assertThat(host.logLines.get(0)).startsWith("info: \n2026-12-03T20:30:00").endsWith("FORGED");
    assertThat(host.logLines.get(1)).startsWith("error: \n2026-12-03T20:30:00");
  }

  @Test
  void theShellBuiltInsThatCouldWriteOrLoadAreGone() throws Exception {
    var out =
        run(
            "return {payload: {load: typeof load, lng: typeof loadWithNewGlobal,"
                + " quit: typeof quit, read: typeof read, readline: typeof readline,"
                + " print: typeof print}};",
            "{}")
            .emissions()
            .getFirst()
            .message()
            .payload();
    assertThat(out.get("load").asString()).isEqualTo("undefined");
    assertThat(out.get("lng").asString()).isEqualTo("undefined");
    assertThat(out.get("quit").asString()).isEqualTo("undefined");
    assertThat(out.get("read").asString()).isEqualTo("undefined");
    assertThat(out.get("readline").asString()).isEqualTo("undefined");
    assertThat(out.get("print").asString()).isEqualTo("function"); // the prelude's
  }

  static long watchdogThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(th -> th.getName().equals("modcron-js-watchdog") && th.isAlive())
        .count();
  }

  static void awaitNoWatchdog() throws Exception {
    for (int i = 0; i < 50 && watchdogThreads() > 0; i++) {
      Thread.sleep(100);
    }
  }

  @Test
  void aStoppedNodeLeavesNoWatchdogThreadWhateverTheLingerOfDraftChecks() throws Exception {
    JsFunction.closeIdleEngine();
    awaitNoWatchdog();
    assertThat(watchdogThreads()).isZero();
    var host = new TestHost<>(cfg("message.payload.n = 1; return message;"));
    var n = new JsFunction();
    n.validate(host.config(), null); // a draft check may linger...
    n.start(host);
    n.onMessage(TestMessage.of("{}"), host);
    n.stop(host); // ...but a stop closes the engine and its thread at once
    awaitNoWatchdog();
    assertThat(watchdogThreads()).isZero();
    assertThat(JsFunction.watchdogQueued()).isZero();
  }

  @Test
  void aHandlerThatEndsAfterTheNodeStoppedLeavesNoWatchdogThreadEither() throws Exception {
    JsFunction.closeIdleEngine();
    awaitNoWatchdog();
    var host = new TestHost<>(cfg("message.payload.n = 1; return message;"));
    var n = new JsFunction();
    n.start(host);
    n.stop(host);
    n.onMessage(
        TestMessage.of("{}"), host); // its own hold is the last, and it comes after the stop
    awaitNoWatchdog();
    assertThat(watchdogThreads()).isZero();
  }
}
