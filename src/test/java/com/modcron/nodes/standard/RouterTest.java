// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Outputs;
import com.modcron.node.Problem;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class RouterTest {
  static final JsonMapper J = JsonMapper.builder().build();
  final Router node = new Router();

  Router.Rule rule(String path, String op, String value, String output) {
    return new Router.Rule(path, op, value == null ? null : J.readTree(value), output);
  }

  List<String> outs(Router.Config c, TestMessage m) throws Exception {
    Outputs o = node.onMessage(m, new TestHost<>(c));
    return o.emissions().stream().map(Outputs.Emission::output).toList();
  }

  @Test
  void firstMatchWins() throws Exception {
    var c =
        new Router.Config(
            List.of(
                rule("payload.type", "equals", "\"a\"", "A"),
                rule("payload.type", "equals", "\"a\"", "B")),
            "first",
            true);
    assertThat(outs(c, TestMessage.of("{\"type\":\"a\"}"))).containsExactly("A");
  }

  @Test
  void allMatchesSendOneCopyPerOutput() throws Exception {
    var c =
        new Router.Config(
            List.of(
                rule("payload.n", "greater", "5", "big"),
                rule("payload.n", "greater", "7", "big"),
                rule("payload.n", "less", "100", "small")),
            "all",
            true);
    assertThat(outs(c, TestMessage.of("{\"n\":10}"))).containsExactly("big", "small");
  }

  @Test
  void otherwiseOrDrop() throws Exception {
    var rules = List.of(rule("payload.type", "equals", "\"a\"", "A"));
    assertThat(outs(new Router.Config(rules, "first", true), TestMessage.of("{\"type\":\"z\"}")))
        .containsExactly("otherwise");
    assertThat(outs(new Router.Config(rules, "first", false), TestMessage.of("{}"))).isEmpty();
  }

  @Test
  void operators() throws Exception {
    var m =
        TestMessage.of("{\"s\":\"hello world\",\"n\":3,\"list\":[1,\"x\"],\"nil\":null}")
            .withTags(Set.of("vip"));
    assertThat(Router.matches(rule("payload.n", "equals", "3.0", "o"), m)).isTrue();
    assertThat(Router.matches(rule("payload.n", "not equals", "4", "o"), m)).isTrue();
    assertThat(Router.matches(rule("payload.missing", "not equals", "4", "o"), m)).isTrue();
    assertThat(Router.matches(rule("payload.s", "contains", "\"world\"", "o"), m)).isTrue();
    assertThat(Router.matches(rule("payload.list", "contains", "\"x\"", "o"), m)).isTrue();
    assertThat(Router.matches(rule("payload.s", "exists", null, "o"), m)).isTrue();
    assertThat(Router.matches(rule("payload.nil", "exists", null, "o"), m)).isFalse();
    assertThat(Router.matches(rule("payload.nope", "exists", null, "o"), m)).isFalse();
    assertThat(Router.matches(rule("payload.s", "greater", "5", "o"), m)).isFalse();
    assertThat(Router.matches(rule("payload.s", "less", "5", "o"), m)).isFalse();
    assertThat(Router.matches(rule("payload.s", "less", "\"z\"", "o"), m)).isTrue();
    assertThat(Router.matches(rule(null, "has tag", "\"vip\"", "o"), m)).isTrue();
    assertThat(Router.matches(rule(null, "has tag", "\"no\"", "o"), m)).isFalse();
  }

  /** A failed read is never taken for "no match" or reworded: its own words go on to the error. */
  @Test
  void aFailedReadKeepsItsOwnWords() {
    String path = "payload..x";
    String words =
        org.assertj.core.api.Assertions.catchThrowableOfType(
                IllegalArgumentException.class, () -> com.modcron.node.Path.parse(path))
            .getMessage();
    var c = new Router.Config(List.of(rule(path, "equals", "1", "A")), "first", true);
    assertThat(
            org.assertj.core.api.Assertions.catchThrowableOfType(
                com.modcron.node.NodeError.class, () -> outs(c, TestMessage.of("{}"))))
        .hasMessage("The path '" + path + "' in a rule: " + words);
  }

  @Test
  void outputsFollowTheConfig() {
    var c =
        new Router.Config(
            List.of(
                rule("payload.a", "exists", null, "x"),
                rule("payload.b", "exists", null, "y"),
                rule("payload.c", "exists", null, "x")),
            "first",
            null);
    assertThat(node.outputs(c)).containsExactly("x", "y", "otherwise");
    assertThat(node.outputs(new Router.Config(List.of(), null, false)))
        .containsExactly("otherwise");
  }

  @Test
  void validates() {
    var c =
        new Router.Config(
            List.of(
                rule("bad path", "equals", "1", "x"),
                rule("payload.a", "sorta", "1", "x"),
                rule("payload.a", "equals", "1", ""),
                rule(null, "has tag", "1", "t")),
            "first",
            true);
    assertThat(node.validate(c, null)).extracting(Problem::message).hasSize(4);
  }
}
