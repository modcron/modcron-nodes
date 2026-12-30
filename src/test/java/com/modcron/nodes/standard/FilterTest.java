// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.NodeError;
import java.util.Set;
import org.junit.jupiter.api.Test;

class FilterTest {
  final Filter node = new Filter();

  static Filter.Config config(String mode, Double amount, String unit, String key) {
    return new Filter.Config(mode, "payload.v", amount, unit, key);
  }

  /** True if the message passed. */
  boolean passes(TestHost<Filter.Config> host, String json) throws Exception {
    return !node.onMessage(TestMessage.of(json), host).emissions().isEmpty();
  }

  @Test
  void changesBlocksUnlessTheValueChanges() throws Exception {
    var host = new TestHost<>(config("changes", null, null, null));
    assertThat(passes(host, "{\"v\":1}")).isTrue();
    assertThat(passes(host, "{\"v\":1}")).isFalse();
    assertThat(passes(host, "{\"v\":1.0}")).isFalse();
    assertThat(passes(host, "{\"v\":2}")).isTrue();
    assertThat(passes(host, "{\"v\":\"2\"}")).isTrue();
    assertThat(passes(host, "{\"v\":{\"a\":[1]}}")).isTrue();
    assertThat(passes(host, "{\"v\":{\"a\":[1]}}")).isFalse();
    assertThat(passes(host, "{\"v\":{\"a\":[2]}}")).isTrue();
  }

  @Test
  void ignoreFirstOnlyRemembersTheFirstValue() throws Exception {
    var host = new TestHost<>(config("changes-ignore-first", null, null, null));
    assertThat(passes(host, "{\"v\":\"a\"}")).isFalse();
    assertThat(passes(host, "{\"v\":\"a\"}")).isFalse();
    assertThat(passes(host, "{\"v\":\"b\"}")).isTrue();
    assertThat(passes(host, "{\"v\":\"b\"}")).isFalse();
  }

  @Test
  void keepsALastValuePerKey() throws Exception {
    var host = new TestHost<>(config("changes", null, null, "payload.id"));
    assertThat(passes(host, "{\"id\":\"a\",\"v\":1}")).isTrue();
    assertThat(passes(host, "{\"id\":\"b\",\"v\":1}")).isTrue();
    assertThat(passes(host, "{\"id\":\"a\",\"v\":1}")).isFalse();
    assertThat(passes(host, "{\"id\":\"b\",\"v\":2}")).isTrue();
    assertThat(passes(host, "{\"id\":\"a\",\"v\":2}")).isTrue();
    assertThat(passes(host, "{\"id\":\"a\",\"v\":2}")).isFalse();
    // A number key and the same text key are different keys only by their JSON text.
    assertThat(passes(host, "{\"id\":7,\"v\":1}")).isTrue();
    assertThat(passes(host, "{\"id\":7,\"v\":1}")).isFalse();
  }

  @Test
  void moreThanAnAbsoluteAmountMeasuresFromTheLastPassedNumber() throws Exception {
    var host = new TestHost<>(config("more-than", 2.0, "absolute", null));
    assertThat(passes(host, "{\"v\":10}")).isTrue(); // first passes
    assertThat(passes(host, "{\"v\":11}")).isFalse();
    assertThat(passes(host, "{\"v\":12}")).isFalse(); // exactly 2 from 10: blocked
    assertThat(passes(host, "{\"v\":12.5}")).isTrue();
    assertThat(passes(host, "{\"v\":11}")).isFalse(); // 1.5 below 12.5
    assertThat(passes(host, "{\"v\":10}")).isTrue(); // 2.5 below
  }

  @Test
  void moreThanAPercentage() throws Exception {
    var host = new TestHost<>(config("more-than", 10.0, "percent", null));
    assertThat(passes(host, "{\"v\":100}")).isTrue();
    assertThat(passes(host, "{\"v\":105}")).isFalse();
    assertThat(passes(host, "{\"v\":110}")).isFalse(); // exactly 10 %
    assertThat(passes(host, "{\"v\":111}")).isTrue();
    assertThat(passes(host, "{\"v\":100}")).isFalse(); // 9.9 % below 111
    assertThat(passes(host, "{\"v\":99}")).isTrue(); // 10.8 % below
    var zero = new TestHost<>(config("more-than", 50.0, "percent", null));
    assertThat(passes(zero, "{\"v\":0}")).isTrue();
    assertThat(passes(zero, "{\"v\":0}")).isFalse();
    assertThat(passes(zero, "{\"v\":0.001}")).isTrue();
  }

  @Test
  void errorsGoToTheErrorOutput() throws Exception {
    var host = new TestHost<>(config("changes", null, null, null));
    assertThatThrownBy(() -> passes(host, "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("no value");
    var more = new TestHost<>(config("more-than", 1.0, null, null));
    assertThatThrownBy(() -> passes(more, "{\"v\":\"x\"}"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("not a number");
  }

  @Test
  void theForgetActionStartsAgain() throws Exception {
    var host = new TestHost<>(config("changes", null, null, null));
    node.start(host);
    assertThat(passes(host, "{\"v\":1}")).isTrue();
    assertThat(passes(host, "{\"v\":1}")).isFalse();
    node.forget();
    assertThat(passes(host, "{\"v\":1}")).isTrue();
  }

  @Test
  void validates() {
    var draft = TestHost.draft(false, false, Set.of());
    assertThat(node.validate(config("changes", null, null, null), draft)).isEmpty();
    assertThat(node.validate(config("nope", null, null, null), draft)).hasSize(1);
    assertThat(node.validate(config("more-than", null, null, null), draft)).hasSize(1);
    assertThat(node.validate(config("more-than", -1.0, "furlongs", "bad key"), draft)).hasSize(3);
    assertThat(Filter.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe())
        .isFalse();
  }

  @Test
  void throughTheEngineWithDefaults() {
    SimulationResult r =
        NodeTester.run(
            Filter.class,
            "{\"mode\":\"more-than\",\"amount\":1.5,\"valuePath\":\"payload.v\"}",
            "{\"v\":3}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).hasSize(1);
  }

  /** A value kept by an earlier version may be one that cannot be subtracted. */
  @Test
  void moreThanReplacesAKeptValueItCannotSubtract() throws Exception {
    var earlier = new TestHost<>(config("changes", null, null, null));
    assertThat(passes(earlier, "{\"v\":1e999}")).isTrue();
    var host = new TestHost<>(config("more-than", 2.0, "absolute", null));
    host.contexts.putAll(earlier.contexts);
    assertThat(passes(host, "{\"v\":10}")).isTrue();
    assertThat(passes(host, "{\"v\":11}")).isFalse(); // measured from 10 now
  }

  @Test
  void moreThanDoesNotKeepTheValueItRefused() throws Exception {
    var host = new TestHost<>(config("more-than", 2.0, "absolute", null));
    assertThat(passes(host, "{\"v\":1}")).isTrue();
    assertThatThrownBy(() -> passes(host, "{\"v\":1e999}")).isInstanceOf(NodeError.class);
    assertThat(passes(host, "{\"v\":1.2}")).isFalse(); // still measured from 1
  }
}
