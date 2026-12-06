// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import com.modcron.node.Problem;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class ChangeTest {
  static final JsonMapper J = JsonMapper.builder().build();
  final Change node = new Change();

  Message run(Change.Config c, Message m) throws Exception {
    Outputs o = node.onMessage(m, new TestHost<>(c));
    assertThat(o.emissions()).hasSize(1);
    assertThat(o.emissions().getFirst().output()).isEqualTo("out");
    return o.emissions().getFirst().message();
  }

  @Test
  void setsValuesInOrderAndTemplates() throws Exception {
    var c =
        new Change.Config(
            List.of(
                new Change.SetRule("payload.status", J.readTree("\"seen\"")),
                new Change.SetRule("payload.copy", J.readTree("\"{{payload.id}}-x\"")),
                new Change.SetRule("payload.n", J.readTree("3"))),
            null,
            null,
            null);
    Message out = run(c, TestMessage.of("{\"id\":7}"));
    assertThat(out.payload().toString())
        .isEqualTo("{\"id\":7,\"status\":\"seen\",\"copy\":\"7-x\",\"n\":3}");
  }

  @Test
  void removesAFieldWhenValueIsAbsent() throws Exception {
    var c = new Change.Config(List.of(new Change.SetRule("payload.a", null)), null, null, null);
    assertThat(run(c, TestMessage.of("{\"a\":1,\"b\":2}")).payload().toString())
        .isEqualTo("{\"b\":2}");
  }

  @Test
  void addsAndRemovesTagsAndSetsPriority() throws Exception {
    var c = new Change.Config(null, List.of("new"), List.of("old"), 2);
    Message in = TestMessage.of("{}").withTags(Set.of("old", "keep"));
    Message out = run(c, in);
    assertThat(out.tags()).containsExactlyInAnyOrder("new", "keep");
    assertThat(out.priority()).isEqualTo(2);
  }

  @Test
  void aBadWriteGoesToTheErrorOutput() {
    var c =
        new Change.Config(
            List.of(new Change.SetRule("payload.items[5]", J.readTree("1"))), null, null, null);
    assertThatThrownBy(() -> run(c, TestMessage.of("{\"items\":[]}")))
        .isInstanceOf(NodeError.class);
  }

  @Test
  void validates() {
    var c =
        new Change.Config(
            List.of(
                new Change.SetRule("nonsense", null),
                new Change.SetRule("history[-1].payload", J.readTree("1")),
                new Change.SetRule("payload.x", J.readTree("\"{{bad path}}\""))),
            null,
            null,
            12);
    List<Problem> p = node.validate(c, null);
    assertThat(p).hasSize(4);
    assertThat(p).allMatch(x -> x.severity() == com.modcron.node.Severity.ERROR);
    assertThat(node.validate(new Change.Config(null, null, null, null), null))
        .extracting(Problem::message)
        .containsExactly("This node changes nothing.");
  }
}
