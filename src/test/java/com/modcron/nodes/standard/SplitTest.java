// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SplitTest {
  final Split node = new Split();

  static Split.Config config(String mode, String source, String part, String delimiter) {
    return new Split.Config(mode, source, part, delimiter, null, null, null);
  }

  List<Message> run(Split.Config c, String json) throws Exception {
    Outputs o = node.onMessage(TestMessage.of(json), new TestHost<>(c));
    return o.emissions().stream().map(Outputs.Emission::message).toList();
  }

  @Test
  void splitsAnArrayAndMarksEachPart() throws Exception {
    List<Message> parts = run(config("array", null, null, null), "[10,{\"a\":1},\"x\"]");
    assertThat(parts).hasSize(3);
    assertThat(parts.get(1).payload().toString()).isEqualTo("{\"a\":1}");
    for (int i = 0; i < 3; i++) {
      var p = SplitParts.find(parts.get(i));
      assertThat(p.depth()).isEqualTo(1);
      assertThat(p.index()).isEqualTo(i);
      assertThat(p.count()).isEqualTo(3);
      assertThat(p.kind()).isEqualTo("array");
      assertThat(p.group()).isEqualTo("m1");
      assertThat(p.info()).isNull();
    }
    assertThat(parts.getFirst().tags()).containsExactly("split:1:0:3:array:m1");
  }

  static String items(int n) {
    StringBuilder json = new StringBuilder("{\"id\":7,\"items\":[");
    for (int i = 0; i < n; i++) {
      json.append(i == 0 ? "" : ",").append("\"element number ").append(i).append("\"");
    }
    return json.append("]}").toString();
  }

  static Split.Config keeping(String source, String part, Boolean keep) {
    return new Split.Config("array", source, part, null, null, null, keep);
  }

  @Test
  void withTheSourceNotKeptAPartDoesNotCarryTheValueItWasSplitFrom() throws Exception {
    String whole = items(200);
    var parts = run(keeping("payload.items", "payload.v", false), whole);
    assertThat(parts).hasSize(200);
    for (int i = 0; i < 200; i++) {
      var payload = parts.get(i).payload();
      assertThat(payload.has("items")).isFalse();
      assertThat(payload.get("id").asInt()).isEqualTo(7);
      assertThat(payload.get("v").asString()).isEqualTo("element number " + i);
    }
    // what a part holds is the size of its own element, not of the whole it came from
    long wholeSize = TestMessage.of(whole).payload().toString().length();
    long part = parts.getFirst().payload().toString().length();
    long own =
        TestMessage.of("{\"id\":7,\"v\":\"element number 0\"}").payload().toString().length();
    assertThat(part).isEqualTo(own);
    assertThat(part * 20).isLessThan(wholeSize);
  }

  @Test
  void aSavedNodeWithoutTheSettingKeepsTheSourceInEachPartAsBefore() throws Exception {
    var saved = run(keeping("payload.items", "payload.v", null), items(5));
    var kept = run(keeping("payload.items", "payload.v", true), items(5));
    for (var parts : List.of(saved, kept)) {
      assertThat(parts).hasSize(5);
      assertThat(parts.get(2).payload().get("items")).hasSize(5);
      assertThat(parts.get(2).payload().get("v").asString()).isEqualTo("element number 2");
    }
    assertThat(saved.get(2).payload()).isEqualTo(kept.get(2).payload());
  }

  @Test
  void theSettingIsOnForSavedNodesAndOffForNewOnes() {
    var field =
        java.util.Arrays.stream(Split.Config.class.getRecordComponents())
            .filter(c -> c.getName().equals("keepOriginal"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class);
    assertThat(field.defaultValue()).isEqualTo("true");
    assertThat(field.newNodeValue()).isEqualTo("false");
  }

  @Test
  void aPartWrittenWhereTheSourceWasReplacesItWhateverTheSetting() throws Exception {
    for (Boolean keep : new Boolean[] {null, true, false}) {
      var parts = run(keeping("payload.items", "payload.items", keep), "{\"id\":7,\"items\":[1,2]}");
      assertThat(parts.get(1).payload().toString()).isEqualTo("{\"id\":7,\"items\":2}");
    }
  }

  @Test
  void withTheSourceNotKeptAWholePayloadCanBeSplitIntoAField() throws Exception {
    var parts =
        run(new Split.Config("string", null, "payload.line", "|", null, null, false), "\"a|b\"");
    assertThat(parts.get(1).payload().toString()).isEqualTo("{\"line\":\"b\"}");
  }

  @Test
  void aSavedSplitFlowStillRunsAndItsPartsKeepTheSource() throws Exception {
    var saved =
        run(
            new Split.Config("object", "payload.map", "payload.value", null, null, null, null),
            "{\"keep\":1,\"map\":{\"a\":10,\"b\":20}}");
    assertThat(saved).hasSize(2);
    assertThat(saved.get(0).payload().toString())
        .isEqualTo("{\"keep\":1,\"map\":{\"a\":10,\"b\":20},\"value\":10}");
    assertThat(SplitParts.find(saved.get(1)).info()).isEqualTo("b");
    assertThat(SplitParts.find(saved.get(1)).count()).isEqualTo(2);
    var off =
        run(
            new Split.Config("object", "payload.map", "payload.value", null, null, null, false),
            "{\"keep\":1,\"map\":{\"a\":10,\"b\":20}}");
    assertThat(off.get(0).payload().toString()).isEqualTo("{\"keep\":1,\"value\":10}");
  }

  @Test
  void partsAreSentOnAsTheFlowBehindHasRoom() throws Exception {
    StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 500; i++) {
      json.append(i == 0 ? "" : ",").append(i);
    }
    Outputs o =
        node.onMessage(
            TestMessage.of(json.append("]").toString()),
            new TestHost<>(config("array", null, null, null)));
    assertThat(o.isAsRoomAllows()).isTrue();
    var parts = o.emissions().stream().map(Outputs.Emission::message).toList();
    assertThat(parts).hasSize(500);
    for (int i = 0; i < parts.size(); i++) {
      assertThat(o.emissions().get(i).output()).isEqualTo("out");
      assertThat(parts.get(i).payload().asInt()).isEqualTo(i);
      assertThat(SplitParts.find(parts.get(i)).index()).isEqualTo(i);
      assertThat(SplitParts.find(parts.get(i)).count()).isEqualTo(500);
    }
  }

  @Test
  void partsKeepTheOtherTagsAndPriorityAndTheRestOfThePayloadAtAPartPath() throws Exception {
    Message in =
        TestMessage.of("{\"id\":7,\"items\":[1,2]}").withTags(Set.of("keep")).withPriority(2);
    Outputs o =
        node.onMessage(in, new TestHost<>(config("array", "payload.items", "payload.item", null)));
    var parts = o.emissions().stream().map(Outputs.Emission::message).toList();
    assertThat(parts).hasSize(2);
    assertThat(parts.get(1).payload().toString())
        .isEqualTo("{\"id\":7,\"items\":[1,2],\"item\":2}");
    assertThat(parts.get(1).tags()).contains("keep");
    assertThat(parts.get(1).priority()).isEqualTo(2);
  }

  @Test
  void splitsTextIntoLinesOrByDelimiter() throws Exception {
    var lines = run(config("string", null, null, null), "\"a\\r\\nb\\n\\nc\\n\"");
    assertThat(lines.stream().map(m -> m.payload().asString()).toList())
        .containsExactly("a", "b", "", "c");
    assertThat(SplitParts.find(lines.getFirst()).info()).isEqualTo("\n");

    var commas = run(config("string", null, null, ", "), "\"a, b, , c, \"");
    assertThat(commas.stream().map(m -> m.payload().asString()).toList())
        .containsExactly("a", "b", "", "c", "");
    assertThat(SplitParts.find(commas.getFirst()).info()).isEqualTo(", ");

    var skip = run(new Split.Config("string", null, null, ",", true, null, null), "\"a,,b,\"");
    assertThat(skip.stream().map(m -> m.payload().asString()).toList()).containsExactly("a", "b");
    assertThat(SplitParts.find(skip.getFirst()).count()).isEqualTo(2);
  }

  @Test
  void splitsAnObjectByKeyAndCarriesTheKey() throws Exception {
    var parts = run(config("object", null, null, null), "{\"a b:c\":1,\"z\":[2]}");
    assertThat(parts).hasSize(2);
    assertThat(parts.getFirst().payload().asInt()).isEqualTo(1);
    assertThat(SplitParts.find(parts.getFirst()).info()).isEqualTo("a b:c");
    assertThat(SplitParts.find(parts.get(1)).info()).isEqualTo("z");
    assertThat(SplitParts.find(parts.get(1)).kind()).isEqualTo("object");
  }

  @Test
  void splittingAPartAgainGoesOneLevelDeeperAndJoinCanUnmarkOneLevel() throws Exception {
    Message inner = run(config("array", null, null, null), "[[1,2],[3]]").get(0);
    var again = node.onMessage(inner, new TestHost<>(config("array", null, null, null)));
    Message second = again.emissions().get(1).message();
    var p = SplitParts.find(second);
    assertThat(p.depth()).isEqualTo(2);
    assertThat(p.index()).isEqualTo(1);
    assertThat(p.count()).isEqualTo(2);
    Message unmarked = SplitParts.unmark(second, p);
    assertThat(SplitParts.find(unmarked).depth()).isEqualTo(1);
    assertThat(unmarked.tags()).hasSize(1);
  }

  @Test
  void aWrongTypeOrNothingToSplit() {
    assertThatThrownBy(() -> run(config("array", null, null, null), "{\"a\":1}"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("not an array");
    assertThatThrownBy(() -> run(config("string", null, null, null), "3"))
        .hasMessageContaining("not text");
    assertThatThrownBy(() -> run(config("object", null, null, null), "[]"))
        .hasMessageContaining("not an object");
    assertThatThrownBy(() -> run(config("array", "payload.x", null, null), "{}"))
        .hasMessageContaining("no value");
    assertThatThrownBy(() -> run(config("array", null, "tags", null), "[1]"))
        .isInstanceOf(NodeError.class);
  }

  @Test
  void emptyInputIsDroppedOrAnError() throws Exception {
    assertThat(run(config("array", null, null, null), "[]")).isEmpty();
    assertThat(run(config("string", null, null, null), "\"\"")).isEmpty();
    var strict = new Split.Config("array", null, null, null, null, "error", null);
    assertThatThrownBy(() -> run(strict, "[]")).hasMessageContaining("nothing to split");
  }

  @Test
  void validates() {
    var draft = TestHost.draft(false, false, Set.of());
    assertThat(node.validate(config("array", null, null, null), draft)).isEmpty();
    assertThat(node.validate(config("map", "bad path", "tags", null), draft)).hasSize(3);
  }

  @Test
  void throughTheEngine() {
    SimulationResult r = NodeTester.run(Split.class, "{\"mode\":\"array\"}", "[1,2,3]");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).hasSize(3);
  }
}
