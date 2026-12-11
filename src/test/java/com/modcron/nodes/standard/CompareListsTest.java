// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Fact;
import com.modcron.node.Message;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** Compare Lists: the four sets, keys, duplicates, empty sets, errors and the draft check. */
class CompareListsTest {
  static final JsonMapper JSON = JsonMapper.builder().build();
  static final List<String> OUTPUTS = List.of("in-both", "only-in-a", "only-in-b", "different");

  static Map<String, Object> cfg(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  /** What each output sent (its payload as JSON text), for outputs that sent anything. */
  static Map<String, String> sets(Map<String, Object> config, String payload) {
    try (NodeHarness h = NodeHarness.of(CompareLists.class).config(config).start()) {
      h.send(JSON.readTree(payload), Set.of(), null);
      Map<String, String> out = new LinkedHashMap<>();
      // the outputs of one result are delivered together: once one is here, all are
      for (long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
          out.isEmpty() && System.nanoTime() < end; ) {
        for (String o : OUTPUTS) {
          Message m = h.poll(o, Duration.ofMillis(20));
          if (m != null) out.put(o, m.payload().toString());
        }
      }
      for (String o : OUTPUTS) {
        Message m = h.poll(o, Duration.ofMillis(50));
        if (m != null) out.put(o, m.payload().toString());
      }
      assertThat(h.poll("error", Duration.ofMillis(10))).isNull();
      return out;
    }
  }

  static String json(String s) {
    return JSON.readTree(s).toString();
  }

  @Test
  void theFourSets() {
    String p =
        "{\"a\":[{\"e\":\"x\",\"n\":1},{\"e\":\"y\",\"n\":2},{\"e\":\"z\",\"n\":3}],"
            + "\"b\":[{\"n\":1,\"e\":\"x\"},{\"e\":\"y\",\"n\":20},{\"e\":\"w\",\"n\":4}]}";
    assertThat(sets(cfg("keyField", "e"), p))
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                "in-both", json("[{\"e\":\"x\",\"n\":1}]"),
                "only-in-a", json("[{\"e\":\"z\",\"n\":3}]"),
                "only-in-b", json("[{\"e\":\"w\",\"n\":4}]"),
                "different", json("[{\"a\":{\"e\":\"y\",\"n\":2},\"b\":{\"e\":\"y\",\"n\":20}}]")));
  }

  @Test
  void emptySetsSendNothingAndTwoEmptyListsSendNothingAtAll() {
    assertThat(sets(cfg("keyField", ""), "{\"a\":[1,2],\"b\":[2,1]}"))
        .containsExactly(Map.entry("in-both", "[1,2]"));
    assertThat(sets(cfg("keyField", ""), "{\"a\":[],\"b\":[]}")).isEmpty();
    assertThat(sets(cfg("keyField", ""), "{\"a\":[1],\"b\":[]}"))
        .containsExactly(Map.entry("only-in-a", "[1]"));
  }

  @Test
  void keysMatchExactlyCaseCountsNumbersByValue() {
    assertThat(sets(cfg(), "{\"a\":[\"Ada\",1],\"b\":[\"ada\",1.0]}"))
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                "in-both", "[1]", "only-in-a", json("[\"Ada\"]"), "only-in-b", json("[\"ada\"]")));
  }

  @Test
  void aSecondKeyFieldMustMatchToo() {
    String p =
        "{\"a\":[{\"c\":\"uk\",\"n\":1},{\"c\":\"fr\",\"n\":1}],\"b\":[{\"c\":\"uk\",\"n\":1}]}";
    assertThat(sets(cfg("keyField", "n", "keyField2", "c"), p))
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                "in-both", json("[{\"c\":\"uk\",\"n\":1}]"),
                "only-in-a", json("[{\"c\":\"fr\",\"n\":1}]")));
  }

  @Test
  void anElementWithoutTheKeyIsOnlyInItsOwnList() {
    assertThat(sets(cfg("keyField", "id"), "{\"a\":[{\"x\":1}],\"b\":[{\"x\":1},{\"id\":null}]}"))
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                "only-in-a", json("[{\"x\":1}]"), "only-in-b", json("[{\"x\":1},{\"id\":null}]")));
  }

  @Test
  void aKeyMoreThanOnceComparesWithTheFirstOfTheOtherListAndLosesNothing() {
    String p =
        "{\"a\":[{\"k\":1,\"v\":\"p\"},{\"k\":1,\"v\":\"q\"}],"
            + "\"b\":[{\"k\":1,\"v\":\"p\"},{\"k\":1,\"v\":\"p\"},{\"k\":1,\"v\":\"r\"}]}";
    assertThat(sets(cfg("keyField", "k"), p))
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                // A's first, and B's second, which is the same as A's first
                "in-both", json("[{\"k\":1,\"v\":\"p\"},{\"k\":1,\"v\":\"p\"}]"),
                "different",
                    json(
                        "[{\"a\":{\"k\":1,\"v\":\"q\"},\"b\":{\"k\":1,\"v\":\"p\"}},"
                            + "{\"a\":{\"k\":1,\"v\":\"p\"},\"b\":{\"k\":1,\"v\":\"r\"}}]")));
  }

  @Test
  void elementsAreTheSameWhateverTheOrderOfTheirFields() {
    assertThat(
            sets(
                cfg("keyField", "k"),
                "{\"a\":[{\"k\":1,\"v\":[1,{\"x\":2,\"y\":3}]}],\"b\":[{\"v\":[1,{\"y\":3,\"x\":2.0}],\"k\":1}]}"))
        .containsOnlyKeys("in-both");
  }

  @Test
  void aResultPathKeepsTheRestOfTheMessage() {
    assertThat(
            sets(
                cfg("listA", "payload.x", "listB", "payload.y", "resultPath", "payload.r"),
                "{\"x\":[1],\"y\":[2]}"))
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                "only-in-a", json("{\"x\":[1],\"y\":[2],\"r\":[1]}"),
                "only-in-b", json("{\"x\":[1],\"y\":[2],\"r\":[2]}")));
  }

  @Test
  void aHugeComparison() {
    ObjectNode p = JSON.createObjectNode();
    ArrayNode a = p.putArray("a"), b = p.putArray("b");
    for (int i = 0; i < 100_000; i++) a.add(JSON.createObjectNode().put("id", i).put("v", i % 3));
    for (int i = 50_000; i < 150_000; i++)
      b.add(JSON.createObjectNode().put("id", i).put("v", i % 3 + (i % 2)));
    try (NodeHarness h = NodeHarness.of(CompareLists.class).config(cfg("keyField", "id")).start()) {
      h.send(p, Set.of(), null);
      assertThat(h.next("only-in-a").payload().size()).isEqualTo(50_000);
      assertThat(h.next("only-in-b").payload().size()).isEqualTo(50_000);
      assertThat(h.next("in-both").payload().size()).isEqualTo(25_000);
      assertThat(h.next("different").payload().size()).isEqualTo(25_000);
    }
  }

  // ---------------------------------------------------------------- errors

  static String error(Map<String, Object> config, String payload) {
    try (NodeHarness h = NodeHarness.of(CompareLists.class).config(config).start()) {
      JsonNode p = JSON.readTree(payload);
      h.send(p, Set.of(), null);
      Message e = h.nextError();
      assertThat(e.payload()).isEqualTo(p);
      for (String o : OUTPUTS) assertThat(h.poll(o, Duration.ofMillis(10))).isNull();
      return e.error().what();
    }
  }

  @Test
  void aListThatIsNotThereOrNotAListIsRefusedNamingThePath() {
    assertThat(error(cfg(), "{\"a\":[1]}"))
        .isEqualTo("List B is payload.b, which is not in the message.");
    assertThat(error(cfg(), "{\"a\":7,\"b\":[]}"))
        .isEqualTo("List A is payload.a, which holds a number, not a list.");
  }

  @Test
  void aResultPathThatCannotBeWrittenIsRefusedAndNothingIsSent() {
    assertThat(error(cfg("resultPath", "payload.a.x"), "{\"a\":[1],\"b\":[2]}"))
        .startsWith("Result path: ");
  }

  // ---------------------------------------------------------------- the catalogue and the draft
  // check

  @Test
  void theDraftCheckAndTheFacts() {
    var c =
        JSON.convertValue(
            cfg("listA", "payload..a", "keyField", "a..b", "resultPath", "attachments.x"),
            CompareLists.Config.class);
    assertThat(new CompareLists().validate(c, null))
        .extracting(Problem::field)
        .containsExactlyInAnyOrder("listA", "keyField", "resultPath");
    var second = JSON.convertValue(cfg("keyField2", "c"), CompareLists.Config.class);
    assertThat(new CompareLists().validate(second, null))
        .extracting(Problem::field)
        .containsExactly("keyField");
    assertThat(
            new CompareLists().validate(JSON.convertValue(cfg(), CompareLists.Config.class), null))
        .isEmpty();
    assertThat(new CompareLists().facts(null).has(Fact.mayDrop())).isTrue();
    NodeType t = CompareLists.class.getAnnotation(NodeType.class);
    assertThat(t.outputs()).containsExactly("in-both", "only-in-a", "only-in-b", "different");
    assertThat(CompareLists.SMALLEST_RECORDS_TEXT)
        .isEqualTo(Sizes.count(CompareLists.SMALLEST_RECORDS));
    assertThat(t.description())
        .contains("about " + Sizes.count(CompareLists.SMALLEST_RECORDS) + " small records");
  }
}
