// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Combine Lists: append, by position, by key with each Keep, clashes, limits, errors and the draft
 * check.
 */
class CombineListsTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static Map<String, Object> cfg(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static String result(Map<String, Object> config, String payload) {
    try (NodeHarness h = NodeHarness.of(CombineLists.class).config(config).start()) {
      h.send(JSON.readTree(payload), Set.of(), null);
      return h.next("out").payload().toString();
    }
  }

  static String error(Map<String, Object> config, JsonNode payload) {
    try (NodeHarness h = NodeHarness.of(CombineLists.class).config(config).start()) {
      h.send(payload, Set.of(), null);
      Message e = h.nextError();
      assertThat(e.payload()).isEqualTo(payload);
      return e.error().what();
    }
  }

  static String json(String s) {
    return JSON.readTree(s).toString();
  }

  static final String ORDERS =
      "{\"a\":[{\"id\":1,\"c\":\"x\"},{\"id\":2,\"c\":\"z\"},{\"id\":3},{\"id\":4,\"c\":\"y\"}],"
          + "\"b\":[{\"c\":\"y\",\"name\":\"Bo\"},{\"c\":\"x\",\"name\":\"Ada\"},{\"c\":\"w\",\"name\":\"Cy\"},"
          + "{\"c\":\"x\",\"name\":\"Al\"}]}";

  @Test
  void appendIsAThenB() {
    assertThat(result(cfg(), "{\"a\":[1,{\"x\":2}],\"b\":[\"t\"]}"))
        .isEqualTo(json("[1,{\"x\":2},\"t\"]"));
    assertThat(result(cfg(), "{\"a\":[],\"b\":[]}")).isEqualTo("[]");
  }

  @Test
  void byPositionTheShorterDecidesAndBWins() {
    assertThat(
            result(
                cfg("mode", "by-position"),
                "{\"a\":[{\"n\":1,\"s\":\"a\"},{\"n\":2},{\"n\":3}],\"b\":[{\"s\":\"b\",\"t\":true},{\"t\":false}]}"))
        .isEqualTo(json("[{\"n\":1,\"s\":\"b\",\"t\":true},{\"n\":2,\"t\":false}]"));
  }

  @Test
  void byKeyOnlyMatchesWithEachMatchInBsOrder() {
    assertThat(result(cfg("mode", "by-key", "keyField", "c"), ORDERS))
        .isEqualTo(
            json(
                "[{\"id\":1,\"c\":\"x\",\"name\":\"Ada\"},{\"id\":1,\"c\":\"x\",\"name\":\"Al\"},"
                    + "{\"id\":4,\"c\":\"y\",\"name\":\"Bo\"}]"));
  }

  @Test
  void byKeyAllOfAKeepsAsElementsWithoutAMatch() {
    assertThat(result(cfg("mode", "by-key", "keyField", "c", "keep", "all-of-a"), ORDERS))
        .isEqualTo(
            json(
                "[{\"id\":1,\"c\":\"x\",\"name\":\"Ada\"},{\"id\":1,\"c\":\"x\",\"name\":\"Al\"},"
                    + "{\"id\":2,\"c\":\"z\"},{\"id\":3},{\"id\":4,\"c\":\"y\",\"name\":\"Bo\"}]"));
  }

  @Test
  void byKeyEverythingAddsBsWithoutAMatchAtTheEnd() {
    assertThat(result(cfg("mode", "by-key", "keyField", "c", "keep", "everything"), ORDERS))
        .isEqualTo(
            json(
                "[{\"id\":1,\"c\":\"x\",\"name\":\"Ada\"},{\"id\":1,\"c\":\"x\",\"name\":\"Al\"},"
                    + "{\"id\":2,\"c\":\"z\"},{\"id\":3},{\"id\":4,\"c\":\"y\",\"name\":\"Bo\"},"
                    + "{\"c\":\"w\",\"name\":\"Cy\"}]"));
  }

  @Test
  void keysMatchExactlyAndANestedKeyWorks() {
    assertThat(
            result(
                cfg("mode", "by-key", "keyField", "k.id"),
                "{\"a\":[{\"k\":{\"id\":1}},{\"k\":{\"id\":\"A\"}}],\"b\":[{\"k\":{\"id\":1.0},\"v\":1},{\"k\":{\"id\":\"a\"},\"v\":2}]}"))
        .isEqualTo(json("[{\"k\":{\"id\":1.0},\"v\":1}]"));
  }

  @Test
  void aResultPathKeepsTheRestOfTheMessage() {
    assertThat(result(cfg("resultPath", "payload.all"), "{\"a\":[1],\"b\":[2]}"))
        .isEqualTo(json("{\"a\":[1],\"b\":[2],\"all\":[1,2]}"));
  }

  @Test
  void aHugeCombineByKey() {
    ObjectNode p = JSON.createObjectNode();
    ArrayNode a = p.putArray("a"), b = p.putArray("b");
    for (int i = 0; i < 100_000; i++) a.add(JSON.createObjectNode().put("id", i).put("x", 1));
    for (int i = 0; i < 100_000; i += 2) b.add(JSON.createObjectNode().put("id", i).put("y", 2));
    try (NodeHarness h =
        NodeHarness.of(CombineLists.class)
            .config(cfg("mode", "by-key", "keyField", "id", "keep", "all-of-a"))
            .start()) {
      h.send(p, Set.of(), null);
      JsonNode out = h.next("out").payload();
      assertThat(out.size()).isEqualTo(100_000);
      assertThat(out.get(4).toString()).isEqualTo(json("{\"id\":4,\"x\":1,\"y\":2}"));
      assertThat(out.get(5).toString()).isEqualTo(json("{\"id\":5,\"x\":1}"));
    }
  }

  // ---------------------------------------------------------------- errors

  @Test
  void aKeyThatMatchesTooOftenIsRefusedBeforeAnythingIsBuiltNamingTheKey() {
    ObjectNode p = JSON.createObjectNode();
    ArrayNode a = p.putArray("a"), b = p.putArray("b");
    for (int i = 0; i < 1_100; i++) a.add(JSON.createObjectNode().put("country", "UK").put("i", i));
    for (int i = 0; i < 1_000; i++) b.add(JSON.createObjectNode().put("country", "UK").put("j", i));
    assertThat(error(cfg("mode", "by-key", "keyField", "country"), p))
        .startsWith("The result would have 1,")
        .contains("over the limit of 1,000,000: nothing was made.")
        .contains(
            "Key field country matches too often: the value \"UK\" is in 1,000 elements of List B");
  }

  @Test
  void elementsThatAreNotObjectsAreRefusedByPositionAndByKey() {
    JsonNode p = JSON.readTree("{\"a\":[{\"x\":1},7],\"b\":[{},{}]}");
    assertThat(error(cfg("mode", "by-position"), p))
        .isEqualTo(
            "List A: element 1 (counted from 0) is a number, not an object; by position and by key"
                + " combine the fields of objects.");
    assertThat(error(cfg("mode", "by-key", "keyField", "x"), p)).startsWith("List A: element 1 ");
  }

  @Test
  void aListThatIsNotThereOrNotAListIsRefusedNamingThePath() {
    assertThat(error(cfg(), JSON.readTree("{\"a\":[]}")))
        .isEqualTo("List B is payload.b, which is not in the message.");
    assertThat(error(cfg("listA", "payload.x"), JSON.readTree("{\"x\":\"t\",\"b\":[]}")))
        .isEqualTo("List A is payload.x, which holds text, not a list.");
  }

  // ---------------------------------------------------------------- the draft check

  @Test
  void theDraftCheck() {
    var none = new CombineLists();
    assertThat(none.validate(JSON.convertValue(cfg(), CombineLists.Config.class), null)).isEmpty();
    assertThat(
            none.validate(
                JSON.convertValue(cfg("mode", "by-key"), CombineLists.Config.class), null))
        .extracting(Problem::field)
        .containsExactly("keyField");
    assertThat(
            none.validate(
                JSON.convertValue(
                    cfg("mode", "zip", "listA", "payload..a", "resultPath", "attachments.r"),
                    CombineLists.Config.class),
                null))
        .extracting(Problem::field)
        .containsExactlyInAnyOrder("mode", "listA", "resultPath");
    NodeType t = CombineLists.class.getAnnotation(NodeType.class);
    assertThat(CombineLists.SMALLEST_RECORDS_TEXT)
        .isEqualTo(Sizes.count(CombineLists.SMALLEST_RECORDS));
    assertThat(t.description())
        .contains("about " + Sizes.count(CombineLists.SMALLEST_RECORDS) + " small records")
        .contains("B's value wins");
  }
}
