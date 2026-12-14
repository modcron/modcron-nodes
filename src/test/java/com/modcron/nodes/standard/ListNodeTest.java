// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;

/**
 * The List node: sort, limit, remove duplicates, aggregate, summarize, errors and the draft check.
 */
class ListNodeTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static Map<String, Object> cfg(String operation, Object... kv) {
    Map<String, Object> m = new HashMap<>();
    m.put("operation", operation);
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static Message out(Map<String, Object> config, String payload) {
    try (NodeHarness h = NodeHarness.of(ListNode.class).config(config).start()) {
      h.send(JSON.readTree(payload), Set.of(), null);
      return h.next("out");
    }
  }

  static String result(Map<String, Object> config, String payload) {
    return out(config, payload).payload().toString();
  }

  static String error(Map<String, Object> config, String payload) {
    try (NodeHarness h = NodeHarness.of(ListNode.class).config(config).start()) {
      JsonNode p = JSON.readTree(payload);
      h.send(p, Set.of(), null);
      Message e = h.nextError();
      assertThat(e.payload()).isEqualTo(p);
      return e.error().what();
    }
  }

  static String json(String s) {
    return JSON.readTree(s).toString();
  }

  // ---------------------------------------------------------------- sort

  @Test
  void sortsNumbersAndTextAscendingAndDescending() {
    assertThat(result(cfg("sort"), "[3,1,2]")).isEqualTo("[1,2,3]");
    assertThat(result(cfg("sort", "order", "descending"), "[3,1,2]")).isEqualTo("[3,2,1]");
    assertThat(result(cfg("sort"), "[\"pear\",\"apple\",\"fig\"]"))
        .isEqualTo(json("[\"apple\",\"fig\",\"pear\"]"));
  }

  @Test
  void textSortsByCharacterCodeSoCapitalsComeFirst() {
    assertThat(result(cfg("sort"), "[\"a\",\"B\",\"Z\",\"b\"]"))
        .isEqualTo(json("[\"B\",\"Z\",\"a\",\"b\"]"));
    // a character outside the basic plane sorts after one inside it, by code point
    assertThat(result(cfg("sort"), "[\"\\uD83D\\uDE00\",\"\\uFFFD\"]"))
        .isEqualTo(json("[\"\\uFFFD\",\"\\uD83D\\uDE00\"]"));
  }

  @Test
  void sortsByAFieldAndIsStable() {
    String p =
        "[{\"n\":\"a\",\"p\":2},{\"n\":\"b\",\"p\":1},{\"n\":\"c\",\"p\":2},{\"n\":\"d\",\"p\":1}]";
    assertThat(result(cfg("sort", "field", "p"), p))
        .isEqualTo(
            json(
                "[{\"n\":\"b\",\"p\":1},{\"n\":\"d\",\"p\":1},{\"n\":\"a\",\"p\":2},{\"n\":\"c\",\"p\":2}]"));
    assertThat(result(cfg("sort", "field", "p", "order", "descending"), p))
        .isEqualTo(
            json(
                "[{\"n\":\"a\",\"p\":2},{\"n\":\"c\",\"p\":2},{\"n\":\"b\",\"p\":1},{\"n\":\"d\",\"p\":1}]"));
  }

  @Test
  void sortsByASecondField() {
    String p = "[{\"c\":\"x\",\"t\":1},{\"c\":\"y\",\"t\":5},{\"c\":\"x\",\"t\":3}]";
    assertThat(result(cfg("sort", "field", "c", "thenBy", "t", "thenOrder", "descending"), p))
        .isEqualTo(json("[{\"c\":\"x\",\"t\":3},{\"c\":\"x\",\"t\":1},{\"c\":\"y\",\"t\":5}]"));
  }

  @Test
  void sortsANestedFieldAndAFieldInAList() {
    String p = "[{\"c\":{\"id\":2}},{\"c\":{\"id\":1}}]";
    assertThat(result(cfg("sort", "field", "c.id"), p))
        .isEqualTo(json("[{\"c\":{\"id\":1}},{\"c\":{\"id\":2}}]"));
    assertThat(result(cfg("sort", "field", "[1]"), "[[0,9],[0,3]]")).isEqualTo("[[0,3],[0,9]]");
  }

  @Test
  void mixedKindsSortNumbersTextBooleansThenOthersAndMissingLast() {
    String p =
        "[{\"v\":true},{\"v\":\"b\"},{},{\"v\":null},{\"v\":[1]},{\"v\":2},{\"v\":1.5},{\"v\":false}]";
    assertThat(result(cfg("sort", "field", "v"), p))
        .isEqualTo(
            json(
                "[{\"v\":1.5},{\"v\":2},{\"v\":\"b\"},{\"v\":false},{\"v\":true},{\"v\":[1]},{},{\"v\":null}]"));
    // descending turns the kinds round, but missing stays last
    assertThat(result(cfg("sort", "field", "v", "order", "descending"), p))
        .isEqualTo(
            json(
                "[{\"v\":[1]},{\"v\":true},{\"v\":false},{\"v\":\"b\"},{\"v\":2},{\"v\":1.5},{},{\"v\":null}]"));
  }

  @Test
  void numbersCompareByValueWhateverTheirForm() {
    assertThat(result(cfg("sort"), "[10, 9.5, 1e1, 100000000000000000000, -3]"))
        .isEqualTo(json("[-3, 9.5, 10, 1e1, 100000000000000000000]"));
  }

  @Test
  void emptyListsAndAListAtAnotherPathWithAResultPath() {
    assertThat(result(cfg("sort"), "[]")).isEqualTo("[]");
    assertThat(result(cfg("sort", "list", "payload.a", "resultPath", "payload.b"), "{\"a\":[2,1]}"))
        .isEqualTo(json("{\"a\":[2,1],\"b\":[1,2]}"));
    assertThat(result(cfg("sort", "list", "payload.a"), "{\"a\":[2,1]}"))
        .isEqualTo(json("{\"a\":[1,2]}"));
  }

  // ---------------------------------------------------------------- limit

  @Test
  void limitKeepsTheFirstOrLast() {
    assertThat(result(cfg("limit", "count", 2), "[1,2,3]")).isEqualTo("[1,2]");
    assertThat(result(cfg("limit", "count", 2, "keep", "last"), "[1,2,3]")).isEqualTo("[2,3]");
    assertThat(result(cfg("limit", "count", 5), "[1,2,3]")).isEqualTo("[1,2,3]");
    assertThat(result(cfg("limit", "count", 0), "[1,2,3]")).isEqualTo("[]");
    assertThat(result(cfg("limit"), "[1,2,3,4,5,6,7,8,9,10,11,12]"))
        .isEqualTo("[1,2,3,4,5,6,7,8,9,10]");
  }

  @Test
  void aNegativeCountIsRefusedInWords() {
    assertThat(problems(config("limit", "count", -1)))
        .extracting(Problem::message)
        .containsExactly("Count cannot be negative.");
  }

  // ---------------------------------------------------------------- remove duplicates

  @Test
  void removesWholeDuplicatesKeepingTheFirst() {
    String p = "[{\"a\":1,\"b\":2},{\"b\":2,\"a\":1.0},{\"a\":1},3,3,\"3\"]";
    assertThat(result(cfg("remove-duplicates"), p))
        .isEqualTo(json("[{\"a\":1,\"b\":2},{\"a\":1},3,\"3\"]"));
  }

  @Test
  void removesDuplicatesByChosenFieldsAndSaysHowMany() {
    String p =
        "{\"l\":[{\"e\":\"x\",\"n\":1},{\"e\":\"y\",\"n\":1},{\"e\":\"x\",\"n\":2},{\"n\":3},{\"n\":4}]}";
    Message m =
        out(
            cfg(
                "remove-duplicates",
                "list",
                "payload.l",
                "compare",
                "chosen-fields",
                "fields",
                List.of("e"),
                "countPath",
                "payload.removed"),
            p);
    assertThat(m.payload().toString())
        .isEqualTo(
            json("{\"l\":[{\"e\":\"x\",\"n\":1},{\"e\":\"y\",\"n\":1},{\"n\":3}],\"removed\":2}"));
  }

  @Test
  void chosenFieldsWithNoFieldsIsRefused() {
    assertThat(problems(config("remove-duplicates", "compare", "chosen-fields")))
        .extracting(Problem::message)
        .containsExactly("Compare is chosen-fields: list the fields to compare.");
  }

  @Test
  void aCountPathThatCannotBeWrittenIsRefusedInWords() {
    assertThat(error(cfg("remove-duplicates", "countPath", "payload.removed"), "[1,1]"))
        .startsWith("Count path: ")
        .endsWith(
            "When the result is written at payload, the payload is a list: choose another path.");
  }

  // ---------------------------------------------------------------- aggregate

  @Test
  void aggregatesOneListPerField() {
    String p = "[{\"c\":{\"n\":\"A\"},\"t\":3},{\"t\":4},{\"c\":{\"n\":\"B\"},\"t\":null}]";
    assertThat(result(cfg("aggregate", "fields", List.of("c.n", "t")), p))
        .isEqualTo(json("{\"c.n\":[\"A\",null,\"B\"],\"t\":[3,4,null]}"));
    assertThat(result(cfg("aggregate", "fields", List.of("c.n", "t"), "skipMissing", true), p))
        .isEqualTo(json("{\"c.n\":[\"A\",\"B\"],\"t\":[3,4]}"));
    assertThat(result(cfg("aggregate", "fields", List.of("t")), "[]"))
        .isEqualTo(json("{\"t\":[]}"));
  }

  @Test
  void aggregateWithoutFieldsIsRefused() {
    assertThat(problems(config("aggregate")))
        .extracting(Problem::message)
        .containsExactly("List the fields to make lists of.");
  }

  // ---------------------------------------------------------------- summarize

  static Map<String, Object> row(String field, String op, String name) {
    Map<String, Object> m = new HashMap<>();
    if (field != null) m.put("field", field);
    m.put("operation", op);
    if (name != null) m.put("name", name);
    return m;
  }

  @Test
  void summarizesTheWholeList() {
    String p =
        "[{\"c\":\"x\",\"t\":1.5},{\"c\":\"y\",\"t\":2},{\"c\":\"x\"},{\"c\":\"x\",\"t\":0.1}]";
    var rows =
        List.of(
            row(null, "count", null),
            row("t", "count", null),
            row("c", "count-unique", null),
            row("t", "sum", null),
            row("t", "average", "avg"),
            row("t", "min", null),
            row("c", "max", null),
            row("c", "concatenate", null));
    assertThat(result(cfg("summarize", "summaries", rows, "separator", "|"), p))
        .isEqualTo(
            json(
                "{\"count\":4,\"count_t\":3,\"count_unique_c\":2,\"sum_t\":3.6,\"avg\":1.2,\"min_t\":0.1,"
                    + "\"max_c\":\"y\",\"concatenate_c\":\"x|y|x|x\"}"));
  }

  @Test
  void summarizesPerGroupInTheOrderGroupsAppear() {
    String p = "[{\"c\":\"x\",\"t\":1},{\"c\":\"y\",\"t\":2},{\"t\":7},{\"c\":\"x\",\"t\":3}]";
    assertThat(
            result(
                cfg("summarize", "summaries", List.of(row("t", "sum", "total")), "groupBy", "c"),
                p))
        .isEqualTo(
            json("[{\"c\":\"x\",\"total\":4},{\"c\":\"y\",\"total\":2},{\"c\":null,\"total\":7}]"));
  }

  @Test
  void anEmptyListSummarizesToZerosAndNulls() {
    var rows =
        List.of(
            row("t", "count", null),
            row("t", "sum", null),
            row("t", "average", null),
            row("t", "min", null));
    assertThat(result(cfg("summarize", "summaries", rows), "[]"))
        .isEqualTo(json("{\"count_t\":0,\"sum_t\":0,\"average_t\":null,\"min_t\":null}"));
    assertThat(result(cfg("summarize", "summaries", rows, "groupBy", "c"), "[]")).isEqualTo("[]");
  }

  @Test
  void sumOfSomethingThatIsNotANumberIsRefusedNamingTheElement() {
    assertThat(
            error(
                cfg("summarize", "summaries", List.of(row("t", "sum", null))),
                "[{\"t\":1},{\"t\":\"2\"}]"))
        .isEqualTo(
            "Summaries: sum of the field t, but element 1 (counted from 0) holds text there, not a"
                + " number.");
  }

  @Test
  void aConcatenateOverTheLimitIsRefusedBeforeItIsBuilt() {
    ArrayNode list = JSON.createArrayNode();
    String s = "x".repeat(1000);
    for (int i = 0; i < 1100; i++) list.add(s);
    try (NodeHarness h =
        NodeHarness.of(ListNode.class)
            .config(cfg("summarize", "summaries", List.of(row(null, "concatenate", null))))
            .start()) {
      h.send(list, Set.of(), null);
      assertThat(h.nextError().error().what()).contains("would be over 1.0 MB of text");
    }
  }

  // ---------------------------------------------------------------- huge lists

  @Test
  void aHugeListIsSortedAndDeduplicated() {
    ArrayNode list = JSON.createArrayNode();
    int n = 200_000;
    for (int i = 0; i < n; i++) list.add((i * 7919) % n / 2);
    try (NodeHarness h = NodeHarness.of(ListNode.class).config(cfg("sort")).start()) {
      h.send(list, Set.of(), null);
      JsonNode out = h.next("out").payload();
      assertThat(out.size()).isEqualTo(n);
      for (int i = 1; i < n; i++)
        assertThat(out.get(i - 1).asInt()).isLessThanOrEqualTo(out.get(i).asInt());
    }
    try (NodeHarness h = NodeHarness.of(ListNode.class).config(cfg("remove-duplicates")).start()) {
      h.send(list, Set.of(), null);
      assertThat(h.next("out").payload().size()).isEqualTo(n / 2);
    }
  }

  @Test
  void aSortOrRemoveDuplicatesOverTheElementLimitIsRefusedBeforeItIsBuilt() {
    ArrayNode list = JSON.createArrayNode();
    for (int i = 0; i < 1_000_001; i++) list.add(i % 10);
    for (String op : List.of("sort", "remove-duplicates")) {
      try (NodeHarness h = NodeHarness.of(ListNode.class).config(cfg(op)).start()) {
        h.send(list, Set.of(), null);
        assertThat(h.nextError().error().what())
            .as(op)
            .isEqualTo(
                "The result would have 1,000,001 elements, over the limit of 1,000,000: nothing was"
                    + " made. A shorter list makes less.");
      }
    }
    try (NodeHarness h = NodeHarness.of(ListNode.class).config(cfg("limit", "count", 2_000_000)).start()) {
      h.send(list, Set.of(), null);
      assertThat(h.nextError().error().what()).endsWith("A smaller Count makes less.");
    }
    try (NodeHarness h = NodeHarness.of(ListNode.class).config(cfg("limit", "count", 3)).start()) {
      h.send(list, Set.of(), null);
      assertThat(h.next("out").payload().toString()).isEqualTo("[0,1,2]");
    }
  }

  @Test
  void anAggregateOverTheElementLimitIsRefusedBeforeItIsBuilt() {
    ArrayNode list = JSON.createArrayNode();
    for (int i = 0; i < 400_000; i++) list.add(i);
    try (NodeHarness h =
        NodeHarness.of(ListNode.class)
            .config(cfg("aggregate", "fields", List.of("a", "b", "c")))
            .start()) {
      h.send(list, Set.of(), null);
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The result would have 1,200,000 elements, over the limit of 1,000,000: nothing was"
                  + " made. Fewer fields or a shorter list make less.");
    }
  }

  // ---------------------------------------------------------------- errors

  @Test
  void aListThatIsNotThereOrIsNotAListIsRefusedNamingThePath() {
    assertThat(error(cfg("sort", "list", "payload.orders"), "{}"))
        .isEqualTo("List is payload.orders, which is not in the message.");
    assertThat(error(cfg("sort", "list", "payload.orders"), "{\"orders\":{\"a\":1}}"))
        .isEqualTo("List is payload.orders, which holds an object, not a list.");
    assertThat(error(cfg("sort"), "\"text\""))
        .isEqualTo("List is payload, which holds text, not a list.");
  }

  @Test
  void aBadFieldIsRefusedInWords() {
    assertThat(problems(config("sort", "field", "a..b")))
        .extracting(Problem::message)
        .containsExactly(
            "'a..b' is not a field: write names joined by dots, with [n] for a place in a list,"
                + " such as customer.id or tags[0].");
    assertThat(problems(config("sort", "field", ".a")))
        .extracting(Problem::field)
        .containsExactly("field");
  }

  @Test
  void aResultPathThatCannotBeWrittenIsRefusedInWords() {
    assertThat(error(cfg("sort", "resultPath", "payload.x"), "[1]")).startsWith("Result path: ");
  }

  @Test
  void theHelpStatesTheMeasuredSizeAndTheLimits() {
    assertThat(ListNode.SMALLEST_RECORDS_TEXT).isEqualTo(Sizes.count(ListNode.SMALLEST_RECORDS));
    String help = ListNode.class.getAnnotation(com.modcron.node.NodeType.class).description();
    assertThat(help)
        .contains("about " + Sizes.count(ListNode.SMALLEST_RECORDS) + " small records")
        .contains(Sizes.count(Lists.MAX_ELEMENTS) + " elements")
        .contains("\"B\" sorts before \"a\"")
        .contains("Batch or Join");
  }

  // ---------------------------------------------------------------- the draft check

  static List<Problem> problems(ListNode.Config c) {
    return new ListNode().validate(c, null);
  }

  /** A config bound from a map, as the engine binds it. */
  static ListNode.Config config(String op, Object... kv) {
    return JSON.convertValue(cfg(op, kv), ListNode.Config.class);
  }

  @Test
  void theDraftCheck() {
    assertThat(problems(config("sort"))).isEmpty();
    assertThat(problems(config("shuffle"))).extracting(Problem::field).containsExactly("operation");
    assertThat(problems(config("aggregate"))).extracting(Problem::field).containsExactly("fields");
    assertThat(problems(config("summarize")))
        .extracting(Problem::field)
        .containsExactly("summaries");
    var c =
        new ListNode.Config(
            "sort",
            "payload..x",
            "attachments.y",
            "a..b",
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    assertThat(problems(c))
        .extracting(Problem::field)
        .containsExactlyInAnyOrder("list", "resultPath", "field");
    var twice =
        new ListNode.Config(
            "summarize",
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            List.of(new ListNode.Summary("t", "sum", null), new ListNode.Summary("t", "sum", null)),
            null,
            null);
    assertThat(problems(twice))
        .extracting(Problem::message)
        .anyMatch(t -> t.contains("Two figures are named 'sum_t'"));
  }
}
