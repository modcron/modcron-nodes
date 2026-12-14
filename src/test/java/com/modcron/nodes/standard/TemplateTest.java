// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.Fact;
import com.modcron.node.Facts;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The Template node: rendering, Write to, the JSON result, the size limit, the draft check and simulate. */
class TemplateTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static Map<String, Object> cfg(String text, Object... kv) {
    Map<String, Object> m = new HashMap<>();
    m.put("text", text);
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static NodeHarness node(Map<String, Object> config) {
    return NodeHarness.of(Template.class).config(config).start();
  }

  /** What leaves by 'out' for this payload. */
  static Message out(Map<String, Object> config, String payload) {
    try (NodeHarness h = node(config)) {
      h.send(JSON.readTree(payload), Set.of(), null);
      return h.next("out");
    }
  }

  /** The words of the error output for this payload, and that the message left it unchanged. */
  static String error(Map<String, Object> config, String payload) {
    try (NodeHarness h = node(config)) {
      JsonNode p = JSON.readTree(payload);
      h.send(p, Set.of(), null);
      Message e = h.nextError();
      assertThat(e.payload()).isEqualTo(p);
      return e.error().what();
    }
  }

  static String text(String template, String payload) {
    return out(cfg(template), payload).payload().asString();
  }

  // ---------------------------------------------------------------- rendering

  @Test
  void aTextMessageFromANameAndAList() {
    assertThat(
            text(
                "Hello {{payload.name}},\nyour order of {{payload.items}} is on its way.",
                "{\"name\":\"Ada\",\"items\":[\"tea\",\"cake\"]}"))
        .isEqualTo("Hello Ada,\nyour order of [\"tea\",\"cake\"] is on its way.");
  }

  @Test
  void textIsInsertedAsItIsAndOtherValuesAsJson() {
    assertThat(
            text(
                "{{payload.s}}|{{payload.n}}|{{payload.f}}|{{payload.b}}|{{payload.o}}|{{payload.l}}",
                "{\"s\":\"a \\\"quoted\\\" \\\\ text\",\"n\":7,\"f\":1.5,\"b\":true,\"o\":{\"a\":1},\"l\":[1,\"x\"]}"))
        .isEqualTo("a \"quoted\" \\ text|7|1.5|true|{\"a\":1}|[1,\"x\"]");
  }

  @Test
  void aMissingPathOrNullIsInsertedAsNothing() {
    assertThat(text("[{{payload.nothing}}][{{payload.n}}][{{payload.a.b.c}}]", "{\"n\":null}"))
        .isEqualTo("[][][]");
  }

  @Test
  void aBackslashBeforeTwoBracesWritesThemItself() {
    assertThat(text("\\{{payload.name}} is {{payload.name}}", "{\"name\":\"Ada\"}"))
        .isEqualTo("{{payload.name}} is Ada");
  }

  @Test
  void theRulesAreThoseOfEveryTemplateField() {
    String template = "\\{{x}} {{payload.s}} {{{payload.n}}} {{payload.o}} {{tags}} }} { x";
    Message out = out(cfg(template), "{\"s\":\"é\",\"n\":2,\"o\":{\"k\":[true]}}");
    assertThat(out.payload().asString())
        .isEqualTo(Path.render(template, out.withPayload(JSON.readTree("{\"s\":\"é\",\"n\":2,\"o\":{\"k\":[true]}}"))));
  }

  @Test
  void anEmptyTextWritesEmptyText() {
    assertThat(out(cfg(null), "{\"a\":1}").payload().asString()).isEmpty();
  }

  // ---------------------------------------------------------------- Write to

  @Test
  void writeToAnotherPathKeepsTheRestOfThePayload() {
    Message m = out(cfg("Hi {{payload.name}}", "writeTo", "payload.message"), "{\"name\":\"Ada\"}");
    assertThat(m.payload().toString()).isEqualTo("{\"name\":\"Ada\",\"message\":\"Hi Ada\"}");
  }

  @Test
  void aWriteToThatCannotBeWrittenGoesToTheErrorOutput() {
    assertThat(error(cfg("x", "writeTo", "payload.items[5]"), "{\"items\":[]}"))
        .startsWith("Write to: ");
  }

  // ---------------------------------------------------------------- JSON

  @Test
  void resultJsonWritesTheValue() {
    Message m =
        out(
            cfg("{\"order\": {{payload.id}}, \"name\": \"{{payload.name}}\",\n \"items\": {{payload.items}}}", "result", "JSON"),
            "{\"id\":42,\"name\":\"Ada\",\"items\":[\"tea\",\"cake\"]}");
    assertThat(m.payload().toString())
        .isEqualTo("{\"order\":42,\"name\":\"Ada\",\"items\":[\"tea\",\"cake\"]}");
  }

  @Test
  void resultJsonAtAnotherPath() {
    Message m = out(cfg("[{{payload.n}}, 2]", "result", "JSON", "writeTo", "payload.body"), "{\"n\":1}");
    assertThat(m.payload().toString()).isEqualTo("{\"n\":1,\"body\":[1,2]}");
  }

  @Test
  void jsonThatIsNotValidIsRefusedSayingWhere() {
    String what =
        error(
            cfg("{\n  \"name\": \"{{payload.name}}\",\n  \"n\": 1\n}", "result", "JSON"),
            "{\"name\":\"Ada \\\"the\\\" first\"}");
    assertThat(what)
        .startsWith("Result is JSON, but the rendered text is not valid JSON at line 2, column ")
        .contains("was expecting comma")
        .contains("a quote, backslash or line break in it breaks the JSON.")
        .endsWith(" Near:   \"name\": \"Ada \"[here]the\" first\",");
  }

  @Test
  void theWordsNameNoSourceOfTheirOwn() {
    assertThat(error(cfg("{\"a\": [{{payload.n}}", "result", "JSON"), "{\"n\":1}"))
        .isEqualTo(
            "Result is JSON, but the rendered text is not valid JSON at line 1, column 9:"
                + " Unexpected end-of-input: expected close marker for Array. A text inserted by"
                + " {{path}} is not put in quotes or escaped, so a quote, backslash or line break in"
                + " it breaks the JSON. Near: {\"a\": [1[here]");
  }

  @Test
  void textAfterTheJsonIsRefusedToo() {
    assertThat(error(cfg("{\"a\":1} {{payload.x}}", "result", "JSON"), "{\"x\":\"more\"}"))
        .startsWith("Result is JSON, but the rendered text is not valid JSON at line 1, column ")
        .contains("[here]");
  }

  @Test
  void anEmptyRenderedTextIsNotJson() {
    assertThat(error(cfg("{{payload.missing}}", "result", "JSON"), "{}"))
        .startsWith("Result is JSON, but the rendered text is empty");
  }

  @Test
  void theExcerptIsCutOnLongLines() {
    String line = "a".repeat(100) + "X" + "b".repeat(100);
    assertThat(Template.excerpt("first\n" + line + "\nlast", 2, 101))
        .isEqualTo("…" + "a".repeat(30) + "[here]X" + "b".repeat(29) + "…");
    assertThat(Template.excerpt("ab", 1, 1)).isEqualTo("[here]ab");
    assertThat(Template.excerpt("ab", 1, 3)).isEqualTo("ab[here]");
  }

  // ---------------------------------------------------------------- the size limit

  @Test
  void textUpToTheLimitIsMade() {
    int n = (int) Template.MAX_BYTES - 2;
    Message m = out(cfg("<{{payload}}>"), JSON.writeValueAsString("a".repeat(n)));
    assertThat(m.payload().asString()).hasSize(n + 2);
  }

  @Test
  void textOverTheLimitIsRefusedInWords() {
    int n = (int) Template.MAX_BYTES - 1;
    assertThat(error(cfg("<{{payload}}>"), JSON.writeValueAsString("a".repeat(n))))
        .isEqualTo(
            "The rendered text would be 1,048,577 bytes or more, over the size limit of 1.0 MB"
                + " (1,048,576 bytes): nothing was made. Insert less of the message, a part of a"
                + " large value rather than all of it.");
  }

  @Test
  void aValueInsertedManyTimesIsRefusedBeforeItIsBuilt() {
    StringBuilder items = new StringBuilder("[");
    for (int i = 0; i < 20_000; i++) items.append(i == 0 ? "" : ",").append("\"item").append(i).append('"');
    String template = "{{payload.items}}".repeat(20);
    assertThat(error(cfg(template), "{\"items\":" + items + "]}"))
        .startsWith("The rendered text would be ")
        .contains("over the size limit of 1.0 MB");
  }

  @Test
  void theSizeFoundBeforeIsTheSizeMade() throws Exception {
    String payload = "{\"s\":\"é€😀\",\"n\":-1.25e3,\"o\":{\"k\":[true,null,\"\\\"\"]},\"z\":null}";
    for (String t :
        List.of(
            "",
            "plain",
            "{{payload.s}}{{payload.n}}{{payload.o}}{{payload.z}}{{payload.none}}",
            "\\{{payload.s}} {{{payload.o}}} }} {{ payload.s }}",
            "ü {{payload}} ü",
            "{{tags}}{{priority}}")) {
      Message m = TestMessage.of(payload);
      long found = Template.renderedSize(t, m);
      assertThat(found).as(t).isEqualTo(Documents.utf8Size(Path.render(t, m)));
    }
  }

  @Test
  void theLiteralTextIsWhatRenderLeavesWithoutValues() {
    Message empty = TestMessage.of("{}");
    for (String t : List.of("a {{payload.x}} b", "\\{{x}} {{{payload.y}}} }}", "{ {x} {{payload.q}}{{payload.r}}"))
      assertThat(Template.literal(t)).as(t).isEqualTo(Path.render(t, empty));
  }

  // ---------------------------------------------------------------- the draft check

  static List<Problem> problems(Map<String, Object> config) throws Exception {
    Template.Config c = JSON.convertValue(config, Template.Config.class);
    return new Template().validate(c, null);
  }

  @Test
  void theDraftCheckNamesBadPathsUnclosedPlaceholdersAndAPathThatCannotBeWritten() throws Exception {
    assertThat(problems(cfg("Hi {{payload.name}}", "writeTo", "payload.message", "result", "JSON"))).isEmpty();
    assertThat(problems(cfg("Hi {{bad path}}")))
        .singleElement()
        .satisfies(p -> {
          assertThat(p.field()).isEqualTo("text");
          assertThat(p.message()).startsWith("Invalid path in {{bad path}}: ");
        });
    assertThat(problems(cfg("Hi {{payload.name")))
        .singleElement()
        .satisfies(p -> {
          assertThat(p.field()).isEqualTo("text");
          assertThat(p.message()).isEqualTo("The {{ at character 4 is not closed with }} (write \\{{ for {{ itself).");
        });
    assertThat(problems(cfg("x", "writeTo", "nonsense")))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("writeTo"));
    assertThat(problems(cfg("x", "writeTo", "history[1].payload")))
        .anySatisfy(p -> assertThat(p.message()).startsWith("Only payload, tags and priority can be written"));
    assertThat(problems(cfg("x", "result", "XML")))
        .singleElement()
        .satisfies(p -> assertThat(p.field()).isEqualTo("result"));
    assertThat(problems(cfg("")))
        .singleElement()
        .satisfies(p -> {
          assertThat(p.field()).isEqualTo("text");
          assertThat(p.message()).isEqualTo("Text is empty: the node writes empty text.");
        });
  }

  @Test
  void anUnclosedPlaceholderAtRunTimeGoesToTheErrorOutput() {
    // the draft check refuses it first; the handler says the same in words if it is ever reached
    Template.Config c = new Template.Config("Hi {{payload.name", null, null);
    assertThatThrownBy(() -> new Template().onMessage(TestMessage.of("{\"name\":\"Ada\"}"), new TestHost<>(c)))
        .isInstanceOf(NodeError.class)
        .hasMessage("Text: Unclosed '{{' in text");
  }

  // ---------------------------------------------------------------- simulate and facts

  @Test
  void simulateShowsTheRenderedText() {
    SimulationResult r =
        NodeTester.run(
            Template.class,
            "{\"text\":\"{\\\"to\\\": \\\"{{payload.name}}\\\"}\",\"result\":\"JSON\"}",
            "{\"name\":\"Ada\"}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).singleElement().satisfies(o -> {
      assertThat(o.output()).isEqualTo("out");
      assertThat(o.message().payload().toString()).isEqualTo("{\"to\":\"Ada\"}");
    });
    assertThat(r.logLines()).anySatisfy(l -> assertThat(l.text()).isEqualTo("Rendered text: {\"to\": \"Ada\"}"));
  }

  @Test
  void simulateShowsTheRenderedTextWhenItIsNotJson() {
    SimulationResult r =
        NodeTester.run(Template.class, "{\"text\":\"{{payload.name}}\",\"result\":\"JSON\"}", "{\"name\":\"Ada\"}");
    assertThat(r.logLines()).anySatisfy(l -> assertThat(l.text()).isEqualTo("Rendered text: Ada"));
    assertThat(r.outputs()).singleElement().satisfies(o -> assertThat(o.output()).isEqualTo("error"));
  }

  @Test
  void aNodeThatIsNotSimulatedLogsNothing() {
    try (NodeHarness h = node(cfg("x"))) {
      h.send(JSON.readTree("{}"), Set.of(), null);
      h.next("out");
      assertThat(h.log()).noneMatch(l -> l.contains("Rendered text"));
    }
  }

  @Test
  void itDeclaresNoFacts() throws Exception {
    assertThat(FactsTest.facts(Template.class, "{\"text\":\"{{payload.tag}}\",\"writeTo\":\"tags\"}")).isEqualTo(Facts.none());
    assertThat(FactsTest.facts(Template.class, "{}").has(Fact.mayDrop())).isFalse();
  }
}
