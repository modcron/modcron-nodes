// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The YAML node: reading, writing, round trips, several documents and attachments. */
class YamlTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static NodeHarness node(Object... kv) {
    return NodeHarness.of(Yaml.class).config(FileReadTest.config(kv)).start();
  }

  static JsonNode parsed(String yaml, Object... kv) {
    try (var h = node(kv)) {
      h.send(JSON.valueToTree(yaml), Set.of(), null);
      return h.next("out").payload();
    }
  }

  static String errorFor(String yaml, Object... kv) {
    try (var h = node(kv)) {
      h.send(JSON.valueToTree(yaml), Set.of(), null);
      return h.nextError().error().what();
    }
  }

  static String built(String json, Object... kv) {
    try (var h = node(kv)) {
      h.send(json);
      return h.next("out").payload().asString();
    }
  }

  // ---------------------------------------------------------------- parse

  @Test
  void mapsListsAndScalarsOfYaml12() {
    String yaml =
        """
        name: Ada
        age: 36
        pi: 3.5
        big: 12345678901234567890
        hex: 0x1F
        octal: 0o17
        exp: 1e3
        yes: true
        no: False
        nothing: null
        tilde: ~
        empty:
        quoted: "123"
        date: 2026-12-06
        list:
          - a
          - [b, c]
          - {d: 1}
        text: |
          line one
          line two
        folded: >
          one
          two
        """;
    JsonNode v = parsed(yaml);
    assertThat(v.toString())
        .isEqualTo(
            "{\"name\":\"Ada\",\"age\":36,\"pi\":3.5,\"big\":12345678901234567890,\"hex\":31,\"octal\":15,"
                + "\"exp\":1000.0,\"yes\":true,\"no\":false,\"nothing\":null,\"tilde\":null,\"empty\":null,"
                + "\"quoted\":\"123\",\"date\":\"2026-12-06\",\"list\":[\"a\",[\"b\",\"c\"],{\"d\":1}],"
                + "\"text\":\"line one\\nline two\\n\",\"folded\":\"one two\\n\"}");
  }

  @Test
  void yaml12DoesNotTurnYesNoOnOffIntoBooleans() {
    assertThat(parsed("a: yes\nb: no\nc: on\nd: off\ne: y\n").toString())
        .isEqualTo("{\"a\":\"yes\",\"b\":\"no\",\"c\":\"on\",\"d\":\"off\",\"e\":\"y\"}");
  }

  @Test
  void keysThatAreNumbersOrBooleansBecomeText() {
    assertThat(parsed("1: a\ntrue: b\n2.5: c\n").toString())
        .isEqualTo("{\"1\":\"a\",\"true\":\"b\",\"2.5\":\"c\"}");
  }

  @Test
  void infinityAndNotANumberStayAsTheTextYamlSpellsThem() {
    assertThat(parsed("a: .inf\nb: -.inf\nc: .nan\n").toString())
        .isEqualTo("{\"a\":\".inf\",\"b\":\"-.inf\",\"c\":\".nan\"}");
  }

  @Test
  void anchorsAndAliasesAreExpanded() {
    String yaml = "base: &b {x: 1, y: [1, 2]}\ncopy: *b\nname: &n Ada\nagain: *n\n";
    assertThat(parsed(yaml).toString())
        .isEqualTo(
            "{\"base\":{\"x\":1,\"y\":[1,2]},\"copy\":{\"x\":1,\"y\":[1,2]},\"name\":\"Ada\",\"again\":\"Ada\"}");
  }

  @Test
  void aMergeKeyIsReadAsTheEngineReadsIt() {
    assertThat(parsed("base: &b {x: 1, y: 2}\nother:\n  <<: *b\n  y: 3\n").get("other"))
        .isEqualTo(JSON.readTree("{\"x\":1,\"y\":3}"));
  }

  @Test
  void aTextThatLooksLikeASettingFromTheEnvironmentIsJustText() {
    assertThat(parsed("a: ${HOME}\nb: ${X:-y}\n").toString())
        .isEqualTo("{\"a\":\"${HOME}\",\"b\":\"${X:-y}\"}");
  }

  @Test
  void commentsAreLeftOut() {
    assertThat(parsed("# top\na: 1 # side\n# between\nb: 2\n").toString()).isEqualTo("{\"a\":1,\"b\":2}");
  }

  @Test
  void severalDocumentsAreAListOrRefused() {
    String yaml = "---\na: 1\n---\n- x\n- y\n---\nplain text\n";
    assertThat(parsed(yaml, "multipleDocuments", true).toString())
        .isEqualTo("[{\"a\":1},[\"x\",\"y\"],\"plain text\"]");
    assertThat(parsed("a: 1\n", "multipleDocuments", true).toString()).isEqualTo("[{\"a\":1}]");
    assertThat(errorFor(yaml))
        .isEqualTo(
            "The YAML in the text at payload has more than one document (another starts at line 3,"
                + " column 1): switch on Multiple documents to read them as a list.");
  }

  @Test
  void unsafeAndObjectBuildingTagsAreRefusedInWords() {
    assertThat(errorFor("a: !!java.lang.ProcessBuilder [[ls]]\n"))
        .startsWith("The YAML in the text at payload uses the tag tag:yaml.org,2002:java.lang.ProcessBuilder")
        .contains("which is refused")
        .contains("at line 1, column 4");
    assertThat(errorFor("a: !!python/object/apply:os.system [ls]\n")).contains("which is refused");
    assertThat(errorFor("a: !Custom {x: 1}\n")).contains("uses the tag !Custom, which is refused");
    assertThat(errorFor("a: !!binary aGVsbG8=\n")).contains("tag:yaml.org,2002:binary, which is refused");
    assertThat(errorFor("a: !!timestamp 2026-12-06\n")).contains("tag:yaml.org,2002:timestamp, which is refused");
    assertThat(errorFor("a: !!set {x, y}\n")).contains("which is refused");
    // the standard tags that name the same kinds as the plain forms are fine
    assertThat(parsed("a: !!str 12\nb: !!int '7'\nc: !!float 1\nd: !!bool true\n").toString())
        .isEqualTo("{\"a\":\"12\",\"b\":7,\"c\":1.0,\"d\":true}");
  }

  @Test
  void aKeyTwiceInOneMapIsRefused() {
    assertThat(errorFor("a: 1\nb: 2\na: 3\n"))
        .isEqualTo("The YAML in the text at payload has the key 'a' twice in one map at line 3, column 1.");
  }

  @Test
  void aKeyThatIsAListOrMapIsRefused() {
    assertThat(errorFor("? [a, b]\n: 1\n")).contains("a key must be text or a number").contains("at line 1, column 3");
  }

  @Test
  void errorsNameTheLineAndColumn() {
    String what = errorFor("a: 1\nb: [1, 2\nc: 3\n");
    assertThat(what).startsWith("The YAML in the text at payload is not valid at line ");
    assertThat(what).matches("The YAML in the text at payload is not valid at line \\d+, column \\d+: .+");
    String tab = errorFor("a:\n\t- b\n");
    assertThat(tab).contains("at line 2, column 1");
    assertThat(errorFor("a: 'unclosed\n")).contains("at line");
  }

  @Test
  void emptyTextHasNoDocument() {
    assertThat(errorFor("")).isEqualTo("The YAML in the text at payload has no document.");
    assertThat(errorFor("# only a comment\n")).isEqualTo("The YAML in the text at payload has no document.");
    assertThat(parsed("---\n").toString()).isEqualTo("null");
  }

  @Test
  void anAttachmentIsReadInUtf8OrUtf16() {
    try (var h = node("direction", "parse")) {
      Message m =
          h.message("{\"file\":\"x\"}")
              .withAttachment("c.yaml", "application/yaml", "name: Müller €\n".getBytes(StandardCharsets.UTF_8));
      h.send(m);
      Message out = h.next("out");
      assertThat(out.payload().toString()).isEqualTo("{\"name\":\"Müller €\"}");
      assertThat(out.attachments()).as("the attachment read is removed").isEmpty();
    }
    try (var h = node("direction", "parse")) {
      Message m =
          h.message("{}").withAttachment("c.yaml", "application/yaml", "a: €\n".getBytes(StandardCharsets.UTF_16));
      h.send(m);
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"a\":\"€\"}");
    }
    try (var h = node("direction", "parse")) { // a UTF-8 byte order mark
      byte[] bom = "\uFEFFa: 1\n".getBytes(StandardCharsets.UTF_8);
      h.send(h.message("{}").withAttachment("c.yaml", "application/yaml", bom));
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"a\":1}");
    }
  }

  @Test
  void theResultGoesToTheResultPath() {
    try (var h = node("property", "payload.raw", "resultPath", "payload.doc")) {
      h.send("{\"raw\":\"a: 1\",\"keep\":true}");
      assertThat(h.next("out").payload().toString())
          .isEqualTo("{\"raw\":\"a: 1\",\"keep\":true,\"doc\":{\"a\":1}}");
    }
  }

  // ---------------------------------------------------------------- build

  @Test
  void writesBlockStyleWithTheIndent() {
    String json = "{\"name\":\"Ada\",\"tags\":[\"a\",\"b\"],\"home\":{\"city\":\"Oslo\",\"geo\":{\"lat\":59.9}},\"n\":null,\"ok\":true}";
    assertThat(built(json, "direction", "build"))
        .isEqualTo(
            "name: Ada\n"
                + "tags:\n"
                + "- a\n"
                + "- b\n"
                + "home:\n"
                + "  city: Oslo\n"
                + "  geo:\n"
                + "    lat: 59.9\n"
                + "n: null\n"
                + "ok: true\n");
    assertThat(built("{\"a\":{\"b\":{\"c\":1}}}", "direction", "build", "indent", 4))
        .isEqualTo("a:\n    b:\n        c: 1\n");
  }

  @Test
  void textThatLooksLikeOtherThingsIsQuoted() {
    String yaml = built("{\"a\":\"123\",\"b\":\"true\",\"c\":\"null\",\"d\":\"x: y\",\"e\":\"\",\"f\":\"- z\",\"g\":\"line\\ntwo\"}", "direction", "build");
    assertThat(parsed(yaml).toString())
        .isEqualTo("{\"a\":\"123\",\"b\":\"true\",\"c\":\"null\",\"d\":\"x: y\",\"e\":\"\",\"f\":\"- z\",\"g\":\"line\\ntwo\"}");
  }

  @Test
  void roundTripsKeepTheValue() {
    String json =
        "{\"s\":\"é €\",\"i\":-5,\"big\":12345678901234567890,\"f\":2.25,\"b\":false,\"n\":null,"
            + "\"l\":[1,[2,3],{\"k\":\"v\"},[]],\"o\":{},\"t\":\"a\\nb\\n\",\"k y\":\"1\"}";
    String yaml = built(json, "direction", "build");
    assertThat(parsed(yaml)).isEqualTo(JSON.readTree(json));
    assertThat(parsed(built(json, "direction", "build", "indent", 7))).isEqualTo(JSON.readTree(json));
  }

  @Test
  void aListBecomesSeveralDocumentsWhenAsked() {
    String yaml = built("[{\"a\":1},[\"x\"],\"t\"]", "direction", "build", "multipleDocuments", true);
    assertThat(yaml).isEqualTo("a: 1\n---\n- x\n--- t\n");
    assertThat(parsed(yaml, "multipleDocuments", true).toString()).isEqualTo("[{\"a\":1},[\"x\"],\"t\"]");
    try (var h = node("direction", "build", "multipleDocuments", true)) {
      h.send("{\"a\":1}");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "Multiple documents is on, so the value at payload must be a list (it is an object): each item is written as a document.");
    }
  }

  @Test
  void autoParsesTextAndBuildsEverythingElse() {
    try (var h = node()) {
      h.send(JSON.valueToTree("a: 1\n"), Set.of(), null);
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"a\":1}");
      h.send("{\"a\":1}");
      assertThat(h.next("out").payload().asString()).isEqualTo("a: 1\n");
    }
  }

  @Test
  void buildingToAnAttachment() {
    try (var h = node("direction", "build", "outputTo", "attachment", "attachmentName", "o.yaml")) {
      h.send("{\"a\":\"é\"}");
      Message out = h.next("out");
      var a = out.attachments().get("o.yaml");
      assertThat(new String(a.copyBytes(), StandardCharsets.UTF_8)).isEqualTo("a: é\n");
      assertThat(a.contentType()).isEqualTo("application/yaml; charset=utf-8");
      assertThat(out.payload().get("size").asLong()).isEqualTo(a.size());
    }
  }

  @Test
  void aPathItCannotWriteToIsAProblemInTheDraftCheck() {
    var node = new Yaml();
    var cfg = new Yaml.Config(null, "error.what", null, null, null, null, null);
    assertThat(node.validate(cfg, null)).anyMatch(p -> p.field().equals("property"));
    assertThat(node.validate(new Yaml.Config(null, null, null, null, null, 1, null), null)).hasSize(1);
    assertThat(node.validate(new Yaml.Config(null, null, null, null, null, 10, null), null)).hasSize(1);
    assertThat(node.validate(new Yaml.Config(null, null, null, null, null, 4, null), null)).isEmpty();
  }
}
