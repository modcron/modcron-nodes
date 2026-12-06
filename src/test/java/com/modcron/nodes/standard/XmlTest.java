// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The XML node: reading, writing, round trips, namespaces and attachments. */
class XmlTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static NodeHarness node(Object... kv) {
    return NodeHarness.of(Xml.class).config(FileReadTest.config(kv)).start();
  }

  /** Sends text as the payload and returns what leaves by 'out'. */
  static Message run(NodeHarness h, String xml) {
    h.send(JSON.valueToTree(xml), java.util.Set.of(), null);
    return h.next("out");
  }

  static JsonNode parsed(String xml, Object... kv) {
    try (var h = node(kv)) {
      return run(h, xml).payload();
    }
  }

  static String error(NodeHarness h, Message in) {
    h.send(in);
    return h.nextError().error().what();
  }

  static String errorFor(String xml, Object... kv) {
    try (var h = node(kv)) {
      h.send(JSON.valueToTree(xml), java.util.Set.of(), null);
      return h.nextError().error().what();
    }
  }

  // ---------------------------------------------------------------- parse

  @Test
  void elementsAttributesAndRepeatsBecomeKeys() {
    JsonNode v =
        parsed(
            "<order id=\"7\"><item>a</item><item>b</item><note/><n>5</n></order>", "direction", "parse");
    assertThat(v.toString())
        .isEqualTo("{\"order\":{\"@id\":\"7\",\"item\":[\"a\",\"b\"],\"note\":\"\",\"n\":\"5\"}}");
  }

  @Test
  void textBesideAttributesOrChildrenGoesUnderTheTextKey() {
    assertThat(parsed("<a id=\"1\">hello</a>").toString())
        .isEqualTo("{\"a\":{\"@id\":\"1\",\"#text\":\"hello\"}}");
    assertThat(parsed("<p>Hello <b>big</b> world</p>").toString())
        .isEqualTo("{\"p\":{\"b\":\"big\",\"#text\":\"Hello  world\"}}");
    // the indentation between child elements is not text
    assertThat(parsed("<a>\n  <b>1</b>\n  <c>2</c>\n</a>").toString())
        .isEqualTo("{\"a\":{\"b\":\"1\",\"c\":\"2\"}}");
    assertThat(parsed("<a id=\"1\">hello</a>", "attributePrefix", "_", "textKey", "value").toString())
        .isEqualTo("{\"a\":{\"_id\":\"1\",\"value\":\"hello\"}}");
  }

  @Test
  void aTextOnlyElementKeepsItsTextExactly() {
    assertThat(parsed("<a>  two  spaces\n </a>").get("a").asString()).isEqualTo("  two  spaces\n ");
  }

  @Test
  void cdataEntitiesAndCharacterReferences() {
    assertThat(
            parsed("<a><![CDATA[1 < 2 & 3]]> &amp; &lt;b&gt; &#x41;&#x42; &quot;&apos;</a>")
                .get("a")
                .asString())
        .isEqualTo("1 < 2 & 3 & <b> AB \"'");
  }

  @Test
  void commentsAndInstructionsAreLeftOut() {
    assertThat(
            parsed("<?xml version=\"1.0\"?><!-- hi --><a><?x y?><b>1</b><!-- there --></a>").toString())
        .isEqualTo("{\"a\":{\"b\":\"1\"}}");
  }

  @Test
  void alwaysAsListMakesASingleElementAList() {
    assertThat(parsed("<r><i>1</i><j>2</j></r>", "alwaysAsList", List.of("i")).toString())
        .isEqualTo("{\"r\":{\"i\":[\"1\"],\"j\":\"2\"}}");
    assertThat(parsed("<r><i>1</i><i>2</i></r>", "alwaysAsList", List.of("i")).toString())
        .isEqualTo("{\"r\":{\"i\":[\"1\",\"2\"]}}");
  }

  @Test
  void namespacePrefixesAreKeptAsWrittenOrStripped() {
    String xml =
        "<ns:feed xmlns:ns=\"urn:x\" ns:v=\"2\"><ns:entry>1</ns:entry><other:e xmlns:other=\"urn:o\">2</other:e></ns:feed>";
    assertThat(parsed(xml).toString())
        .isEqualTo(
            "{\"ns:feed\":{\"@xmlns:ns\":\"urn:x\",\"@ns:v\":\"2\",\"ns:entry\":\"1\","
                + "\"other:e\":{\"@xmlns:other\":\"urn:o\",\"#text\":\"2\"}}}");
    assertThat(parsed(xml, "stripNamespaces", true).toString())
        .isEqualTo("{\"feed\":{\"@v\":\"2\",\"entry\":\"1\",\"e\":\"2\"}}");
  }

  @Test
  void strippingCanMakeTwoAttributesTheSameAndSaysSo() {
    assertThat(errorFor("<a xmlns:p=\"u\" xmlns:q=\"v\" p:id=\"1\" q:id=\"2\"/>", "stripNamespaces", true))
        .contains("two attributes that both become '@id'")
        .contains("line 1");
  }

  @Test
  void aByteOrderMarkAndSpacesBeforeTheDeclarationAreForgiven() {
    assertThat(parsed("\uFEFF \n<?xml version=\"1.0\"?><a>1</a>").toString()).isEqualTo("{\"a\":\"1\"}");
  }

  @Test
  void anAttachmentIsReadWithItsOwnEncoding() {
    String xml = "<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><name>Müller</name>";
    try (var h = node("direction", "parse")) {
      Message m =
          h.message("{\"file\":\"x\"}")
              .withAttachment("n.xml", "application/xml", xml.getBytes(StandardCharsets.ISO_8859_1));
      h.send(m);
      Message out = h.next("out");
      assertThat(out.payload().toString()).isEqualTo("{\"name\":\"Müller\"}");
      assertThat(out.attachments()).as("the attachment read is removed").isEmpty();
    }
    try (var h = node("direction", "parse")) {
      Message m =
          h.message("{}")
              .withAttachment(
                  "u.xml", "application/xml", "<a>€</a>".getBytes(StandardCharsets.UTF_16));
      h.send(m);
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"a\":\"€\"}");
    }
  }

  @Test
  void anAttachmentNamedInTheSettingsIsReadEvenWhenThePayloadIsText() {
    try (var h = node("attachmentName", "b.xml")) {
      Message m =
          h.message("\"<a>from text</a>\"")
              .withAttachment("a.xml", "text/xml", "<a>one</a>".getBytes(StandardCharsets.UTF_8))
              .withAttachment("b.xml", "text/xml", "<a>two</a>".getBytes(StandardCharsets.UTF_8));
      h.send(m);
      Message out = h.next("out");
      assertThat(out.payload().toString()).isEqualTo("{\"a\":\"two\"}");
      assertThat(out.attachments()).containsOnlyKeys("a.xml");
    }
  }

  @Test
  void severalAttachmentsNeedAName() {
    try (var h = node("direction", "parse")) {
      Message m =
          h.message("{}")
              .withAttachment("a.xml", "text/xml", "<a/>".getBytes(StandardCharsets.UTF_8))
              .withAttachment("b.xml", "text/xml", "<b/>".getBytes(StandardCharsets.UTF_8));
      assertThat(error(h, m)).contains("has 2 attachments (a.xml, b.xml): name the XML in Attachment name");
    }
  }

  @Test
  void theResultGoesToTheResultPathAndTheSourceStays() {
    try (var h = node("property", "payload.raw", "resultPath", "payload.doc")) {
      h.send("{\"raw\":\"<a>1</a>\",\"keep\":true}");
      Message out = h.next("out");
      assertThat(out.payload().toString())
          .isEqualTo("{\"raw\":\"<a>1</a>\",\"keep\":true,\"doc\":{\"a\":\"1\"}}");
    }
  }

  // ---------------------------------------------------------------- errors, in words

  @Test
  void notWellFormedNamesTheLineAndColumn() {
    String what = errorFor("<a>\n  <b>1</c>\n</a>");
    assertThat(what).startsWith("The XML in the text at payload is not well-formed at line 2, column");
    assertThat(what).contains("</b>");
  }

  @Test
  void emptyTextAndNoValueAreErrorsInWords() {
    assertThat(errorFor("")).contains("not well-formed");
    try (var h = node("direction", "parse")) {
      assertThat(error(h, h.message("{\"a\":1}"))).isEqualTo("The value at payload is not text (it is an object), so it is not read as XML.");
    }
    try (var h = node("direction", "parse", "property", "payload.x")) {
      assertThat(error(h, h.message("{\"a\":1}"))).isEqualTo("There is no XML text at payload.x.");
    }
  }

  // ---------------------------------------------------------------- build

  static String built(String json, Object... kv) {
    try (var h = node(kv)) {
      h.send(json);
      return h.next("out").payload().asString();
    }
  }

  static String buildError(String json, Object... kv) {
    try (var h = node(kv)) {
      h.send(json);
      return h.nextError().error().what();
    }
  }

  @Test
  void anObjectWithOneKeyIsItsOwnRoot() {
    assertThat(built("{\"order\":{\"@id\":\"7\",\"item\":[\"a\",\"b\"],\"note\":null,\"n\":5,\"ok\":true}}"))
        .isEqualTo("<order id=\"7\"><item>a</item><item>b</item><note/><n>5</n><ok>true</ok></order>");
  }

  @Test
  void severalKeysOrAScalarGoUnderTheRootElement() {
    assertThat(built("{\"a\":1,\"b\":2}")).isEqualTo("<root><a>1</a><b>2</b></root>");
    assertThat(built("{\"a\":1,\"b\":2}", "rootElement", "data")).isEqualTo("<data><a>1</a><b>2</b></data>");
    assertThat(built("{\"@id\":\"1\"}", "rootElement", "data")).isEqualTo("<data id=\"1\"/>");
    try (var h = node("direction", "build", "rootElement", "t")) {
      h.send(JSON.valueToTree("hello & bye"), java.util.Set.of(), null);
      assertThat(h.next("out").payload().asString()).isEqualTo("<t>hello &amp; bye</t>");
    }
    assertThat(built("5", "rootElement", "n")).isEqualTo("<n>5</n>");
  }

  @Test
  void textAndAttributesAreEscaped() {
    assertThat(built("{\"a\":{\"@t\":\"x\\\"y<&>\\n\",\"#text\":\"1 < 2 & \\\"3\\\" > 0\"}}"))
        .isEqualTo("<a t=\"x&quot;y&lt;&amp;&gt;&#xA;\">1 &lt; 2 &amp; \"3\" &gt; 0</a>");
  }

  @Test
  void prettyPrintAndTheDeclaration() {
    String json = "{\"o\":{\"@id\":\"1\",\"i\":[\"a\",{\"@k\":\"v\",\"#text\":\"b\"}],\"e\":{},\"s\":{\"t\":1}}}";
    assertThat(built(json, "prettyPrint", true, "declaration", true))
        .isEqualTo(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<o id=\"1\">\n"
                + "  <i>a</i>\n"
                + "  <i k=\"v\">b</i>\n"
                + "  <e/>\n"
                + "  <s>\n"
                + "    <t>1</t>\n"
                + "  </s>\n"
                + "</o>");
    assertThat(built(json, "declaration", true))
        .startsWith("<?xml version=\"1.0\" encoding=\"UTF-8\"?><o id=\"1\"><i>a</i>");
  }

  @Test
  void roundTripsKeepTheValue() {
    String xml =
        "<lib xmlns:x=\"urn:x\" name=\"A &amp; B\"><book id=\"1\" x:lang=\"de\"><t>One</t><t>Two</t></book>"
            + "<book id=\"2\"/><x:note>hi &lt;there&gt;</x:note></lib>";
    JsonNode first = parsed(xml);
    String again = built(first.toString(), "direction", "build");
    assertThat(parsed(again)).isEqualTo(first);
    // and the pretty version reads back the same
    String pretty = built(first.toString(), "direction", "build", "prettyPrint", true);
    assertThat(parsed(pretty)).isEqualTo(first);
  }

  @Test
  void autoParsesTextAndBuildsEverythingElse() {
    try (var h = node()) {
      h.send(JSON.valueToTree("<a>1</a>"), java.util.Set.of(), null);
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"a\":\"1\"}");
      h.send("{\"a\":\"1\"}");
      assertThat(h.next("out").payload().asString()).isEqualTo("<a>1</a>");
    }
  }

  @Test
  void buildingToAnAttachment() {
    try (var h = node("direction", "build", "outputTo", "attachment", "attachmentName", "o.xml")) {
      h.send("{\"a\":\"é\"}");
      Message out = h.next("out");
      var a = out.attachments().get("o.xml");
      assertThat(new String(a.copyBytes(), StandardCharsets.UTF_8)).isEqualTo("<a>é</a>");
      assertThat(a.contentType()).isEqualTo("application/xml; charset=utf-8");
      assertThat(out.payload().get("size").asLong()).isEqualTo(a.size());
    }
  }

  @Test
  void valuesThatCannotBeWrittenAreRefusedInWords() {
    assertThat(buildError("{\"a\":{\"b c\":1}}", "direction", "build"))
        .isEqualTo("'b c' cannot be an XML element name: start with a letter, _ or :, and use letters, digits, _ : . - after that.");
    assertThat(buildError("{\"r\":{\"a\":[[1]]}}", "direction", "build")).contains("a list inside a list");
    assertThat(buildError("[1,2]", "direction", "build")).contains("a list").contains("one");
    assertThat(buildError("{\"a\":\"x\\u0001y\"}", "direction", "build")).contains("U+0001");
    assertThat(buildError("{\"a\":{\"@x\":{\"y\":1}}}", "direction", "build")).contains("an attribute is one text");
    assertThat(buildError("{\"a\":{\"@1x\":\"v\"}}", "direction", "build")).contains("attribute name");
  }

  @Test
  void aPathItCannotWriteToIsAProblemInTheDraftCheck() {
    var node = new Xml();
    var cfg = new Xml.Config(null, "error.what", null, null, null, null, null, null, null, null, null, null);
    assertThat(node.validate(cfg, null)).anyMatch(p -> p.field().equals("property") && p.message().contains("Result path"));
    var ok = new Xml.Config(null, "error.what", "payload", null, null, null, null, null, null, null, null, null);
    assertThat(node.validate(ok, null)).isEmpty();
    var empty = new Xml.Config(null, null, null, null, "", "", null, null, null, null, null, null);
    assertThat(node.validate(empty, null)).hasSize(2);
  }
}
