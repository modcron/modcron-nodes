// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The HTML Extract node on small pages saved as fixtures, and on text and attachments. */
class HtmlExtractTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static String fixture(String name) {
    try (var in = HtmlExtractTest.class.getResourceAsStream("html/" + name)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }

  /** A row of the Extractions setting: name, selector, what, all matches, required. */
  static Map<String, Object> row(String name, String selector, String what, boolean many, boolean required) {
    return Map.of("name", name, "selector", selector, "what", what, "many", many, "required", required);
  }

  static Map<String, Object> row(String name, String selector, String what) {
    return row(name, selector, what, false, false);
  }

  static Map<String, Object> rows(Object... rows) {
    return Map.of("extractions", List.of(rows));
  }

  static NodeHarness node(Map<String, Object> config, Object... kv) {
    Map<String, Object> all = new java.util.HashMap<>(config);
    all.putAll(FileReadTest.config(kv));
    return NodeHarness.of(HtmlExtract.class).config(all).start();
  }

  static JsonNode extract(String html, Map<String, Object> config, Object... kv) {
    try (var h = node(config, kv)) {
      h.send(JSON.valueToTree(html), Set.of(), null);
      return h.next("out").payload();
    }
  }

  static String refusal(String html, Map<String, Object> config, Object... kv) {
    try (var h = node(config, kv)) {
      h.send(JSON.valueToTree(html), Set.of(), null);
      return h.nextError().error().what();
    }
  }

  // ---------------------------------------------------------------- a news article

  @Test
  void aNewsArticleGivesItsHeadlineAuthorDateAndParagraphs() {
    JsonNode v =
        extract(
            fixture("news-article.html"),
            rows(
                row("headline", "h1.headline", "text"),
                row("author", ".byline a[rel=author]", "text"),
                row("authorPage", ".byline a[rel=author]", "attribute href"),
                row("published", "time", "attribute datetime"),
                row("paragraphs", "article > p:not(.byline):not(.related)", "text", true, false),
                row("tags", "ul.tags li", "text", true, false),
                row("canonical", "link[rel=canonical]", "attribute href"),
                row("links", "a", "count")));
    assertThat(v.get("headline").asString()).isEqualTo("Harbour tunnel opens a year early");
    assertThat(v.get("author").asString()).isEqualTo("Priya Nair");
    assertThat(v.get("authorPage").asString()).isEqualTo("/people/priya-nair");
    assertThat(v.get("published").asString()).isEqualTo("2026-12-03T07:30:00Z");
    assertThat(v.get("paragraphs")).hasSize(2);
    assertThat(v.get("paragraphs").get(0).asString())
        .isEqualTo(
            "The long-awaited harbour tunnel opened to traffic on Thursday, twelve months ahead of schedule and under budget.");
    assertThat(v.get("paragraphs").get(1).asString())
        .isEqualTo("\u201cWe expected delays,\u201d said the project director. \u201cWe got the opposite.\u201d");
    assertThat(v.get("tags").toString()).isEqualTo("[\"transport\",\"harbour\",\"infrastructure\"]");
    assertThat(v.get("canonical").asString()).isEqualTo("https://news.example.org/2026/12/03/harbour-tunnel-opens");
    assertThat(v.get("links").asInt()).isEqualTo(6);
  }

  @Test
  void aScriptIsNeverRunAndItsTextIsNotPageText() {
    JsonNode v =
        extract(
            fixture("news-article.html"),
            rows(row("heads", "h1", "text", true, false), row("script", "script", "html"), row("body", "body", "text")));
    assertThat(v.get("heads")).hasSize(1);
    assertThat(v.get("script").asString()).contains("document.write");
    assertThat(v.get("body").asString()).doesNotContain("from a script").doesNotContain("dataLayer");
  }

  // ---------------------------------------------------------------- a table-heavy page

  @Test
  void aTableGivesItsRowsAndCells() {
    JsonNode v =
        extract(
            fixture("prices-table.html"),
            rows(
                row("regions", "#prices tbody tr td:nth-child(1)", "text", true, false),
                row("petrol", "#prices tbody tr td:nth-child(2)", "text", true, false),
                row("rows", "#prices tbody tr", "count"),
                row("allTables", "table", "count"),
                row("caption", "caption", "text"),
                row("headers", "th", "text", true, false),
                row("up", "td.up", "text", true, false),
                row("average", "tfoot td:nth-child(2)", "text"),
                row("highlight", "tr.highlight a", "attribute href")));
    assertThat(v.get("regions").toString())
        .isEqualTo("[\"North East\",\"North West\",\"London\",\"Scotland\",\"Wales\"]");
    assertThat(v.get("petrol").toString()).isEqualTo("[\"138.9\",\"139.4\",\"142.0\",\"140.7\",\"139.9\"]");
    assertThat(v.get("rows").asInt()).isEqualTo(5);
    assertThat(v.get("allTables").asInt()).isEqualTo(2);
    assertThat(v.get("caption").asString()).isEqualTo("Week 48");
    assertThat(v.get("headers").toString()).isEqualTo("[\"Region\",\"Petrol\",\"Diesel\",\"Change\"]");
    assertThat(v.get("up").toString()).isEqualTo("[\"+0.3\",\"+0.1\"]");
    assertThat(v.get("average").asString()).isEqualTo("140.2");
    assertThat(v.get("highlight").asString()).isEqualTo("/regions/london");
  }

  // ---------------------------------------------------------------- a product list

  @Test
  void aProductListSplitsIntoOneMessageForEachProduct() {
    try (var h =
        node(
            rows(
                row("sku", "li", "attribute data-sku"),
                row("name", "a.name", "text"),
                row("price", ".price", "text"),
                row("url", "a.name", "attribute abs:href"),
                row("image", "img", "attribute src"),
                row("inStock", ".stock.in", "count")),
            "splitOn", "ul.products > li.product")) {
      h.send(JSON.valueToTree(fixture("product-list.html")), Set.of("shop"), null);
      List<Message> parts = new ArrayList<>();
      for (int i = 0; i < 4; i++) parts.add(h.next("out"));
      assertThat(parts.get(0).payload().toString())
          .isEqualTo(
              "{\"sku\":\"K-100\",\"name\":\"Classic kettle 1.7 L\",\"price\":\"£24.99\","
                  + "\"url\":\"https://shop.example.net/kitchen/kettle-100\",\"image\":\"img/k100.jpg\",\"inStock\":1}");
      assertThat(parts.get(1).payload().get("url").asString()).isEqualTo("https://shop.example.net/kitchen/kettle-205");
      assertThat(parts.get(1).payload().get("inStock").asInt()).isZero();
      assertThat(parts.get(2).payload().get("url").asString()).isEqualTo("https://shop.example.net/kitchen/kettle-310");
      assertThat(parts.get(3).payload().get("image").isNull()).isTrue();
      for (int i = 0; i < 4; i++) {
        var mark = SplitParts.find(parts.get(i));
        assertThat(mark.depth()).isEqualTo(1);
        assertThat(mark.index()).isEqualTo(i);
        assertThat(mark.count()).isEqualTo(4);
        assertThat(mark.kind()).isEqualTo("array");
        assertThat(parts.get(i).tags()).contains("shop");
      }
    }
  }

  @Test
  void withThePageNotKeptAPartDoesNotCarryThePageItWasCutFrom() throws Exception {
    String page = "<ul><li>one</li><li>two</li></ul>";
    var rowsOf = List.of(new HtmlExtract.Extraction("t", "li", "text", false, false));
    var in = TestMessage.of("{\"page\":\"" + page + "\",\"id\":3}");
    java.util.function.BiFunction<String, Boolean, List<Message>> run =
        (result, keep) -> {
          try {
            var c =
                new HtmlExtract.Config(
                    "payload.page", null, null, rowsOf, result, null, "li", null, null, null, keep);
            return new HtmlExtract()
                .onMessage(in, new TestHost<>(c)).emissions().stream()
                    .map(com.modcron.node.Outputs.Emission::message)
                    .toList();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        };
    var off = run.apply("payload.row", false);
    assertThat(off).hasSize(2);
    for (var m : off) {
      assertThat(m.payload().has("page")).isFalse();
      assertThat(m.payload().get("id").asInt()).isEqualTo(3);
    }
    assertThat(off.get(1).payload().get("row").get("t").asString()).isEqualTo("two");
    // a saved node (no setting) and "on" keep the page, as before
    for (Boolean keep : new Boolean[] {null, true}) {
      assertThat(run.apply("payload.row", keep).get(0).payload().get("page").asString())
          .isEqualTo(page);
    }
    // the result written where the page was replaces it, whatever the setting
    for (Boolean keep : new Boolean[] {null, true, false}) {
      assertThat(run.apply("payload.page", keep).get(0).payload().get("page").get("t").asString())
          .isEqualTo("one");
    }
    // without Split on the page stays even with the setting off
    var single =
        new HtmlExtract.Config(
            "payload.page", null, null, rowsOf, "payload.row", null, null, null, null, null, false);
    var q = new HtmlExtract().onMessage(in, new TestHost<>(single));
    assertThat(q.emissions().getFirst().message().payload().has("page")).isTrue();
  }

  @Test
  void theSettingIsOnForSavedNodesAndOffForNewOnes() {
    var field =
        java.util.Arrays.stream(HtmlExtract.Config.class.getRecordComponents())
            .filter(c -> c.getName().equals("keepHtml"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class);
    assertThat(field.defaultValue()).isEqualTo("true");
    assertThat(field.newNodeValue()).isEqualTo("false");
  }

  @Test
  void theMessagesOfSplitOnAreSentOnAsTheFlowBehindHasRoom() throws Exception {
    StringBuilder html = new StringBuilder("<ul>");
    for (int i = 0; i < 300; i++) {
      html.append("<li>item ").append(i).append("</li>");
    }
    html.append("</ul>");
    var config =
        new HtmlExtract.Config(
            null,
            null,
            null,
            List.of(new HtmlExtract.Extraction("t", "li", "text", false, false)),
            null,
            null,
            "li",
            null,
            null,
            null,
            null);
    var in = TestMessage.of("\"" + html + "\"");
    var o = new HtmlExtract().onMessage(in, new TestHost<>(config));
    assertThat(o.isAsRoomAllows()).isTrue();
    assertThat(o.emissions()).hasSize(300);
    for (int i = 0; i < 300; i++) {
      var part = o.emissions().get(i).message();
      assertThat(o.emissions().get(i).output()).isEqualTo("out");
      assertThat(part.payload().get("t").asString()).isEqualTo("item " + i);
      assertThat(SplitParts.find(part).index()).isEqualTo(i);
      assertThat(SplitParts.find(part).count()).isEqualTo(300);
    }
  }

  @Test
  void withoutSplitOnTheOneResultIsNotSentOnAsTheFlowBehindHasRoom() throws Exception {
    var config =
        new HtmlExtract.Config(
            null,
            null,
            null,
            List.of(new HtmlExtract.Extraction("t", "li", "text", false, false)),
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    var o = new HtmlExtract().onMessage(TestMessage.of("\"<li>a</li>\""), new TestHost<>(config));
    assertThat(o.isAsRoomAllows()).isFalse();
    assertThat(o.emissions()).hasSize(1);
  }

  @Test
  void aSplitPageWithNoMatchSendsNothing() {
    try (var h = node(rows(row("t", "a", "text")), "splitOn", "li.nothing-like-this")) {
      h.send(JSON.valueToTree(fixture("product-list.html")), Set.of(), null);
      h.expectNothing(java.time.Duration.ofMillis(300));
    }
  }

  // ---------------------------------------------------------------- malformed HTML

  @Test
  void malformedHtmlIsReadTheWayABrowserReadsIt() {
    JsonNode v =
        extract(
            fixture("malformed.html"),
            rows(
                row("title", "title", "text"),
                row("heading", "h1", "text"),
                row("phone", "a[href^=tel]", "attribute href"),
                row("email", "a[href^=mailto]", "attribute href"),
                row("cells", "td", "text", true, false),
                row("bold", "b", "text"),
                row("divs", "div", "count")));
    assertThat(v.get("title").asString()).startsWith("Old page");
    assertThat(v.get("heading").asString()).startsWith("Contact us");
    assertThat(v.get("phone").asString()).isEqualTo("tel:+441234567890");
    assertThat(v.get("email").asString()).isEqualTo("mailto:hello@example.org");
    assertThat(v.get("cells").toString()).isEqualTo("[\"Cell one\",\"Cell two\",\"Cell three\",\"Cell four\"]");
    assertThat(v.get("bold").asString()).isEqualTo("Mon–Fri 9–5");
    assertThat(v.get("divs").asInt()).isEqualTo(2);
  }

  // ---------------------------------------------------------------- every "what"

  static final String SNIPPET =
      "<div id=\"a\" class=\"box\" data-n=\"7\"><p>Some <b>bold</b>\n   and   text</p><a href=\"/x?y=1\">link</a><a>bare</a></div>";

  @Test
  void textHtmlOuterHtmlAttributeAndCount() {
    JsonNode v =
        extract(
            SNIPPET,
            rows(
                row("text", "#a", "text"),
                row("defaulted", "#a", ""),
                row("html", "#a p", "html"),
                row("outer", "#a p", "outer-html"),
                row("attr", "#a", "attribute data-n"),
                row("class", "#a", "attribute class"),
                row("count", "#a *", "count"),
                row("countMany", "#a *", "count", true, false)));
    assertThat(v.get("text").asString()).isEqualTo("Some bold and text linkbare");
    assertThat(v.get("defaulted").asString()).isEqualTo("Some bold and text linkbare");
    assertThat(v.get("html").asString()).isEqualTo("Some <b>bold</b> and text");
    assertThat(v.get("outer").asString()).isEqualTo("<p>Some <b>bold</b> and text</p>");
    assertThat(v.get("attr").asString()).isEqualTo("7");
    assertThat(v.get("class").asString()).isEqualTo("box");
    assertThat(v.get("count").asInt()).isEqualTo(4);
    assertThat(v.get("countMany").asInt()).as("count is a number, with or without all matches").isEqualTo(4);
  }

  @Test
  void keepWhitespaceLeavesTheTextAsThePageHasIt() {
    JsonNode v =
        extract(
            SNIPPET,
            rows(row("text", "#a p", "text"), row("html", "#a p", "html")),
            "keepWhitespace",
            true);
    assertThat(v.get("text").asString()).isEqualTo("Some bold\n   and   text");
    assertThat(v.get("html").asString()).isEqualTo("Some <b>bold</b>\n   and   text");
  }

  @Test
  void nothingMatchingGivesNullOrAnEmptyListOrZero() {
    JsonNode v =
        extract(
            SNIPPET,
            rows(
                row("one", "#none", "text"),
                row("many", "#none", "text", true, false),
                row("count", "#none", "count"),
                row("noAttribute", "#a p", "attribute href"),
                row("someAttributes", "a", "attribute href", true, false)));
    assertThat(v.get("one").isNull()).isTrue();
    assertThat(v.get("many").toString()).isEqualTo("[]");
    assertThat(v.get("count").asInt()).isZero();
    assertThat(v.get("noAttribute").isNull()).isTrue();
    assertThat(v.get("someAttributes").toString()).isEqualTo("[\"/x?y=1\",null]");
  }

  // ---------------------------------------------------------------- absolute URLs

  @Test
  void absHrefUsesTheBaseUrlSetOrTemplatedFromTheMessage() {
    JsonNode v =
        extract(
            SNIPPET,
            rows(row("plain", "a", "attribute href"), row("abs", "a", "attribute abs:href", true, false)),
            "baseUrl",
            "https://example.org/shop/list");
    assertThat(v.get("plain").asString()).isEqualTo("/x?y=1");
    assertThat(v.get("abs").toString()).isEqualTo("[\"https://example.org/x?y=1\",null]");
    try (var h = node(rows(row("abs", "a", "attribute abs:href")), "baseUrl", "{{payload.url}}", "property", "payload.html")) {
      h.send(JSON.valueToTree(Map.of("url", "https://other.example.net/a/b/", "html", "<a href=\"c\">x</a>")), Set.of(), null);
      assertThat(h.next("out").payload().get("abs").asString()).isEqualTo("https://other.example.net/a/b/c");
    }
  }

  @Test
  void aBaseElementInThePageIsUsedWhenThereIsNoBaseUrl() {
    JsonNode v =
        extract(
            fixture("product-list.html"),
            rows(row("abs", "a.name", "attribute abs:href", true, false)));
    assertThat(v.get("abs").get(0).asString()).isEqualTo("https://shop.example.net/kitchen/kettle-100");
  }

  @Test
  void aBaseUrlThatIsNotAnAddressIsRefusedInWords() {
    try (var h = node(rows(row("a", "a", "text")), "baseUrl", "{{payload.url}}")) {
      h.send(JSON.valueToTree(Map.of("url", "example.org/page")), Set.of(), null);
      assertThat(h.nextError().error().what()).contains("The Base URL 'example.org/page' is not an absolute address");
    }
  }

  // ---------------------------------------------------------------- required

  @Test
  void aRequiredRowThatMatchesNothingGoesToTheErrorOutputNamingTheSelector() {
    String what =
        refusal(SNIPPET, rows(row("title", "h1.title", "text", false, true)));
    assertThat(what)
        .isEqualTo(
            "The selector 'h1.title' of the required extraction 'title' matched nothing in the text at payload.");
    assertThat(refusal(SNIPPET, rows(row("t", "h2", "text", true, true)))).contains("'h2'").contains("matched nothing");
    assertThat(refusal(SNIPPET, rows(row("t", "h2", "count", false, true)))).contains("'h2'").contains("matched nothing");
    assertThat(refusal(SNIPPET, rows(row("t", "#a p", "attribute href", false, true))))
        .contains("'#a p'")
        .contains("has no attribute href");
  }

  @Test
  void aRequiredRowThatMatchesIsRead() {
    assertThat(extract(SNIPPET, rows(row("t", "#a", "text", false, true))).get("t").asString()).startsWith("Some");
  }

  // ---------------------------------------------------------------- where it is read and written

  @Test
  void theResultIsWrittenAtResultPathAndTheRestOfThePayloadKept() {
    try (var h = node(rows(row("b", "b", "text")), "property", "payload.html", "resultPath", "payload.found")) {
      h.send(JSON.valueToTree(Map.of("id", 5, "html", SNIPPET)), Set.of(), null);
      Message out = h.next("out");
      assertThat(out.payload().get("id").asInt()).isEqualTo(5);
      assertThat(out.payload().get("found").toString()).isEqualTo("{\"b\":\"bold\"}");
      assertThat(out.payload().get("html").asString()).isEqualTo(SNIPPET);
    }
  }

  @Test
  void anAttachmentIsReadWithTheCharsetOfItsContentType() {
    String html = "<html><body><p>Müller & Söhne – 5 €</p></body></html>";
    Charset w = Charset.forName("windows-1252");
    try (var h = node(rows(row("p", "p", "text")))) {
      h.send(h.message("{\"file\":\"x\"}").withAttachment("page.html", "text/html; charset=windows-1252", html.getBytes(w)));
      Message out = h.next("out");
      assertThat(out.payload().get("p").asString()).isEqualTo("Müller & Söhne – 5 €");
      assertThat(out.attachments()).as("the attachment read is removed").isEmpty();
    }
  }

  @Test
  void aMetaCharsetIsUsedWhenTheContentTypeSaysNothing() {
    String html = "<html><head><meta charset=\"iso-8859-1\"></head><body><p>Müller Söhne</p></body></html>";
    try (var h = node(rows(row("p", "p", "text")))) {
      h.send(h.message("null").withAttachment("page.html", "text/html", html.getBytes(StandardCharsets.ISO_8859_1)));
      assertThat(h.next("out").payload().get("p").asString()).isEqualTo("Müller Söhne");
    }
  }

  @Test
  void withoutAnyCharsetAnAttachmentIsUtf8AndEncodingSetsIt() {
    try (var h = node(rows(row("p", "p", "text")))) {
      h.send(h.message("null").withAttachment("p.html", "text/html", "<p>Zoë – €</p>".getBytes(StandardCharsets.UTF_8)));
      assertThat(h.next("out").payload().get("p").asString()).isEqualTo("Zoë – €");
    }
    try (var h = node(rows(row("p", "p", "text")), "encoding", "Windows-1252")) {
      h.send(h.message("null").withAttachment("p.html", "text/html", "<p>Zoë</p>".getBytes(Charset.forName("windows-1252"))));
      assertThat(h.next("out").payload().get("p").asString()).isEqualTo("Zoë");
    }
  }

  @Test
  void aNamedAttachmentIsReadEvenWhenThePayloadIsText() {
    try (var h = node(rows(row("p", "p", "text")), "attachmentName", "b.html")) {
      h.send(
          h.message("\"<p>from text</p>\"")
              .withAttachment("a.html", "text/html", "<p>one</p>".getBytes(StandardCharsets.UTF_8))
              .withAttachment("b.html", "text/html", "<p>two</p>".getBytes(StandardCharsets.UTF_8)));
      Message out = h.next("out");
      assertThat(out.payload().get("p").asString()).isEqualTo("two");
      assertThat(out.attachments()).containsOnlyKeys("a.html");
    }
  }

  @Test
  void noHtmlAtTheProperty() {
    try (var h = node(rows(row("p", "p", "text")))) {
      h.send(JSON.valueToTree(Map.of("a", 1)), Set.of(), null);
      assertThat(h.nextError().error().what()).contains("The value at payload is not text").contains("HTML");
    }
    try (var h = node(rows(row("p", "p", "text")), "property", "payload.html")) {
      h.send(JSON.valueToTree(Map.of("a", 1)), Set.of(), null);
      assertThat(h.nextError().error().what()).contains("There is no HTML text at payload.html");
    }
  }

  @Test
  void aSelectorJsoupDoesNotReadIsRefusedWhenTheNodeIsChecked() {
    var problems = new HtmlExtract().validate(config(row("a", "a[", "text")), null);
    assertThat(problems).anySatisfy(p -> assertThat(p.message()).contains("The selector of 'a'").contains("is not a selector jsoup reads"));
    problems = new HtmlExtract().validate(config(row("a", "a", "attributes href")), null);
    assertThat(problems).anySatisfy(p -> assertThat(p.message()).contains("is not something to take"));
    problems = new HtmlExtract().validate(config(row("a", "a", "text"), row("a", "b", "text")), null);
    assertThat(problems).anySatisfy(p -> assertThat(p.message()).contains("used by two rows"));
    assertThat(new HtmlExtract().validate(config(row("a", "a", "text"), row("b", "a", "attribute abs:href", true, true)), null)).isEmpty();
  }

  @SafeVarargs
  static HtmlExtract.Config config(Map<String, Object>... rows) {
    List<HtmlExtract.Extraction> list = new ArrayList<>();
    for (var r : rows)
      list.add(
          new HtmlExtract.Extraction(
              (String) r.get("name"), (String) r.get("selector"), (String) r.get("what"), (Boolean) r.get("many"), (Boolean) r.get("required")));
    return new HtmlExtract.Config(null, null, null, list, null, null, null, null, null, null, null);
  }
}
