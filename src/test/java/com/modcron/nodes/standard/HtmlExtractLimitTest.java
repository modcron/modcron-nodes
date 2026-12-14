// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.HtmlExtractTest.JSON;
import static com.modcron.nodes.standard.HtmlExtractTest.row;
import static com.modcron.nodes.standard.HtmlExtractTest.rows;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.time.Duration;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * The HTML Extract node's limit tests: each is a small, plain page just past one limit, refused in
 * words, next to the page just inside it, which is read.
 */
class HtmlExtractLimitTest {
  static String refusal(String html, java.util.Map<String, Object> config, Object... kv) {
    return HtmlExtractTest.refusal(html, config, kv);
  }

  // ---------------------------------------------------------------- size

  /** A page of exactly this many bytes: a paragraph, padded with spaces. */
  static String pageOf(long bytes) {
    String p = "<p>x</p>";
    return p + " ".repeat((int) (bytes - p.length()));
  }

  @Test
  void limitTestOneByteOverTheDefaultSizeLimitIsRefusedAndTheLimitItselfIsRead() {
    long limit = HtmlExtract.DEFAULT_MAX_MIB * Sizes.MIB;
    assertThat(HtmlExtractTest.extract(pageOf(limit), rows(row("p", "p", "text"))).get("p").asString()).isEqualTo("x");
    assertThat(refusal(pageOf(limit + 1), rows(row("p", "p", "text"))))
        .isEqualTo(
            "The HTML in the text at payload is "
                + Sizes.count(limit + 1)
                + " bytes, over the size limit of "
                + Sizes.words(limit)
                + " ("
                + Sizes.count(limit)
                + " bytes).");
  }

  @Test
  void theDefaultSizeLimitOfTheFieldIsTheNodesDefault() {
    var field =
        java.util.Arrays.stream(HtmlExtract.Config.class.getRecordComponents())
            .filter(c -> c.getName().equals("maxMib"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class);
    assertThat(field.defaultValue()).isEqualTo(String.valueOf(HtmlExtract.DEFAULT_MAX_MIB));
  }

  @Test
  void limitTestTheSizeLimitIsSetInMibAndAnAttachmentIsCountedInBytes() {
    long limit = Sizes.MIB;
    assertThat(HtmlExtractTest.extract(pageOf(limit), rows(row("p", "p", "text")), "maxMib", 1).get("p").asString()).isEqualTo("x");
    assertThat(refusal(pageOf(limit + 1), rows(row("p", "p", "text")), "maxMib", 1))
        .contains("is 1,048,577 bytes, over the size limit of 1.0 MB");
    try (var h = HtmlExtractTest.node(rows(row("p", "p", "text")), "maxMib", 1)) {
      h.send(h.message("null").withAttachment("big.html", "text/html", pageOf(limit + 1).getBytes()));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The HTML in the attachment big.html is 1,048,577 bytes, over the size limit of 1.0 MB (1,048,576 bytes).");
    }
    try (var h = HtmlExtractTest.node(rows(row("p", "p", "text")), "maxMib", 1)) {
      h.send(h.message("null").withAttachment("ok.html", "text/html", pageOf(limit).getBytes()));
      assertThat(h.next("out").payload().get("p").asString()).isEqualTo("x");
    }
  }

  @Test
  void limitTestTheSizeLimitCannotBeSetOverSixtyFourMib() {
    var node = new HtmlExtract();
    var ok = new HtmlExtract.Config(null, null, null, HtmlExtractTest.config(row("a", "a", "text")).extractions(), null, null, null, null, null, 64, null);
    var over = new HtmlExtract.Config(null, null, null, ok.extractions(), null, null, null, null, null, 65, null);
    assertThat(node.validate(ok, null)).isEmpty();
    assertThat(node.validate(over, null)).anySatisfy(p -> assertThat(p.message()).isEqualTo("Choose 1 to 64 MB."));
  }

  // ---------------------------------------------------------------- depth

  /** Nested divs: html is level 1, body level 2, so n divs reach level n + 2. */
  static String nested(int divs) {
    return "<div>".repeat(divs) + "deep" + "</div>".repeat(divs);
  }

  @Test
  void limitTestOneLevelPastTheDepthLimitIsRefusedAndTheLimitItselfIsRead() {
    int divs = HtmlExtract.MAX_DEPTH - 2;
    assertThat(HtmlExtractTest.extract(nested(divs), rows(row("d", "div", "count"))).get("d").asInt()).isEqualTo(divs);
    assertThat(refusal(nested(divs + 1), rows(row("d", "div", "count"))))
        .isEqualTo("The HTML in the text at payload is nested deeper than 500 levels (the depth limit).");
  }

  @Test
  void limitTestAPageNestedFarPastTheDepthLimitIsRefusedAndNotMisread() {
    assertThat(refusal(nested(150_000), rows(row("d", "div", "count")))).contains("nested deeper than 500 levels");
  }

  // ---------------------------------------------------------------- matches

  @Test
  void limitTestOneMatchPastTheMatchLimitIsRefusedAndTheLimitItselfIsRead() {
    int max = HtmlExtract.MAX_MATCHES;
    String atLimit = "<i></i>".repeat(max);
    assertThat(HtmlExtractTest.extract(atLimit, rows(row("n", "i", "count"), row("all", "i", "text", true, false))).get("n").asInt()).isEqualTo(max);
    String over = "<i></i>".repeat(max + 1);
    for (String what : new String[] {"count", "text"}) {
      assertThat(refusal(over, rows(row("n", "i", what, true, false))))
          .isEqualTo(
              "The selector 'i' of 'n' matches more than 100,000 elements (the match limit) in the text at payload.");
    }
  }

  // ---------------------------------------------------------------- values

  /** A text of 1 MiB inside this many nested divs: each div's text is a copy of all of it. */
  static String nestedText(int divs) {
    return "<div>".repeat(divs) + "x".repeat((int) Sizes.MIB) + "</div>".repeat(divs);
  }

  @Test
  void limitTestValuesPastTheValuesLimitAreRefusedBeforeTheyAreBuiltAndFewerAreRead() {
    // Each value is counted at 4 bytes for each character of its span, before it is built, and what
    // was taken before stays counted at 2 bytes a character: 12 copies of 1 MiB come to 26 MiB at
    // most, 16 past the 32 MiB.
    assertThat(HtmlExtractTest.extract(nestedText(12), rows(row("all", "div", "text", true, false))).get("all").size()).isEqualTo(12);
    assertThat(refusal(nestedText(16), rows(row("all", "div", "text", true, false))))
        .isEqualTo(
            "The values of the selector 'div' of 'all' would come to more than 32 MB (the values limit, counted"
                + " before they are built) in the text at payload: nothing was taken. Narrow the selector, take a"
                + " smaller part (an attribute, or count), or split the page with Split on.");
  }

  // ---------------------------------------------------------------- most messages

  static String items(int n) {
    return "<ul>" + "<li>a</li>".repeat(n) + "</ul>";
  }

  @Test
  void limitTestOneMatchPastMostMessagesIsRefusedWithNothingSentAndTheLimitItselfIsSplit() {
    try (var h = HtmlExtractTest.node(rows(row("t", "li", "text")), "splitOn", "li")) {
      h.send(JSON.valueToTree(items(1_000)), Set.of(), null);
      for (int i = 0; i < 1_000; i++) assertThat(h.next("out", Duration.ofSeconds(10)).payload().get("t").asString()).isEqualTo("a");
      h.send(JSON.valueToTree(items(1_001)), Set.of(), null);
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "Split on 'li' matches more than 1,000 elements (Most messages): nothing was sent. Narrow the selector, or raise Most messages.");
      h.expectNothing(Duration.ofMillis(300));
    }
  }

  @Test
  void limitTestMostMessagesIsSetAndHasItsOwnLimits() {
    try (var h = HtmlExtractTest.node(rows(row("t", "li", "text")), "splitOn", "li", "mostMessages", 3)) {
      h.send(JSON.valueToTree(items(3)), Set.of(), null);
      for (int i = 0; i < 3; i++) h.next("out");
      h.send(JSON.valueToTree(items(4)), Set.of(), null);
      Message err = h.nextError();
      assertThat(err.error().what()).contains("more than 3 elements (Most messages)");
    }
    var rows = HtmlExtractTest.config(row("a", "a", "text")).extractions();
    var node = new HtmlExtract();
    assertThat(node.validate(new HtmlExtract.Config(null, null, null, rows, null, null, "li", 100_000, null, null, null), null)).isEmpty();
    assertThat(node.validate(new HtmlExtract.Config(null, null, null, rows, null, null, "li", 100_001, null, null, null), null))
        .anySatisfy(p -> assertThat(p.message()).isEqualTo("Choose 1 to 100,000 messages."));
    assertThat(node.validate(new HtmlExtract.Config(null, null, null, rows, null, null, "li", 0, null, null, null), null)).isNotEmpty();
  }
}
