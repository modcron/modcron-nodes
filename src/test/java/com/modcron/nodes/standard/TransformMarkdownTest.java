// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.NodeType;
import com.modcron.testing.NodeHarness;
import java.io.InputStream;
import java.net.URL;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Transform's markdown-to-html: CommonMark, tables, strikethrough, raw HTML, limits, licences. */
class TransformMarkdownTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static Map<String, Object> cfg(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    m.put("operation", "markdown-to-html");
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static String html(Map<String, Object> config, String markdown) {
    try (NodeHarness h = NodeHarness.of(Transform.class).config(config).start()) {
      h.send(JSON.getNodeFactory().stringNode(markdown), Set.of(), null);
      return h.next("out").payload().asString();
    }
  }

  static String html(String markdown) {
    return html(cfg(), markdown);
  }

  static String error(Map<String, Object> config, JsonNode payload) {
    try (NodeHarness h = NodeHarness.of(Transform.class).config(config).start()) {
      h.send(payload, Set.of(), null);
      Message e = h.nextError();
      assertThat(e.payload()).isEqualTo(payload);
      return e.error().what();
    }
  }

  @Test
  void commonMark() {
    assertThat(
            html(
                "# Title\n\n"
                    + "Some *words* and **more**, `code` and [a link](https://example.com).\n\n"
                    + "- one\n"
                    + "- two\n"))
        .isEqualTo(
            "<h1>Title</h1>\n"
                + "<p>Some <em>words</em> and <strong>more</strong>, <code>code</code> and <a"
                + " rel=\"nofollow\" href=\"https://example.com\">a link</a>.</p>\n"
                + "<ul>\n"
                + "<li>one</li>\n"
                + "<li>two</li>\n"
                + "</ul>\n");
  }

  @Test
  void tablesAndStrikethroughAsGitHubWritesThem() {
    assertThat(html("| a | b |\n|---|--:|\n| 1 | ~~2~~ |\n"))
        .isEqualTo(
            "<table>\n"
                + "<thead>\n"
                + "<tr>\n"
                + "<th>a</th>\n"
                + "<th align=\"right\">b</th>\n"
                + "</tr>\n"
                + "</thead>\n"
                + "<tbody>\n"
                + "<tr>\n"
                + "<td>1</td>\n"
                + "<td align=\"right\"><del>2</del></td>\n"
                + "</tr>\n"
                + "</tbody>\n"
                + "</table>\n");
  }

  @Test
  void rawHtmlIsShownAsTextUnlessAllowed() {
    String md = "Hi <b>there</b>\n\n<script>alert(1)</script>\n\n[x](javascript:alert(1))";
    assertThat(html(md))
        .isEqualTo(
            "<p>Hi &lt;b&gt;there&lt;/b&gt;</p>\n<p>&lt;script&gt;alert(1)&lt;/script&gt;</p>\n"
                + "<p><a rel=\"nofollow\" href=\"\">x</a></p>\n");
    assertThat(html(cfg("allowHtml", true), md))
        .isEqualTo(
            "<p>Hi <b>there</b></p>\n"
                + "<script>alert(1)</script>\n"
                + "<p><a href=\"javascript:alert(1)\">x</a></p>\n");
  }

  @Test
  void dataAddressesAreKeptForImagesOnly() {
    assertThat(
            html(
                "[d](data:text/html;base64,PGI+) ![i](data:image/png;base64,iVBO)"
                    + " [m](mailto:a@b.c)"))
        .isEqualTo(
            "<p><a rel=\"nofollow\" href=\"\">d</a> <img src=\"data:image/png;base64,iVBO\""
                + " alt=\"i\" /> <a rel=\"nofollow\" href=\"mailto:a@b.c\">m</a></p>\n");
    assertThat(html("[v](vbscript:x) [f](file:///etc/hosts) ![j](javascript:x)"))
        .isEqualTo(
            "<p><a rel=\"nofollow\" href=\"\">v</a> <a rel=\"nofollow\" href=\"\">f</a>"
                + " <img src=\"\" alt=\"j\" /></p>\n");
  }

  @Test
  void aTargetPathAndAnEmptyText() {
    try (NodeHarness h =
        NodeHarness.of(Transform.class)
            .config(cfg("sourcePath", "payload.md", "targetPath", "payload.html"))
            .start()) {
      h.send(JSON.readTree("{\"md\":\"_x_\"}"), Set.of(), null);
      assertThat(h.next("out").payload().toString())
          .isEqualTo("{\"md\":\"_x_\",\"html\":\"<p><em>x</em></p>\\n\"}");
    }
    assertThat(html("")).isEmpty();
  }

  @Test
  void aTextOverTheLimitOrNotTextIsRefusedInWords() {
    String over = "a".repeat(Markdown.MAX_CHARS + 1);
    assertThat(error(cfg(), JSON.getNodeFactory().stringNode(over)))
        .isEqualTo(
            "Cannot markdown-to-html the text at payload ("
                + Sizes.count(Markdown.MAX_CHARS + 1)
                + " characters): the most is "
                + Sizes.count(Markdown.MAX_CHARS)
                + " characters. Nothing was converted.");
    assertThat(error(cfg(), JSON.readTree("{\"a\":1}")))
        .isEqualTo("The value at payload is not text (it is an object)");
    assertThat(html("a".repeat(Markdown.MAX_CHARS))).hasSize(Markdown.MAX_CHARS + 8);
  }

  @Test
  void theEstimateCountsMarksNotLength() {
    assertThat(Markdown.estimate("plain words")).isEqualTo(64 * 1024 + Markdown.PER_CHAR * 11L);
    assertThat(Markdown.estimate("*a*\n"))
        .isEqualTo(64 * 1024 + Markdown.PER_CHAR * 4L + Markdown.PER_MARK * 3L);
  }

  @Test
  void theHelpStatesTheLimitAndTheSetting() {
    String help = Transform.class.getAnnotation(NodeType.class).description();
    assertThat(Markdown.MAX_CHARS_TEXT).isEqualTo(Sizes.count(Markdown.MAX_CHARS));
    assertThat(help)
        .contains("more than " + Sizes.count(Markdown.MAX_CHARS) + " characters is refused");
    assertThat(help).contains("Allow raw HTML");
  }

  /**
   * Each bundled commonmark-java jar's licence text is in META-INF/LICENSES/, as the library has
   * it.
   */
  @Test
  void theLicenceTextsTravelWithTheJar() throws Exception {
    for (String jar :
        new String[] {
          "commonmark", "commonmark-ext-gfm-tables", "commonmark-ext-gfm-strikethrough"
        }) {
      URL ours =
          getClass().getClassLoader().getResource("META-INF/LICENSES/" + jar + "-BSD-2-Clause.txt");
      assertThat(ours).as(jar).isNotNull();
      URL theirs =
          Collections.list(getClass().getClassLoader().getResources("META-INF/LICENSE.txt"))
              .stream()
              .filter(u -> u.toString().contains("/" + jar + "-"))
              .findFirst()
              .orElseThrow();
      try (InputStream a = ours.openStream();
          InputStream b = theirs.openStream()) {
        assertThat(new String(a.readAllBytes())).as(jar).isEqualTo(new String(b.readAllBytes()));
      }
    }
    URL notice =
        Collections.list(getClass().getClassLoader().getResources("META-INF/NOTICE")).stream()
            .filter(u -> u.toString().contains("/target/classes/"))
            .findFirst()
            .orElseThrow();
    try (InputStream n = notice.openStream()) {
      assertThat(new String(n.readAllBytes()))
          .contains(
              "commonmark-java 0.33.0 (org.commonmark:commonmark)",
              "(org.commonmark:commonmark-ext-gfm-tables)",
              "(org.commonmark:commonmark-ext-gfm-strikethrough)",
              "LICENSES/commonmark-BSD-2-Clause.txt");
    }
  }
}
