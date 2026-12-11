// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.List;
import org.commonmark.Extension;
import org.commonmark.ext.gfm.strikethrough.StrikethroughExtension;
import org.commonmark.ext.gfm.tables.TablesExtension;
import org.commonmark.node.Node;
import org.commonmark.parser.Parser;
import org.commonmark.renderer.html.DefaultUrlSanitizer;
import org.commonmark.renderer.html.HtmlRenderer;
import org.commonmark.renderer.html.UrlSanitizer;

/**
 * Markdown to HTML for Transform: CommonMark with GitHub's tables and strikethrough
 * (commonmark-java, shaded). A parser and a renderer are made for each text, so nothing of the
 * library is kept in a static field.
 */
final class Markdown {
  private Markdown() {}

  /**
   * The longest Markdown text, in characters. Some shapes take time that grows with the square of a
   * paragraph's length (links among many emphasis marks, measured at about 3 s for 200,000
   * characters on one slow core), so the limit is well below what memory would allow.
   */
  static final int MAX_CHARS = 256 * 1024;

  /** {@link #MAX_CHARS} as the help writes it (a test keeps the two in step). */
  static final String MAX_CHARS_TEXT = "262,144";

  /** What converting takes per character, whatever it is. */
  static final int PER_CHAR = 8;

  /** What converting takes per character that may start a part of the document (a mark). */
  static final int PER_MARK = 128;

  /**
   * What converting this text takes: the parsed document, the HTML being built (with the builder's
   * spare room) and the HTML text. The document grows with the marks in the text, not its length:
   * measured after a collection (Serial, compressed pointers), plain prose took about 3.5 bytes a
   * character in all, and texts of nothing but short parts (*a* repeated; tables; nested lists;
   * links, code, strong and strikethrough mixed) 24 to 63, all of them under {@link #PER_CHAR} a
   * character plus {@link #PER_MARK} a mark.
   */
  static long estimate(String markdown) {
    long marks = 0;
    for (int i = 0; i < markdown.length(); i++) if (MARKS.indexOf(markdown.charAt(i)) >= 0) marks++;
    return 64 * 1024 + (long) PER_CHAR * markdown.length() + PER_MARK * marks;
  }

  /** Characters that may start or end a part of a Markdown document. */
  private static final String MARKS = "*_~`[]()|<>!#-+=\\&:\n";

  /** Addresses kept: http, https and mailto for links; data too for images (an inline picture). */
  private static final class Addresses implements UrlSanitizer {
    private final DefaultUrlSanitizer links =
        new DefaultUrlSanitizer(List.of("http", "https", "mailto"));
    private final DefaultUrlSanitizer images =
        new DefaultUrlSanitizer(List.of("http", "https", "mailto", "data"));

    @Override
    public String sanitizeLinkUrl(String url) {
      return links.sanitizeLinkUrl(url);
    }

    @Override
    public String sanitizeImageUrl(String url) {
      return images.sanitizeImageUrl(url);
    }
  }

  /** The HTML of a Markdown text; raw HTML in it is escaped unless allowed. */
  static String toHtml(String markdown, boolean allowHtml) {
    List<Extension> extensions = List.of(TablesExtension.create(), StrikethroughExtension.create());
    Parser parser = Parser.builder().extensions(extensions).build();
    HtmlRenderer renderer =
        HtmlRenderer.builder()
            .extensions(extensions)
            .escapeHtml(!allowHtml)
            .sanitizeUrls(!allowHtml)
            .urlSanitizer(new Addresses())
            .build();
    Node document = parser.parse(markdown);
    return renderer.render(document);
  }
}
