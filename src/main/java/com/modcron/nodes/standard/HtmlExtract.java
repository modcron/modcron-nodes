// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.nodes.Node;
import org.jsoup.parser.Parser;
import org.jsoup.select.Selector;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "html-extract",
    name = "HTML Extract",
    category = "data",
    icon = "code",
    simulateSafe = true,
    description =
        """
        Parses HTML it is given and pulls data out with CSS selectors. It never fetches: HTTP \
        Request does that (its answer's HTML is at `payload.body`), and File Read sends a file \
        as an attachment.

        ## Input

        The HTML is read from the text at Property (default payload) or from an attachment, as \
        text only: no script runs and nothing is loaded.

        Each extraction row has a name, a CSS selector (jsoup's syntax), what to take (text, \
        html, outer-html, attribute <name> such as attribute href, or count) and whether to \
        take the first match or all of them as a list.

        Encoding is read from the attachment's content type or the page's meta charset, else \
        UTF-8.

        ## Output

        The result is an object with a key for each row, written at Result path (default \
        payload). A row that matches nothing gives null (an empty list for all matches, 0 for \
        count).

        Base URL, with attribute abs:href, gives absolute addresses. Text is \
        whitespace-normalised unless Keep whitespace is on.

        Split on is a selector: each element it matches becomes its own message, carrying the \
        extractions run inside that element, marked as Split marks its parts so Join can put \
        them back.

        With Keep the HTML in each part off (the default for new nodes), a part does not carry \
        the HTML it was cut from, unless Result path is the HTML's own path; nodes saved before \
        the setting existed keep it.

        ## Limits

        A page over 2 MB (the default; at most 64 MB) is refused. The server reserves \
        working memory for the page's tags first, about 2 to 15 times its size, and says who \
        is using the memory.

        Other limits: HTML nested deeper than 500 levels, a selector matching more than \
        100,000 elements, Split on matching more than Most messages (1,000 by default), and \
        values that would come to more than 32 MB.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        Goes to the error output in words, with the message unchanged:

        - no HTML at Property;
        - HTML over the size limit (2 MB by default, at most 64 MB);
        - HTML nested deeper than 500 levels;
        - a selector matching more than 100,000 elements;
        - Split on matching more than Most messages (1,000 by default), when nothing is sent;
        - a row marked Required that matches nothing, naming its selector;
        - values that would come to more than 32 MB, counted before each is built, naming the \
        selector;
        - no working memory for the page (the server reserves for its tags first, about 2 to \
        15 times its size, and says who is using the memory).

        ## Good to know

        A large result is sent on a few messages at a time, as the nodes after it have room. The rest waits for as long as the nodes after it keep handling messages. If they handle none for the \
        result wait (the setting `modcron.inboxes.result-wait`, 30 seconds by default), the rest is not sent \
        and the message leaves by the error output, saying how many of how many were sent. If this node is \
        stopped or reset, or a deploy changes it, the wait ends at once and the rest is not sent in the \
        same way.

        It is safe to simulate.""")
public class HtmlExtract implements ProcessNode<HtmlExtract.Config> {
  /**
   * The default largest HTML, in MiB. At the smallest server (128 MB) a page of this size of table
   * rows takes about 29 MiB of working memory, which one node alone is given: of two at once, one
   * is read and the other waits for it ({@link WorkWait}); the old default of 8 MiB asked for about 114 MiB and
   * could never be given. Bigger servers may set it higher.
   */
  static final int DEFAULT_MAX_MIB = 2;

  /** The largest the HTML limit can be set to, in MiB. */
  static final int HARD_MAX_MIB = 64;

  /** The deepest nesting of elements read: html is level 1. */
  static final int MAX_DEPTH = 500;

  /** The most elements one selector may match. */
  static final int MAX_MATCHES = 100_000;

  /** The default for Most messages. */
  static final int DEFAULT_MOST_MESSAGES = 1_000;

  /**
   * What jsoup's tree takes, measured on pages of 8 MiB (the tree alone, in the same JVM as the
   * page's text): the smallest elements (<i>x</i> over and over) 117 MiB (14.7 times the page), a
   * list of items with links 62 MiB (7.7 times), and prose in paragraphs 17 MiB (2.2 times). It
   * follows the number of tags (a '<' each) far more than the size, so the estimate is the page
   * twice, once for the text of its nodes and once for slack, and this much for each '<'.
   */
  static final long BYTES_PER_TAG = 112;

  /**
   * The most the values of one message may come to, counted before each is built: 4 bytes for each
   * character of the element's own span (text, html and outer html are each at most about the
   * span; Java strings may take 2 bytes a character, and building one makes copies), plus what the
   * values already taken came to. Past it the message is refused in words, whatever the server's
   * memory.
   */
  static final long MAX_VALUES_BYTES = 32 * Sizes.MIB;

  /** The bytes counted for each character of the span an element's value is built from. */
  static final long BYTES_PER_SPAN_CHAR = 4;

  /** The least working memory a result is reserved. */
  static final long RESULT_BASE = 64 * Sizes.KIB;

  /** After the server's words, when a wait for working memory ran out. */
  private static final String HINT = "A lower Largest HTML (MB) asks for less.";

  /** What jsoup's parser needs besides the tree (its buffers). */
  static final long PARSER_BASE = 256 * Sizes.KIB;

  public record Config(
      @Field(
              intoMessage = true,
              label = "Property",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the HTML text is. For HTTP Request's answer use payload.body. With no text"
                      + " there, the message's only attachment is read (File Read sends a file as"
                      + " one).")
          String property,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              help =
                  "Read the HTML from this attachment, whatever Property has in it. The attachment read"
                      + " is removed from the message.")
          String attachmentName,
      @Field(
              label = "Encoding",
              kind = FieldKind.TEXT,
              defaultValue = "\"auto\"",
              help =
                  "For an attachment: auto takes it from the attachment's content "
                  + "type, or the page's meta charset, else UTF-8. Or a name such as "
                  + "UTF-8, Windows-1252, ISO-8859-1 or Shift_JIS.\n\n"
                  + "Text already is text: this does not apply to it.")
          String encoding,
      @Field(
              label = "Extractions",
              kind = FieldKind.ROWS,
              help =
                  "One row for each value to take out. The result is an object with a key for each"
                      + " Name.")
          List<Extraction> extractions,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the object of extracted values is written. Only payload, tags and"
                      + " priority can be written.")
          String resultPath,
      @Field(
              intoMessage = true,
              label = "Base URL",
              kind = FieldKind.TEXT,
              templates = true,
              help =
                  "The address the page came from, for attribute abs:href and abs:src to give"
                      + " absolute addresses. May use {{path}}, for example {{payload.url}}. Empty:"
                      + " the page's own base element, if it has one.")
          String baseUrl,
      @Field(
              label = "Split on",
              kind = FieldKind.TEXT,
              help =
                  "A CSS selector. Each element it matches becomes its own message, carrying the"
                      + " extractions run inside that element, marked so that Join can put them back"
                      + " (Join's Part path is the Result path). Empty: one message.")
          String splitOn,
      @Field(
              label = "Most messages",
              kind = FieldKind.NUMBER,
              defaultValue = "1000",
              showWhen = "splitOn!=",
              help =
                  "The most messages Split on may make, 1 to 100,000. More matches than this are"
                      + " refused in words and nothing is sent, never cut.")
          Integer mostMessages,
      @Field(
              label = "Keep whitespace",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Off: runs of spaces, tabs and line breaks in what is taken out become one space,"
                      + " and the ends are trimmed. On: the text is kept as the page has it.")
          Boolean keepWhitespace,
      @Field(
              label = "Largest HTML (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "2",
              help =
                  "The most HTML read, 1 to 64 MB (2 by default, which a server "
                  + "with 128 MB can read; a larger server may set it higher). Needs "
                  + "about 15 times the page's size in working memory.\n\n"
                  + "While it is processing, the server's working memory is reserved "
                  + "for the page's tree, 2 to 15 times its size by how many tags it "
                  + "has, so a small server refuses a large page in words.")
          Integer maxMib,
      @Field(
              label = "Keep the HTML in each part",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              newNodeValue = "false",
              help =
                  "Only with Split on, and when Result path is another path than Property.\n\n"
                  + "On: each part also carries the HTML text. Off: a part holds only its own "
                  + "result and the rest of the message.\n\n"
                  + "Keeping the HTML costs memory: every part is charged for a copy of the "
                  + "whole HTML. Nodes saved before this setting existed keep it on.")
          Boolean keepHtml) {}

  public record Extraction(
      @Field(
              label = "Name",
              kind = FieldKind.TEXT,
              required = true,
              help = "The key of the value in the result. Each name once.")
          String name,
      @Field(
              label = "Selector",
              kind = FieldKind.TEXT,
              required = true,
              help = "A CSS selector, for example h1, a[href], table.prices tr > td:nth-child(2).")
          String selector,
      @Field(
              label = "What",
              kind = FieldKind.TEXT,
              defaultValue = "\"text\"",
              help =
                  "text (default), html (inside the element), outer-html (with the element),"
                      + " attribute <name> (for example attribute href, or attribute abs:href for"
                      + " an absolute address), or count (how many elements match).")
          String what,
      @Field(
              label = "All matches",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = "Off: the first match. On: a list of all matches, in page order.")
          Boolean many,
      @Field(
              label = "Required",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "On: a page where this matches nothing goes to the error output, naming the"
                      + " selector. Off: the value is null (an empty list for all matches).")
          Boolean required) {}

  /** What a row takes: its kind and, for an attribute, its name. */
  record What(String kind, String attribute) {
    static What parse(String text) {
      String s = text == null ? "" : text.strip();
      if (s.isEmpty()) return new What("text", null);
      switch (s.toLowerCase(Locale.ROOT)) {
        case "text", "html", "outer-html", "count" -> {
          return new What(s.toLowerCase(Locale.ROOT), null);
        }
        default -> {}
      }
      if (s.regionMatches(true, 0, "attribute", 0, 9)
          && s.length() > 9
          && Character.isWhitespace(s.charAt(9))) {
        String name = s.substring(10).strip();
        if (!name.isEmpty()) return new What("attribute", name);
      }
      throw new IllegalArgumentException(
          "'"
              + s
              + "' is not something to take: use text, html, outer-html, count or attribute <name>"
              + " (for example attribute href).");
    }
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String property = Documents.blank(c.property()) ? "payload" : c.property();
    long maxBytes = maxBytes(c);
    List<Extraction> rows = c.extractions() == null ? List.of() : c.extractions();
    List<Compiled> compiled = compile(rows);
    int most = c.mostMessages() == null ? DEFAULT_MOST_MESSAGES : c.mostMessages();
    String splitOn = Documents.blank(c.splitOn()) ? null : c.splitOn().strip();
    String baseUri = baseUri(c, in);
    boolean keep = Boolean.TRUE.equals(c.keepWhitespace());

    Documents.Source src = Documents.source(in, property, c.attachmentName(), "HTML", maxBytes);
    long size = src.isAttachment() ? src.attachment().size() : Documents.utf8Size(src.text());

    // The page's tree needs the most, so it is asked for first and alone: the server gives one
    // reservation larger than its share to a node when nothing else is in use. Each value is
    // charged to it before it is built (see Extractor), and all of it is given back as soon as the
    // values are out of the tree; the result's is asked for then, separately, from what the values
    // came to.
    Tally tally = new Tally();
    List<ObjectNode> values;
    try (MemoryLease tree =
        WorkWait.reserve(host.memory(), treeEstimate(src, size), HINT)) {
      tally.lease = tree;
      tally.covered = 2 * size; // the part of the reservation meant for the values
      values = extract(src, c.encoding(), baseUri, compiled, keep, tally, splitOn, most);
    }
    // Left open on purpose: the engine gives it back once it has sent the messages. Closed here
    // when nothing is sent.
    MemoryLease result = WorkWait.reserve(host.memory(), Math.max(RESULT_BASE, tally.bytes), HINT);
    try {
      String path = Documents.blank(c.resultPath()) ? "payload" : c.resultPath();
      Message base = Documents.withoutRead(in, src);
      if (splitOn != null && !src.isAttachment() && c.keepHtml() != null && !c.keepHtml()) {
        // A part does not carry the HTML it was cut from, unless the part is written there.
        try {
          Path from = Path.parse(property);
          if (from.root().equals("payload") && !from.equals(Path.parse(path))) {
            base = from.write(base, null);
          }
        } catch (IllegalArgumentException e) {
          // a path that cannot be taken out is left as it is
        }
      }
      Outputs out;
      if (splitOn == null) {
        out = Outputs.to("out", Documents.write(base, path, "payload", values.getFirst()));
      } else {
        if (values.isEmpty()) {
          host.log().debug("Split on " + splitOn + " matched nothing");
          result.close();
          return Outputs.none();
        }
        List<Message> parts = new ArrayList<>(values.size());
        for (int i = 0; i < values.size(); i++) {
          Message part = Documents.write(base, path, "payload", values.get(i));
          parts.add(SplitParts.mark(part, in.id(), i, values.size(), "array", null));
        }
        out = Outputs.toAllAsRoomAllows("out", parts);
      }
      return out;
    } catch (NodeError | RuntimeException e) {
      result.close();
      throw e;
    }
  }

  /**
   * Parses the page and takes the values out. The document and the elements found are out of reach
   * when this returns, so that only the values are left to the garbage collector's keeping.
   */
  private static List<ObjectNode> extract(
      Documents.Source src,
      String encoding,
      String baseUri,
      List<Compiled> compiled,
      boolean keep,
      Tally tally,
      String splitOn,
      int most)
      throws NodeError {
    List<ObjectNode> values = new ArrayList<>();
    Document doc = parse(src, encoding, baseUri);
    checkDepth(doc, src.words());
    Extractor ex = new Extractor(compiled, keep, tally);
    if (splitOn == null) {
      values.add(ex.run(doc, src.words()));
    } else {
      List<Element> parts = parts(doc, splitOn, most);
      int n = 0;
      for (Element part : parts) {
        n++;
        values.add(ex.run(part, "match " + n + " of Split on in " + src.words()));
      }
    }
    return values;
  }

  /** The elements Split on matches, refused when there are more than the most messages. */
  private static List<Element> parts(Document doc, String selector, int most) throws NodeError {
    List<Element> found;
    try (Stream<Element> s = doc.selectStream(selector)) {
      found = s.limit((long) most + 1).toList();
    } catch (IllegalArgumentException | IllegalStateException e) {
      throw new NodeError("Split on '" + selector + "' is not a selector jsoup reads: " + e.getMessage(), e);
    }
    if (found.size() > most)
      throw new NodeError(
          "Split on '"
              + selector
              + "' matches more than "
              + Sizes.count(most)
              + " elements (Most messages): nothing was sent. Narrow the selector, or raise Most"
              + " messages.");
    return found;
  }

  /** A row with its what read and its selector checked. */
  record Compiled(Extraction row, What what, boolean many, boolean required) {}

  private static List<Compiled> compile(List<Extraction> rows) throws NodeError {
    List<Compiled> out = new ArrayList<>();
    for (Extraction r : rows) {
      if (r == null) continue;
      if (Documents.blank(r.name()) || Documents.blank(r.selector()))
        throw new NodeError("An extraction needs a name and a selector.");
      try {
        out.add(
            new Compiled(
                r,
                What.parse(r.what()),
                Boolean.TRUE.equals(r.many()),
                Boolean.TRUE.equals(r.required())));
      } catch (IllegalArgumentException e) {
        throw new NodeError("Extraction '" + r.name() + "': " + e.getMessage(), e);
      }
    }
    return out;
  }

  private static long maxBytes(Config c) throws NodeError {
    int mib = c.maxMib() == null ? DEFAULT_MAX_MIB : c.maxMib();
    if (mib < 1 || mib > HARD_MAX_MIB)
      throw new NodeError("Largest HTML (MB) is " + mib + ": use 1 to " + HARD_MAX_MIB + ".");
    return mib * Sizes.MIB;
  }

  private static String baseUri(Config c, Message in) throws NodeError {
    if (Documents.blank(c.baseUrl())) return "";
    String url;
    try {
      url = Path.render(c.baseUrl(), in).strip();
    } catch (IllegalArgumentException e) {
      throw new NodeError("Base URL: " + e.getMessage(), e);
    }
    if (url.isEmpty()) return "";
    if (!absolute(url))
      throw new NodeError(
          "The Base URL '"
              + Paths.shown(c.baseUrl(), in, url)
              + "' is not an absolute address (it needs a scheme and a host, such as"
              + " https://example.org/page).");
    return url;
  }

  static boolean absolute(String url) {
    try {
      URI u = new URI(url);
      return u.getScheme() != null && (u.getHost() != null || u.getSchemeSpecificPart().startsWith("//"));
    } catch (java.net.URISyntaxException e) {
      return false;
    }
  }

  private static final Pattern CHARSET = Pattern.compile("charset\\s*=\\s*\"?([^;\"\\s]+)", Pattern.CASE_INSENSITIVE);

  private static Document parse(Documents.Source src, String encoding, String baseUri)
      throws NodeError {
    // One level more than the limit is allowed to be built, so that a page past it can be told from
    // one at it (jsoup closes the deepest open elements at its own limit and says nothing).
    Parser parser = Parser.htmlParser().setMaxDepth(MAX_DEPTH + 8);
    Document doc;
    if (!src.isAttachment()) {
      doc = parser.parseInput(src.text(), baseUri);
    } else {
      String charset = null;
      if (!Documents.blank(encoding) && !"auto".equalsIgnoreCase(encoding.strip())) {
        charset = encoding.strip();
      } else if (src.attachment().contentType() != null) {
        Matcher m = CHARSET.matcher(src.attachment().contentType());
        if (m.find() && supported(m.group(1))) charset = m.group(1);
      }
      try (InputStream s = src.attachment().openStream()) {
        doc = Jsoup.parse(s, charset, baseUri, parser);
      } catch (IOException | UncheckedIOException e) {
        throw new NodeError("The HTML in " + src.words() + " cannot be read: " + e.getMessage(), e);
      }
    }
    doc.outputSettings().prettyPrint(false);
    return doc;
  }

  static boolean supported(String name) {
    try {
      return Charset.isSupported(name);
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  /** Refuses a page nested deeper than the limit, counted without recursion. */
  private static void checkDepth(Document doc, String words) throws NodeError {
    int[] deepest = {0};
    doc.traverse(
        (Node node, int depth) -> {
          if (node instanceof Element && depth > deepest[0]) deepest[0] = depth;
        });
    if (deepest[0] > MAX_DEPTH)
      throw new NodeError(
          "The HTML in "
              + words
              + " is nested deeper than "
              + MAX_DEPTH
              + " levels (the depth limit).");
  }

  /** The working memory to reserve for the page's tree: see {@link #BYTES_PER_TAG}. */
  static long treeEstimate(Documents.Source src, long size) {
    long tags = 0;
    if (src.isAttachment()) {
      java.nio.ByteBuffer b = src.attachment().asReadOnlyBuffer();
      while (b.hasRemaining()) if (b.get() == '<') tags++;
    } else {
      String text = src.text();
      for (int at = text.indexOf('<'); at >= 0; at = text.indexOf('<', at + 1)) tags++;
    }
    return 4 * size + BYTES_PER_TAG * tags + PARSER_BASE;
  }

  /** What the values taken out come to, to reserve for the result. */
  private static final class Tally {
    /** What the values built so far come to. */
    long bytes;

    /** The tree's reservation: grown as values are counted, before they are built. */
    MemoryLease lease;

    long covered;

    /** Counts a small thing already made. */
    void add(long more) throws com.modcron.node.Overloaded {
      bytes += more;
      cover(bytes);
    }

    /** Asks for what a value will take, before it is built: false when the values limit is passed. */
    boolean within(long estimate) {
      return bytes + estimate <= MAX_VALUES_BYTES;
    }

    /** Reserves the room for a value, to be built next, besides the values taken so far. */
    void reserve(long estimate) throws com.modcron.node.Overloaded {
      cover(bytes + estimate);
    }

    private void cover(long needed) throws com.modcron.node.Overloaded {
      if (lease != null && needed > covered) {
        long grow = Math.max(needed - covered, WorkBudget.STEP);
        lease.grow(grow);
        covered += grow;
      }
    }
  }

  /** Runs the rows inside one element (or the whole page) and builds the object of values. */
  private static final class Extractor {
    private final List<Compiled> rows;
    private final boolean keep;
    private final Tally budget;
    private final JsonNodeFactory f = JsonNodeFactory.instance;

    Extractor(List<Compiled> rows, boolean keep, Tally budget) {
      this.rows = rows;
      this.keep = keep;
      this.budget = budget;
    }

    ObjectNode run(Element root, String where) throws NodeError {
      ObjectNode out = f.objectNode();
      budget.add(128);
      for (Compiled r : rows) {
        out.set(r.row().name(), one(root, r, where));
      }
      return out;
    }

    private JsonNode one(Element root, Compiled r, String where) throws NodeError {
      String sel = r.row().selector().strip();
      List<Element> matches;
      try (Stream<Element> s = root.selectStream(sel)) {
        matches = s.limit(r.what().kind().equals("count") || r.many() ? MAX_MATCHES + 1L : 1L).toList();
      } catch (IllegalArgumentException | IllegalStateException e) {
        throw new NodeError(
            "The selector '" + sel + "' of '" + r.row().name() + "' is not one jsoup reads: " + e.getMessage(), e);
      }
      if (matches.size() > MAX_MATCHES)
        throw new NodeError(
            "The selector '"
                + sel
                + "' of '"
                + r.row().name()
                + "' matches more than "
                + Sizes.count(MAX_MATCHES)
                + " elements (the match limit) in "
                + where
                + ".");
      JsonNode value;
      switch (r.what().kind()) {
        case "count" -> {
          value = f.numberNode(matches.size());
          if (r.required() && matches.isEmpty()) throw missing(r, sel, where, false);
          return value;
        }
        default -> {}
      }
      if (r.many()) {
        ArrayNode list = f.arrayNode();
        for (Element e : matches) list.add(valueOf(e, r, sel, where));
        if (r.required() && matches.isEmpty()) throw missing(r, sel, where, false);
        return list;
      }
      if (matches.isEmpty()) {
        if (r.required()) throw missing(r, sel, where, false);
        return f.nullNode();
      }
      value = valueOf(matches.getFirst(), r, sel, where);
      if (r.required() && value.isNull()) throw missing(r, sel, where, true);
      return value;
    }

    private JsonNode valueOf(Element e, Compiled r, String sel, String where) throws NodeError {
      What what = r.what();
      String s;
      if (what.kind().equals("attribute")) {
        if (!e.hasAttr(what.attribute())) return f.nullNode();
        s = e.attr(what.attribute());
        reserve(BYTES_PER_SPAN_CHAR * s.length() + 64, r, sel, where);
      } else {
        // Charged before it is built: the value, and the copies made while building it, are each
        // up to the element's own span.
        long room = (MAX_VALUES_BYTES - budget.bytes) / BYTES_PER_SPAN_CHAR + 1;
        long span = span(e, !what.kind().equals("text"), room);
        reserve(BYTES_PER_SPAN_CHAR * span + 64, r, sel, where);
        switch (what.kind()) {
          case "html" -> s = e.html();
          case "outer-html" -> s = e.outerHtml();
          default -> s = keep ? e.wholeText() : e.text();
        }
      }
      if (!keep) s = normalise(s);
      try {
        budget.add(2L * s.length() + 64); // the text, and the engine's copy of it as it is sent
      } catch (com.modcron.node.Overloaded o) {
        throw refused(o, r, sel, where);
      }
      return f.stringNode(s);
    }

    /** Counts what a value will take before it is built, refusing in words when it cannot be had. */
    private void reserve(long estimate, Compiled r, String sel, String where) throws NodeError {
      if (!budget.within(estimate))
        throw new NodeError(
            "The values of the selector '"
                + sel
                + "' of '"
                + r.row().name()
                + "' would come to more than "
                + Sizes.words(MAX_VALUES_BYTES)
                + " (the values limit, counted before they are built) in "
                + where
                + ": nothing was taken. Narrow the selector, take a smaller part (an attribute, or count),"
                + " or split the page with Split on.");
      try {
        budget.reserve(estimate);
      } catch (com.modcron.node.Overloaded o) {
        throw refused(o, r, sel, where);
      }
    }

    private static NodeError refused(
        com.modcron.node.Overloaded o, Compiled r, String sel, String where) {
      return new NodeError(
          "The values of the selector '"
              + sel
              + "' of '"
              + r.row().name()
              + "' in "
              + where
              + " need more working memory than the server can give now (the values taken so far, and room to build the next): "
              + o.getMessage(),
          o);
    }

    /**
     * About how many characters the value of this element is made from, counted without building
     * anything: the text of the nodes inside it, and for html the tags and attributes as well.
     * Stops counting past {@code stopAfter}, when the value is refused anyway.
     */
    static long span(Element e, boolean markup, long stopAfter) {
      long[] n = {0};
      e.filter(
          new org.jsoup.select.NodeFilter() {
            @Override
            public FilterResult head(Node node, int depth) {
              if (node instanceof org.jsoup.nodes.TextNode t) n[0] += t.getWholeText().length();
              else if (node instanceof org.jsoup.nodes.DataNode d) n[0] += d.getWholeData().length();
              else if (node instanceof Element el) {
                n[0] += 1;
                if (markup) {
                  n[0] += 2L * el.tagName().length() + 5;
                  for (org.jsoup.nodes.Attribute a : el.attributes())
                    n[0] += a.getKey().length() + a.getValue().length() + 4;
                }
              } else if (markup) n[0] += node.nodeName().length() + 7;
              return n[0] > stopAfter ? FilterResult.STOP : FilterResult.CONTINUE;
            }

            @Override
            public FilterResult tail(Node node, int depth) {
              return FilterResult.CONTINUE;
            }
          });
      return n[0];
    }

    private static NodeError missing(Compiled r, String sel, String where, boolean noAttribute) {
      return new NodeError(
          "The selector '"
              + sel
              + "' of the required extraction '"
              + r.row().name()
              + "' "
              + (noAttribute
                  ? "matches, but the element has no attribute " + r.what().attribute()
                  : "matched nothing")
              + " in "
              + where
              + ".");
    }
  }

  private static final Pattern WHITESPACE = Pattern.compile("[\\s\\u00A0]+");

  /** Runs of whitespace (and no-break spaces) become one space, and the ends are trimmed. */
  static String normalise(String s) {
    return WHITESPACE.matcher(s).replaceAll(" ").strip();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (!Documents.blank(c.property())) Paths.checkPath("property", c.property(), problems);
    if (!Documents.blank(c.resultPath())) {
      Paths.checkPath("resultPath", c.resultPath(), problems);
      Documents.checkWritable("resultPath", c.resultPath(), problems);
    }
    if (!Documents.blank(c.encoding())
        && !"auto".equalsIgnoreCase(c.encoding().strip())
        && !supported(c.encoding().strip()))
      problems.add(
          Problem.error(
              "encoding", "'" + c.encoding() + "' is not a character encoding this server knows."));
    if (c.maxMib() != null && (c.maxMib() < 1 || c.maxMib() > HARD_MAX_MIB))
      problems.add(Problem.error("maxMib", "Choose 1 to " + HARD_MAX_MIB + " MB."));
    else
      Capacity.check(
          problems, draft, "maxMib", "The size limit (this node needs several times the page in working memory)",
          (c.maxMib() == null ? DEFAULT_MAX_MIB : c.maxMib()) * Sizes.MIB);
    if (c.mostMessages() != null && (c.mostMessages() < 1 || c.mostMessages() > MAX_MATCHES))
      problems.add(
          Problem.error("mostMessages", "Choose 1 to " + Sizes.count(MAX_MATCHES) + " messages."));
    if (!Documents.blank(c.baseUrl())) {
      Paths.checkTemplate("baseUrl", c.baseUrl(), problems);
      if (Path.templatePaths(c.baseUrl()).isEmpty() && !absolute(c.baseUrl().strip()))
        problems.add(
            Problem.error(
                "baseUrl",
                "The Base URL needs a scheme and a host, such as https://example.org/page."));
    }
    if (!Documents.blank(c.splitOn())) checkSelector("splitOn", "Split on", c.splitOn(), problems);
    Set<String> names = new HashSet<>();
    if (c.extractions() == null || c.extractions().isEmpty()) {
      problems.add(Problem.error("extractions", "Add at least one extraction."));
    } else {
      for (Extraction r : c.extractions()) {
        if (r == null) continue;
        if (Documents.blank(r.name())) {
          problems.add(Problem.error("extractions", "Every extraction needs a name."));
        } else if (!names.add(r.name())) {
          problems.add(
              Problem.error("extractions", "The name '" + r.name() + "' is used by two rows."));
        }
        if (Documents.blank(r.selector())) {
          problems.add(
              Problem.error("extractions", "The extraction '" + r.name() + "' needs a selector."));
        } else {
          checkSelector("extractions", "The selector of '" + r.name() + "'", r.selector(), problems);
        }
        try {
          What.parse(r.what());
        } catch (IllegalArgumentException e) {
          problems.add(Problem.error("extractions", "'" + r.name() + "': " + e.getMessage()));
        }
      }
    }
    return problems;
  }

  private static void checkSelector(
      String field, String label, String selector, List<Problem> problems) {
    try {
      Selector.evaluatorOf(selector.strip());
    } catch (IllegalArgumentException | IllegalStateException e) {
      problems.add(
          Problem.error(field, label + " '" + selector + "' is not a selector jsoup reads: " + e.getMessage()));
    }
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
