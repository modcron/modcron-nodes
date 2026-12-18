// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import tools.jackson.core.JacksonException;
import tools.jackson.core.TokenStreamLocation;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;

@NodeType(
    id = "template",
    name = "Template",
    category = "basics",
    icon = "template",
    description =
        """
        Makes a text from the message: Text is written with `{{path}}` where a value of the \
        message goes, and the result is written at Write to (payload by default). With Result \
        JSON the text is read as JSON and the value is written.

        ## What it does

        The rules are those of every `{{path}}` field:

        - a text value is inserted as it is;
        - any other value is inserted as JSON (a list as `["tea","cake"]`, an object as \
        `{"a":1}`);
        - `\\{{` writes `{{` itself;
        - a path that is not in the message, or holds null, is inserted as nothing, without a \
        warning: check the result with Simulate;
        - `{{vars.name}}` inserts a variable of the node's namespace (set in Settings › Variables): values a \
        namespace keeps in one place, such as a base address or a room name, read-only, those \
        of this node's namespace as deployed, never secret (an API key goes in a secret). One that is not set inserts nothing; the check \
        warns before deploy and the node's log says so;
        - `{{secrets.name}}` inserts a secret of the node's namespace (Settings › Secrets). The \
        text is then part of the message: the message log and Debug show it, and it is kept with \
        waiting messages; the check warns. To send a secret to another server, use `{{secrets.name}}` in the field of \
        the node that sends it (an HTTP Request header) instead. A secret that is not there is an \
        error of that message.

        Example: Text 'Hello {{payload.name}}, your order of {{payload.items}} is on its way.'

        Example with a variable: Text 'Order {{payload.id}}: \
        {{vars.shopUrl}}/orders/{{payload.id}}' gives a link that follows the namespace's \
        `shopUrl`, changed in one place for every node that uses it.

        With Result JSON: Template (Result JSON, Text `{"order": {{payload.id}}, "items": \
        {{payload.items}}}`) then HTTP Request with Body `{{payload}}` sends that JSON.

        ## Limits

        A rendered text over 1 MB is refused. It may be at most 1 MB in UTF-8, and the server \
        reserves working memory for it first.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        These go to the error output in words, with the message unchanged:

        - with Result JSON, a text that is not valid JSON (with the line, column and the text \
        around the place);
        - a rendered text over 1 MB (nothing is built);
        - no working memory for it (in the server's words);
        - a Write to that cannot be written.

        ## Good to know

        It changes only the message, so it is safe to simulate: Simulate shows the result, and \
        the rendered text in the node log.

        A text value is inserted without quotes and nothing in it is escaped, so put a text in \
        quotes yourself, and a quote, backslash or line break in it makes JSON that is not valid.""",
    simulateSafe = true)
public class Template implements ProcessNode<Template.Config> {
  /** The longest rendered text, in bytes of UTF-8. */
  static final long MAX_BYTES = Sizes.MIB;

  /** The least working memory a rendering is reserved. */
  static final long BASE = 64 * Sizes.KIB;

  /** The result kinds. */
  static final String TEXT = "Text";

  static final String JSON = "JSON";

  /** After the server's words, when a wait for working memory ran out. */
  static final String HINT = "A shorter text asks for less.";

  /** How much of the rendered text the JSON failure shows on each side of the place. */
  static final int EXCERPT = 30;

  public record Config(
      @Field(
              intoMessage = true,
              label = "Text",
              kind = FieldKind.MULTILINE,
              templates = true,
              help =
                  "The text to make, over as many lines as you like.\n\n{{path}} inserts the value"
                      + " at the path: text as it is, other values as JSON, a missing path or"
                      + " null as nothing. \\{{ writes {{ itself.\n\n{{secrets.name}} inserts a"
                      + " secret, which is then in the message (see the help).")
          String text,
      @Field(
              label = "Write to",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the result is written, for example payload.message. Only payload, tags"
                      + " and priority can be written.")
          String writeTo,
      @Field(
              label = "Result",
              kind = FieldKind.SELECT,
              options = {TEXT, JSON},
              defaultValue = "\"" + TEXT + "\"",
              help =
                  "Text: the rendered text is written as it is. JSON: it is read as JSON and"
                      + " the value is written (an object, a list, a number...); text that is"
                      + " not valid JSON goes to the error output, saying where.")
          String result) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String template = c.text() == null ? "" : c.text();
    String writeTo = blank(c.writeTo()) ? "payload" : c.writeTo().strip();
    boolean json = JSON.equals(c.result());
    if (c.result() != null && !json && !TEXT.equals(c.result()))
      throw new NodeError("Result is '" + c.result() + "': use Text or JSON.");

    long size = renderedSize(template, in);
    // Left open on purpose: the engine gives it back once it has sent the message. Closed here
    // when nothing is sent.
    MemoryLease lease = WorkWait.reserve(host.memory(), estimate(size, json), HINT);
    try {
      String text = render(template, in);
      long actual = Documents.utf8Size(text);
      if (actual > MAX_BYTES) throw overSize(actual);
      if (host.simulating()) host.log().info("Rendered text: " + text);
      JsonNode value = json ? parse(text) : host.json().stringNode(text);
      try {
        return Outputs.to("out", Path.parse(writeTo).write(in, value));
      } catch (IllegalArgumentException e) {
        throw new NodeError("Write to: " + e.getMessage(), e);
      }
    } catch (NodeError | RuntimeException | Error e) {
      lease.close();
      throw e;
    }
  }

  /** What rendering takes: the text being built (as UTF-16, the builder twice over) and, for JSON, its tree. */
  static long estimate(long bytes, boolean json) {
    long text = 4 * MemoryEstimate.text(bytes);
    return BASE + text + (json ? MemoryEstimate.jsonText(bytes) : 0);
  }

  private static String render(String template, Message in) throws NodeError {
    try {
      return Path.render(template, in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Text: " + e.getMessage(), e);
    }
  }

  // ------------------------------------------------------------------ the size, before building

  /**
   * The size of the rendered text in bytes of UTF-8, found without building it: the text around
   * the placeholders, and each value as it will be inserted. Refused in words once it is over
   * {@link #MAX_BYTES}, before anything large is made.
   */
  static long renderedSize(String template, Message in) throws NodeError {
    long size = Documents.utf8Size(literal(template));
    if (size > MAX_BYTES) throw overSize(size);
    for (String p : Path.templatePaths(template)) {
      JsonNode v;
      try {
        v = Path.parse(p).read(in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Text: " + e.getMessage(), e);
      }
      if (v == null || v.isNull()) continue;
      size += v.isString() ? Documents.utf8Size(v.asString()) : jsonSize(v, MAX_BYTES - size);
      if (size > MAX_BYTES) throw overSize(size);
    }
    return size;
  }

  /**
   * The text of a template without its placeholders, by the rules of {@link Path#render}: \{{ is
   * {{, and {{path}} and {{{path}}} are left out. An unclosed placeholder ends it (render refuses
   * it later, in words).
   */
  static String literal(String template) {
    StringBuilder out = new StringBuilder();
    int i = 0;
    while (i < template.length()) {
      if (template.startsWith("\\{{", i)) {
        out.append("{{");
        i += 3;
      } else if (template.startsWith("{{{", i)) {
        int end = template.indexOf("}}}", i + 3);
        if (end < 0) break;
        i = end + 3;
      } else if (template.startsWith("{{", i)) {
        int end = template.indexOf("}}", i + 2);
        if (end < 0) break;
        i = end + 2;
      } else {
        out.append(template.charAt(i));
        i++;
      }
    }
    return out.toString();
  }

  /** The length of a value's JSON in bytes, counted as it is written and stopped past {@code room}. */
  static long jsonSize(JsonNode v, long room) {
    Counter counter = new Counter(room);
    try {
      Json.MAPPER.writeValue(counter, v);
    } catch (Counter.Full | JacksonException e) {
      if (!(e instanceof Counter.Full) && !(e.getCause() instanceof Counter.Full)) throw e;
    }
    return counter.count;
  }

  /** Counts bytes and drops them; stops the writer once past its room. */
  private static final class Counter extends OutputStream {
    static final class Full extends RuntimeException {
      Full() {
        super(null, null, false, false);
      }
    }

    final long room;
    long count;

    Counter(long room) {
      this.room = room;
    }

    @Override
    public void write(int b) {
      add(1);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      add(len);
    }

    private void add(long n) {
      count += n;
      if (count > room) throw new Full();
    }
  }

  static NodeError overSize(long size) {
    return new NodeError(
        "The rendered text would be "
            + Sizes.count(size)
            + " bytes or more, over the size limit of "
            + Sizes.words(MAX_BYTES)
            + " ("
            + Sizes.count(MAX_BYTES)
            + " bytes): nothing was made. Insert less of the message, a part of a large value"
            + " rather than all of it.");
  }

  // ------------------------------------------------------------------ JSON

  private static final ObjectReader READER =
      Json.MAPPER.readerFor(JsonNode.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  /** The rendered text read as JSON, or a refusal saying where it is not valid. */
  static JsonNode parse(String text) throws NodeError {
    if (text.isBlank())
      throw new NodeError(
          "Result is JSON, but the rendered text is empty, so there is no JSON to read: check"
              + " that the paths in Text are in the message.");
    try {
      return READER.readValue(text);
    } catch (JacksonException e) {
      if (Json.isTooDeep(e))
        throw new NodeError(
            "Result is JSON, but the rendered text is " + Json.TOO_DEEP_TEXT + ".", e);
      TokenStreamLocation at = e.getLocation();
      String what = e.getOriginalMessage() == null ? "not valid JSON" : e.getOriginalMessage();
      StringBuilder words = new StringBuilder("Result is JSON, but the rendered text is not valid JSON");
      if (at != null && at.getLineNr() > 0 && at.getColumnNr() > 0) {
        words.append(String.format(Locale.ROOT, " at line %d, column %d", at.getLineNr(), at.getColumnNr()));
      }
      words.append(": ").append(firstLine(what)).append('.');
      words.append(
          " A text inserted by {{path}} is not put in quotes or escaped, so a quote, backslash or"
              + " line break in it breaks the JSON.");
      if (at != null && at.getLineNr() > 0 && at.getColumnNr() > 0)
        words.append(" Near: ").append(excerpt(text, at.getLineNr(), at.getColumnNr()));
      throw new NodeError(words.toString(), e);
    }
  }

  private static String firstLine(String s) {
    int nl = s.indexOf('\n');
    // Jackson names the source in brackets, which says nothing here: the words give the place
    String line =
        (nl < 0 ? s : s.substring(0, nl))
            .replaceAll("\\s*\\(start marker at \\[Source:[^\\]]*\\]\\)", "")
            .replaceAll("\\s*\\[Source:[^\\]]*\\]", "")
            .strip();
    return line.endsWith(".") ? line.substring(0, line.length() - 1) : line;
  }

  /**
   * The text around a place, on its line: up to {@link #EXCERPT} characters on each side, with
   * [here] at the place and … where the line goes on.
   */
  static String excerpt(String text, int line, int column) {
    int start = 0;
    for (int l = 1; l < line; l++) {
      int nl = text.indexOf('\n', start);
      if (nl < 0) break;
      start = nl + 1;
    }
    int end = text.indexOf('\n', start);
    if (end < 0) end = text.length();
    if (end > start && text.charAt(end - 1) == '\r') end--;
    int at = Math.min(Math.max(start + column - 1, start), end);
    int from = Math.max(start, at - EXCERPT);
    int to = Math.min(end, at + EXCERPT);
    return (from > start ? "…" : "")
        + text.substring(from, at)
        + "[here]"
        + text.substring(at, to)
        + (to < end ? "…" : "");
  }

  // ------------------------------------------------------------------ the draft check

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.text() == null || c.text().isEmpty())
      problems.add(Problem.warning("text", "Text is empty: the node writes empty text."));
    else {
      Paths.checkTemplate("text", c.text(), problems);
      String unclosed = unclosed(c.text());
      if (unclosed != null) problems.add(Problem.error("text", unclosed));
    }
    if (!blank(c.writeTo())) {
      Paths.checkPath("writeTo", c.writeTo(), problems);
      Documents.checkWritable("writeTo", c.writeTo().strip(), problems);
    }
    if (c.result() != null && !List.of(TEXT, JSON).contains(c.result()))
      problems.add(Problem.error("result", "Choose Text or JSON."));
    return problems;
  }

  /** Words for the first placeholder that is not closed, by the rules of render; null if none. */
  static String unclosed(String template) {
    int i = 0;
    while (i < template.length()) {
      if (template.startsWith("\\{{", i)) {
        i += 3;
      } else if (template.startsWith("{{{", i) || template.startsWith("{{", i)) {
        boolean triple = template.startsWith("{{{", i);
        String close = triple ? "}}}" : "}}";
        int end = template.indexOf(close, i + close.length());
        if (end < 0)
          return "The "
              + (triple ? "{{{" : "{{")
              + " at character "
              + Sizes.count(i + 1)
              + " is not closed with "
              + close
              + " (write \\{{ for {{ itself).";
        i = end + close.length();
      } else {
        i++;
      }
    }
    return null;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    // the Node API's facts have none for "writes a path" or "reads a path": it adds no tag the
    // config fixes, drops nothing and calls nothing outside
    return com.modcron.node.Facts.none();
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }
}
