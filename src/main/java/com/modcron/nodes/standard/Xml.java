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
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.xml.sax.InputSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "xml",
    name = "XML",
    category = "data",
    icon = "code",
    simulateSafe = true,
    description =
        """
        Reads XML into a value, or writes a value as XML. 'parse' reads the XML from text at \
        Property (default payload) or from an attachment (File Read sends a file as one, so \
        File Read → XML works with Direction parse); 'build' turns a value into XML; 'auto' \
        does the one that fits.

        ## What it does

        - 'parse' follows these conventions: an element becomes a key; an element that repeats \
        becomes a list; attributes become keys that start with the Attribute prefix (default \
        @); the text of an element that also has attributes or child elements goes under the \
        Text key (default #text). An element with only text is that text, and an empty one is \
        an empty text.
        - Values stay text: 42 is "42".
        - Names are kept as written, prefix and all (ns:tag); Strip namespaces drops the \
        prefixes and the xmlns attributes.
        - 'build' turns a value into XML by the same conventions; an object with one key uses \
        it as the root element, and anything else is put under Root element.
        - 'auto' parses text (or the attachment named in Attachment name) and builds \
        everything else.

        The result is written at Result path, or back at Property.

        ## Limits

        A document over 16 MB, 500 levels or 1,000,000 elements is refused. A document is read \
        to at most 16 MB, 500 levels deep and 1,000,000 elements.

        The server reserves about 7 to 17 times the document's size in working memory for \
        records of a few fields, up to about 50 times for many small elements, and says who \
        holds the memory. The document is counted first.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        Goes to the error output in words, with the message unchanged:

        - no text or attachment to read;
        - XML that is not well-formed (with its line and column);
        - a DOCTYPE;
        - a document over the size, depth or element limit;
        - a value that cannot be written (a key that is not an XML name, a list in a list, a \
        character XML cannot hold, a list at the top);
        - no working memory for the document.

        ## Good to know

        Only the JDK's XML parser is used, and a document with a DOCTYPE is refused, so \
        nothing is loaded from a file or an address.

        It is safe to simulate.""")
public class Xml implements ProcessNode<Xml.Config> {
  static final String DEFAULT_ATTRIBUTE_PREFIX = "@";
  static final String DEFAULT_TEXT_KEY = "#text";
  static final String DEFAULT_ROOT = "root";

  public record Config(
      @Field(
              label = "Direction",
              kind = FieldKind.SELECT,
              options = {"auto", "parse", "build"},
              defaultValue = "\"auto\"",
              help =
                  "parse: XML to a value. build: a value to XML. auto: text (or the attachment"
                      + " named in Attachment name) is parsed, any other value is built.")
          String direction,
      @Field(
              intoMessage = true,
              label = "Property",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the XML text (parse) or the value to write (build) is. With parse and no"
                      + " text there, the message's only attachment is read.")
          String property,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              help =
                  "Where the result is written. Empty: back at Property. Only payload, tags and"
                      + " priority can be written.")
          String resultPath,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              help =
                  "parse: read the XML from this attachment, whatever Property holds. build with"
                      + " Output to attachment: the name of the attachment made (empty: data.xml)."
                      + " The attachment read is removed from the message once it is parsed.")
          String attachmentName,
      @Field(
              label = "Attribute prefix",
              kind = FieldKind.TEXT,
              defaultValue = "\"@\"",
              help =
                  "What a key starts with when it is an attribute: id=\"7\" is read as \"@id\","
                      + " and written back from it. Must not be empty.")
          String attributePrefix,
      @Field(
              label = "Text key",
              kind = FieldKind.TEXT,
              defaultValue = "\"#text\"",
              help =
                  "The key for the text of an element that also has attributes or child elements."
                      + " Must not be empty.")
          String textKey,
      @Field(
              label = "Always as list",
              kind = FieldKind.LIST,
              showWhen = "direction!=build",
              help =
                  "Names of elements that are always read as a list, even when there is only one,"
                      + " so a flow need not tell one item from several. Names as written"
                      + " (without the prefix when Strip namespaces is on).")
          List<String> alwaysAsList,
      @Field(
              label = "Strip namespaces",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "direction!=build",
              help =
                  "Off: names are kept as written, ns:tag, and xmlns attributes are kept. On: the"
                      + " prefix is dropped from element and attribute names and the xmlns"
                      + " attributes are left out. Two attributes of one element that then get the"
                      + " same name go to the error output.")
          Boolean stripNamespaces,
      @Field(
              label = "Root element",
              kind = FieldKind.TEXT,
              defaultValue = "\"root\"",
              showWhen = "direction!=parse",
              help =
                  "The name of the root element when the value is not an object with exactly one"
                      + " key (several keys, text or a number).")
          String rootElement,
      @Field(
              label = "XML declaration",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "direction!=parse",
              help = "On: the output starts with <?xml version=\"1.0\" encoding=\"UTF-8\"?>.")
          Boolean declaration,
      @Field(
              label = "Pretty print",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "direction!=parse",
              help =
                  "On: each element on its own line, indented two spaces a level. Off: one line,"
                      + " nothing added between elements.")
          Boolean prettyPrint,
      @Field(
              label = "Output to",
              kind = FieldKind.SELECT,
              options = {"payload-text", "attachment"},
              defaultValue = "\"payload-text\"",
              showWhen = "direction!=parse",
              help =
                  "payload-text: the XML text at Result path. attachment: an attachment"
                      + " (application/xml, UTF-8) for File Write or Mail; Result path then gets"
                      + " {attachment, size}.")
          String outputTo) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String dir = c.direction() == null ? "auto" : c.direction();
    String property = Documents.blank(c.property()) ? "payload" : c.property();
    boolean parse;
    switch (dir) {
      case "parse" -> parse = true;
      case "build" -> parse = false;
      default -> {
        JsonNode v = read(in, property);
        parse =
            !Documents.blank(c.attachmentName())
                || (v != null && v.isString())
                || ((v == null || v.isNull()) && !in.attachments().isEmpty());
      }
    }
    return parse ? parse(in, c, property, host) : build(in, c, property, host);
  }

  private static JsonNode read(Message in, String property) throws NodeError {
    try {
      return Path.parse(property).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Property: " + e.getMessage(), e);
    }
  }

  private static String or(String s, String def) {
    return s == null ? def : s;
  }

  private Outputs parse(Message in, Config c, String property, NodeHost<Config> host)
      throws NodeError {
    Documents.Source src = Documents.source(in, property, c.attachmentName(), "XML");
    XmlReader.Options o =
        new XmlReader.Options(
            or(c.attributePrefix(), DEFAULT_ATTRIBUTE_PREFIX),
            or(c.textKey(), DEFAULT_TEXT_KEY),
            c.alwaysAsList() == null ? Set.of() : new LinkedHashSet<>(c.alwaysAsList()),
            Boolean.TRUE.equals(c.stripNamespaces()));
    JsonNode value;
    long size = src.isAttachment() ? src.attachment().size() : Documents.utf8Size(src.text());
    // counted, then reserved before anything is built; grows if the value turns out larger (see WorkBudget)
    long reserve;
    try (Reader r =
        src.isAttachment()
            ? new InputStreamReader(src.attachment().openStream(), StandardCharsets.ISO_8859_1)
            : new StringReader(src.text())) {
      reserve = Documents.reserve(DocumentCount.xml(r));
    } catch (IOException e) {
      throw new NodeError("The XML in " + src.words() + " cannot be read: " + FileNodes.words(e), e);
    }
    {
      // not closed here: the server takes it back when the handler returns, after it has copied the result onto the message
      String hint = Documents.memoryWords("XML", src.words(), size, reserve);
      MemoryLease lease = WorkWait.reserve(host.memory(), reserve, hint);
      WorkBudget budget = new WorkBudget(lease, hint);
      if (src.isAttachment()) {
        try (InputStream s = src.attachment().openStream()) {
          value = XmlReader.parse(new InputSource(s), o, src.words(), budget);
        } catch (IOException e) {
          throw new NodeError(
              "The XML in " + src.words() + " cannot be read: " + FileNodes.words(e), e);
        }
      } else {
        String text = src.text();
        int start = 0;
        while (start < text.length()
            && (text.charAt(start) == '\uFEFF' || Character.isWhitespace(text.charAt(start))))
          start++;
        try (StringReader r = new StringReader(text)) {
          r.skip(start); // the byte order mark and spaces before the declaration
          value = XmlReader.parse(new InputSource(r), o, src.words(), budget);
        } catch (IOException e) {
          throw new NodeError("The XML in " + src.words() + " cannot be read: " + e.getMessage(), e);
        }
      }
    }
    Message out = Documents.write(in, c.resultPath(), property, value);
    return Outputs.to("out", Documents.withoutRead(out, src));
  }

  private Outputs build(Message in, Config c, String property, NodeHost<Config> host)
      throws NodeError {
    JsonNode value = read(in, property);
    if (value == null || value.isNull())
      throw new NodeError("There is no value at " + property + " to write as XML.");
    XmlWriter.Options o =
        new XmlWriter.Options(
            or(c.attributePrefix(), DEFAULT_ATTRIBUTE_PREFIX),
            or(c.textKey(), DEFAULT_TEXT_KEY),
            Documents.blank(c.rootElement()) ? DEFAULT_ROOT : c.rootElement(),
            Boolean.TRUE.equals(c.declaration()),
            Boolean.TRUE.equals(c.prettyPrint()));
    if ("attachment".equals(c.outputTo())) {
      String name = Documents.blank(c.attachmentName()) ? "data.xml" : c.attachmentName();
      // written as bytes into working memory counted as it grows, and attached without a copy
      try (MemoryLease lease = Documents.writeLease(host.memory(), "XML")) {
        CountedBytes w = new CountedBytes(new WorkBudget(lease, Documents.writeHint("XML")));
        byte[] bytes = XmlWriter.write(value, o, w);
        ObjectNode p = host.json().objectNode();
        p.put("attachment", name);
        p.put("size", bytes.length);
        Message out = Documents.write(in, c.resultPath(), property, p);
        return Outputs.to(
            "out", Documents.attach(out, lease, name, "application/xml; charset=utf-8", bytes));
      }
    }
    String xml = XmlWriter.write(value, o);
    return Outputs.to(
        "out", Documents.write(in, c.resultPath(), property, host.json().stringNode(xml)));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    Capacity.check(problems, draft, null, "The largest document this node reads", Documents.MAX_BYTES);
    if (c.direction() != null && !List.of("auto", "parse", "build").contains(c.direction()))
      problems.add(Problem.error("direction", "Choose auto, parse or build."));
    if (!Documents.blank(c.property())) Paths.checkPath("property", c.property(), problems);
    if (!Documents.blank(c.resultPath())) Paths.checkPath("resultPath", c.resultPath(), problems);
    if (!Documents.blank(c.resultPath())) Documents.checkWritable("resultPath", c.resultPath(), problems);
    else Documents.checkWritable("property", c.property(), problems);
    if (c.attributePrefix() != null && c.attributePrefix().isEmpty())
      problems.add(Problem.error("attributePrefix", "The attribute prefix cannot be empty."));
    if (c.textKey() != null && c.textKey().isEmpty())
      problems.add(Problem.error("textKey", "The text key cannot be empty."));
    if (c.textKey() != null
        && c.attributePrefix() != null
        && !c.textKey().isEmpty()
        && c.textKey().startsWith(c.attributePrefix()))
      problems.add(
          Problem.error("textKey", "The text key cannot start with the attribute prefix."));
    if (c.outputTo() != null && !List.of("payload-text", "attachment").contains(c.outputTo()))
      problems.add(Problem.error("outputTo", "Choose payload-text or attachment."));
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
