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
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.snakeyaml.engine.v2.api.YamlUnicodeReader;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "yaml",
    name = "YAML",
    category = "data",
    icon = "file-code",
    simulateSafe = true,
    description =
        """
        Reads YAML (version 1.2) into a value, or writes a value as YAML. 'parse' reads the \
        YAML from text at Property (default payload) or from an attachment (File Read sends a \
        file as one, so File Read → YAML works with Direction parse); 'build' writes a value \
        as YAML; 'auto' does the one that fits.

        ## What it does

        - 'parse': the result is made of objects, lists, text, numbers, booleans and null: a \
        tag that would build anything else (!!binary, !!timestamp, a class name) is refused, \
        and nothing is run or loaded. Keys that are numbers or booleans become text. Anchors \
        and aliases are expanded.
        - A file of several documents (separated by ---) is read as a list when Multiple \
        documents is on, and refused when it is off.
        - 'build' writes the value in block style with the Indent set; with Multiple documents \
        on, each item of a list is a document.
        - 'auto' parses text (or the attachment named in Attachment name) and builds \
        everything else.

        The result is written at Result path, or back at Property.

        ## Limits

        A document over 16 MB, 500 levels, 1,000,000 nodes or 50 aliases is refused. A \
        document is read to at most 16 MB, 500 levels deep and 1,000,000 nodes after its \
        aliases are expanded, and with at most 50 aliases of lists or maps.

        A document is read into memory the server must give first, counted from the document: \
        about 11 to 19 times its size for records of a few fields, up to about 70 times for \
        many small or nested maps. When it cannot, the message goes to the error output in the \
        server's words.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        Goes to the error output in words, with the message unchanged:

        - no text or attachment to read;
        - YAML that is not valid (with its line and column);
        - a tag that is refused;
        - a key twice in one map;
        - more than one document with Multiple documents off;
        - a document over the size, depth, node or alias limit;
        - a value that is too deep or too large to write.

        ## Good to know

        It is safe to simulate.""")
public class Yaml implements ProcessNode<Yaml.Config> {
  static final int DEFAULT_INDENT = 2;

  public record Config(
      @Field(
              label = "Direction",
              kind = FieldKind.SELECT,
              options = {"auto", "parse", "build"},
              defaultValue = "\"auto\"",
              help =
                  "parse: YAML to a value. build: a value to YAML. auto: text (or the attachment"
                      + " named in Attachment name) is parsed, any other value is built.")
          String direction,
      @Field(
              intoMessage = true,
              label = "Property",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the YAML text (parse) or the value to write (build) is. With parse and no"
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
                  "parse: read the YAML from this attachment, whatever Property holds. build with"
                      + " Output to attachment: the name of the attachment made (empty: data.yaml)."
                      + " The attachment read is removed from the message once it is parsed.")
          String attachmentName,
      @Field(
              label = "Multiple documents",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "parse: on, the result is a list with one item for each document of the text;"
                      + " off, a text with more than one document goes to the error output."
                      + " build: on, the value must be a list and each item is written as a"
                      + " document, separated by ---.")
          Boolean multipleDocuments,
      @Field(
              label = "Indent",
              kind = FieldKind.NUMBER,
              defaultValue = "2",
              showWhen = "direction!=parse",
              help = "How many spaces each level of the written YAML is indented (2 to 9).")
          Integer indent,
      @Field(
              label = "Output to",
              kind = FieldKind.SELECT,
              options = {"payload-text", "attachment"},
              defaultValue = "\"payload-text\"",
              showWhen = "direction!=parse",
              help =
                  "payload-text: the YAML text at Result path. attachment: an attachment"
                      + " (application/yaml, UTF-8) for File Write or Mail; Result path then gets"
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

  private Outputs parse(Message in, Config c, String property, NodeHost<Config> host)
      throws NodeError {
    Documents.Source src = Documents.source(in, property, c.attachmentName(), "YAML");
    boolean all = Boolean.TRUE.equals(c.multipleDocuments());
    YamlReader.Opener opener;
    if (src.isAttachment()) {
      opener = () -> new YamlUnicodeReader(src.attachment().openStream());
    } else {
      String text = src.text();
      String body = !text.isEmpty() && text.charAt(0) == '\uFEFF' ? text.substring(1) : text;
      opener = () -> new StringReader(body);
    }
    long size = src.isAttachment() ? src.attachment().size() : Documents.utf8Size(src.text());
    List<JsonNode> docs;
    // counted, then reserved before anything is built; grows if the value turns out larger (see WorkBudget)
    long reserve;
    try (java.io.Reader r = opener.open()) {
      reserve = Documents.reserve(DocumentCount.yaml(r));
    } catch (IOException e) {
      throw new NodeError("The YAML in " + src.words() + " cannot be read: " + FileNodes.words(e), e);
    }
    {
      // not closed here: the server takes it back when the handler returns, after it has copied the result onto the message
      String hint = Documents.memoryWords("YAML", src.words(), size, reserve);
      MemoryLease lease = WorkWait.reserve(host.memory(), reserve, hint);
      docs = YamlReader.read(opener, all, src.words(), new WorkBudget(lease, hint));
    }
    JsonNode value;
    if (all) {
      ArrayNode list = host.json().arrayNode();
      docs.forEach(list::add);
      value = list;
    } else {
      value = docs.getFirst();
    }
    Message out = Documents.write(in, c.resultPath(), property, value);
    return Outputs.to("out", Documents.withoutRead(out, src));
  }

  private Outputs build(Message in, Config c, String property, NodeHost<Config> host)
      throws NodeError {
    JsonNode value = read(in, property);
    if (value == null || value.isMissingNode())
      throw new NodeError("There is no value at " + property + " to write as YAML.");
    boolean all = Boolean.TRUE.equals(c.multipleDocuments());
    if (all && !value.isArray())
      throw new NodeError(
          "Multiple documents is on, so the value at "
              + property
              + " must be a list (it is "
              + Documents.describe(value)
              + "): each item is written as a document.");
    Documents.checkValue(value, "YAML");
    int indent = c.indent() == null ? DEFAULT_INDENT : c.indent();
    if ("attachment".equals(c.outputTo())) {
      String name = Documents.blank(c.attachmentName()) ? "data.yaml" : c.attachmentName();
      // written as bytes into working memory counted as it grows, and attached without a copy
      try (MemoryLease lease = Documents.writeLease(host.memory(), "YAML")) {
        CountedBytes w = new CountedBytes(new WorkBudget(lease, Documents.writeHint("YAML")));
        byte[] bytes = YamlWriter.write(value, indent, all, w);
        ObjectNode p = host.json().objectNode();
        p.put("attachment", name);
        p.put("size", bytes.length);
        Message out = Documents.write(in, c.resultPath(), property, p);
        return Outputs.to(
            "out", Documents.attach(out, lease, name, "application/yaml; charset=utf-8", bytes));
      }
    }
    String yaml = all ? YamlWriter.writeAll(value, indent) : YamlWriter.write(value, indent);
    return Outputs.to(
        "out", Documents.write(in, c.resultPath(), property, host.json().stringNode(yaml)));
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
    if (c.indent() != null && (c.indent() < 2 || c.indent() > 9))
      problems.add(Problem.error("indent", "The indent is 2 to 9 spaces."));
    if (c.outputTo() != null && !List.of("payload-text", "attachment").contains(c.outputTo()))
      problems.add(Problem.error("outputTo", "Choose payload-text or attachment."));
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
