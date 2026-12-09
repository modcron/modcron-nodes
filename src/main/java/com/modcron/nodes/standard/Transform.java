// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.JsonNodeFactory;

@NodeType(
    id = "transform",
    name = "Transform",
    category = "logic",
    icon = "transform",
    simulateSafe = true,
    description =
        "Encodes or decodes the value at a path and writes the result to the same path or to"
            + " another one. Operations: base64, base64url (no padding when encoding), hex and URL"
            + " encoding and decoding of text; JSON text to value and value to JSON text; UTF-8"
            + " text to attachment and back; base64 text to attachment and back; upper case,"
            + " lower case and trim. Encoding and decoding work on UTF-8 text. Nothing is changed"
            + " except the target (and, for the attachment operations, one attachment). These"
            + " leave by the error output, with the message unchanged: the source path holds no"
            + " value; the value is not text where text is needed; the input is not valid for the"
            + " operation (bad base64, odd-length hex, bad percent escape, invalid JSON, decoded"
            + " bytes that are not UTF-8 text); the named attachment is missing; the target cannot"
            + " be written. It is safe to simulate.")
public class Transform implements ProcessNode<Transform.Config> {

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              required = true,
              options = {
                "base64-encode",
                "base64-decode",
                "base64url-encode",
                "base64url-decode",
                "hex-encode",
                "hex-decode",
                "url-encode",
                "url-decode",
                "json-parse",
                "json-stringify",
                "text-to-attachment",
                "attachment-to-text",
                "base64-to-attachment",
                "attachment-to-base64",
                "uppercase",
                "lowercase",
                "trim"
              },
              help =
                  "What to do with the value: encode or decode it (base64, base64url, hex, URL),"
                      + " turn JSON text into a value or back, move text to or from an"
                      + " attachment, or change its case or trim it. Encoding and decoding work on"
                      + " UTF-8 text.")
          String operation,
      @Field(
              label = "Source path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the value to transform is. A message that came by an error output has"
                      + " its error text at error.what. Not used by attachment-to-text and"
                      + " attachment-to-base64, which read the attachment named below.")
          String sourcePath,
      @Field(
              label = "Target path",
              kind = FieldKind.PATH,
              help =
                  "Where to write the result. Leave empty to write back to the source path. Only"
                      + " payload, tags and priority can be written. Not used by"
                      + " text-to-attachment and base64-to-attachment, which write the attachment"
                      + " named below.")
          String targetPath,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              help =
                  "The attachment to create or read, for the four operations that have 'attachment'"
                      + " in their name. Creating one with a name that is already there replaces"
                      + " it.")
          String attachmentName,
      @Field(
              label = "Content type",
              kind = FieldKind.TEXT,
              defaultValue = "\"text/plain; charset=utf-8\"",
              help =
                  "The content type given to a new attachment (text-to-attachment and"
                      + " base64-to-attachment). Leave empty for the default.")
          String contentType) {}

  private static final JsonMapper JSON = Json.MAPPER;
  private static final Set<String> ATTACHMENT_OPS =
      Set.of(
          "text-to-attachment",
          "attachment-to-text",
          "base64-to-attachment",
          "attachment-to-base64");
  private static final Set<String> WRITES_ATTACHMENT =
      Set.of("text-to-attachment", "base64-to-attachment");
  private static final Set<String> READS_ATTACHMENT =
      Set.of("attachment-to-text", "attachment-to-base64");
  private static final Set<String> OPS =
      Set.of(
          "base64-encode",
          "base64-decode",
          "base64url-encode",
          "base64url-decode",
          "hex-encode",
          "hex-decode",
          "url-encode",
          "url-decode",
          "json-parse",
          "json-stringify",
          "text-to-attachment",
          "attachment-to-text",
          "base64-to-attachment",
          "attachment-to-base64",
          "uppercase",
          "lowercase",
          "trim");

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = c.operation();
    if (op == null || !OPS.contains(op)) {
      throw new NodeError("Unknown operation: " + op);
    }
    String source = blank(c.sourcePath()) ? "payload" : c.sourcePath();
    String target = blank(c.targetPath()) ? source : c.targetPath();
    try {
      if (READS_ATTACHMENT.contains(op)) {
        Attachment a = attachment(in, c);
        byte[] bytes = a.bytesDoNotModify();
        JsonNode result =
            op.equals("attachment-to-text")
                ? text(utf8(bytes, "The attachment '" + a.name() + "'"))
                : text(Base64.getEncoder().encodeToString(bytes));
        return Outputs.to(
            "out", Path.parse(blank(c.targetPath()) ? "payload" : target).write(in, result));
      }
      JsonNode value = Path.parse(source).read(in);
      if (value == null || value.isNull()) {
        throw new NodeError("There is no value at " + source);
      }
      if (op.equals("json-stringify")) {
        return Outputs.to(
            "out", Path.parse(target).write(in, text(JSON.writeValueAsString(value))));
      }
      if (!value.isString()) {
        throw new NodeError("The value at " + source + " is not text (it is " + kind(value) + ")");
      }
      String s = value.asString();
      if (WRITES_ATTACHMENT.contains(op)) {
        if (blank(c.attachmentName())) {
          throw new NodeError("An attachment name is required");
        }
        byte[] bytes =
            op.equals("text-to-attachment")
                ? s.getBytes(StandardCharsets.UTF_8)
                : Base64.getDecoder().decode(stripWhitespace(s));
        String type = blank(c.contentType()) ? "text/plain; charset=utf-8" : c.contentType();
        return Outputs.to("out", in.withAttachment(c.attachmentName(), type, bytes));
      }
      JsonNode result =
          switch (op) {
            case "base64-encode" ->
                text(Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8)));
            case "base64-decode" ->
                text(utf8(Base64.getDecoder().decode(stripWhitespace(s)), "The decoded value"));
            case "base64url-encode" ->
                text(
                    Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(s.getBytes(StandardCharsets.UTF_8)));
            case "base64url-decode" ->
                text(utf8(Base64.getUrlDecoder().decode(stripWhitespace(s)), "The decoded value"));
            case "hex-encode" -> text(HexFormat.of().formatHex(s.getBytes(StandardCharsets.UTF_8)));
            case "hex-decode" ->
                text(utf8(HexFormat.of().parseHex(stripWhitespace(s)), "The decoded value"));
            case "url-encode" ->
                text(URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20"));
            case "url-decode" -> text(URLDecoder.decode(s, StandardCharsets.UTF_8));
            case "json-parse" -> JSON.readTree(s);
            case "uppercase" -> text(s.toUpperCase(Locale.ROOT));
            case "lowercase" -> text(s.toLowerCase(Locale.ROOT));
            case "trim" -> text(s.strip());
            default -> throw new NodeError("Unknown operation: " + op);
          };
      return Outputs.to("out", Path.parse(target).write(in, result));
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot " + op + ": " + e.getMessage(), e);
    } catch (tools.jackson.core.JacksonException e) {
      throw new NodeError("Cannot " + op + ": " + e.getOriginalMessage(), e);
    }
  }

  private static Attachment attachment(Message in, Config c) throws NodeError {
    if (blank(c.attachmentName())) {
      throw new NodeError("An attachment name is required");
    }
    Attachment a = in.attachments().get(c.attachmentName());
    if (a == null) {
      throw new NodeError("The message has no attachment named " + c.attachmentName());
    }
    return a;
  }

  private static String utf8(byte[] bytes, String what) throws NodeError {
    try {
      return StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(bytes))
          .toString();
    } catch (CharacterCodingException e) {
      throw new NodeError(
          what + " is not UTF-8 text; to keep binary data use an attachment operation", e);
    }
  }

  private static JsonNode text(String s) {
    return JsonNodeFactory.instance.stringNode(s);
  }

  private static String stripWhitespace(String s) {
    return s.replaceAll("\\s+", "");
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  private static String kind(JsonNode v) {
    if (v.isObject()) return "an object";
    if (v.isArray()) return "an array";
    if (v.isNumber()) return "a number";
    if (v.isBoolean()) return "a boolean";
    return "not text";
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (blank(c.operation())) {
      problems.add(Problem.error("operation", "An operation is required."));
    } else if (!OPS.contains(c.operation())) {
      problems.add(Problem.error("operation", "Unknown operation: " + c.operation()));
    }
    boolean attachmentOp = c.operation() != null && ATTACHMENT_OPS.contains(c.operation());
    if (attachmentOp && blank(c.attachmentName())) {
      problems.add(Problem.error("attachmentName", "This operation needs an attachment name."));
    }
    if (!blank(c.sourcePath())) {
      Paths.checkPath("sourcePath", c.sourcePath(), problems);
    }
    if (!blank(c.targetPath())) {
      Paths.checkPath("targetPath", c.targetPath(), problems);
      checkWritable("targetPath", c.targetPath(), problems);
    } else if (!blank(c.sourcePath())
        && c.operation() != null
        && !WRITES_ATTACHMENT.contains(c.operation())
        && !READS_ATTACHMENT.contains(c.operation())) {
      checkWritable("sourcePath", c.sourcePath(), problems);
    }
    return problems;
  }

  private static void checkWritable(String field, String path, List<Problem> problems) {
    if (Path.isValid(path)
        && !Set.of("payload", "tags", "priority").contains(Path.parse(path).root())) {
      problems.add(Problem.error(field, "Only payload, tags and priority can be written: " + path));
    }
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
