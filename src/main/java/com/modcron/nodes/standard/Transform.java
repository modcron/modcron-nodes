// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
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
import com.modcron.node.Overloaded;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.io.OutputStream;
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
            + " be written; the server has no working memory for the work now (the words say how"
            + " much it needs). JSON text to value needs about "
            + Json.COPIES * Json.TREE_FACTOR
            + " times its length (the value, and its copies as the message moves on; on a 128 MB"
            + " server, about 1 to 1.5 MiB of small records)."
            + WorkWait.HELP
            + " It is safe to simulate.")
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

  /** After the server's words, when a wait for working memory ran out. */
  static final String HINT = "A smaller input asks for less.";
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
        return stringify(in, host, value, source, target);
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
            case "json-parse" -> parse(host, s, source);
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

  /**
   * JSON text to a value, with the value's memory reserved first. The lease is left open: the
   * engine gives it back once the message is sent. Closed here when the text is not JSON.
   */
  private static JsonNode parse(NodeHost<Config> host, String s, String source) throws NodeError {
    MemoryLease lease =
        reserve(
            host,
            "json-parse",
            "the text at " + source + " (" + Sizes.count(s.length()) + " characters)",
            Json.treeEstimate(s.length()));
    try {
      return JSON.readTree(s);
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  /**
   * A value to JSON text. Its length is found first by writing it to nothing, so what is reserved
   * is what is built: the UTF-8 bytes, written once into an array of that length, and the string
   * made from them (the JDK's copy of the bytes, its two bytes a character while decoding, and the
   * string itself).
   */
  private static Outputs stringify(
      Message in, NodeHost<Config> host, JsonNode value, String source, String target)
      throws NodeError {
    Counting counted = new Counting();
    JSON.writeValue(counted, value);
    long n = counted.count;
    if (n > MAX_ARRAY) {
      throw new NodeError(
          "Cannot json-stringify: the value at "
              + source
              + " is "
              + Sizes.bytes(n)
              + " as JSON, more than one text can hold");
    }
    MemoryLease lease =
        reserve(
            host,
            "json-stringify",
            "the value at " + source + " (" + Sizes.bytes(n) + " as JSON)",
            MemoryEstimate.bytes(n) + stringFromUtf8(n));
    try {
      byte[] bytes = new byte[(int) n];
      JSON.writeValue(new Filling(bytes), value);
      return Outputs.to(
          "out", Path.parse(target).write(in, text(new String(bytes, StandardCharsets.UTF_8))));
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  /** The longest array the JVM makes. */
  static final long MAX_ARRAY = Integer.MAX_VALUE - 16;

  /**
   * What a string made from {@code bytes} of UTF-8 takes while it is made and after (the JDK's
   * copy of the bytes, two bytes a byte while decoding text outside Latin-1, the result at two
   * bytes a character).
   */
  static long stringFromUtf8(long bytes) {
    return MemoryEstimate.bytes(bytes) + 2 * bytes + MemoryEstimate.text(bytes);
  }

  /**
   * Reserves working memory for one message's work, waiting for it while nothing is held (the
   * reservation is the node's only one); no room: refused in words naming what it was given and
   * what it asked for.
   */
  static MemoryLease reserve(NodeHost<Config> host, String op, String what, long bytes)
      throws NodeError {
    try {
      return WorkWait.reserve(host.memory(), bytes, HINT);
    } catch (Overloaded e) {
      throw new NodeError(
          "Transform cannot "
              + op
              + " "
              + what
              + " now: it needs "
              + Sizes.bytes(bytes)
              + " of working memory. "
              + e.getMessage(),
          e);
    }
  }

  /** Counts what is written to it and keeps nothing. */
  static final class Counting extends OutputStream {
    long count;

    @Override
    public void write(int b) {
      count++;
    }

    @Override
    public void write(byte[] b, int off, int len) {
      count += len;
    }
  }

  /** Writes into an array of the exact length. */
  static final class Filling extends OutputStream {
    private final byte[] into;
    private int at;

    Filling(byte[] into) {
      this.into = into;
    }

    @Override
    public void write(int b) {
      into[at++] = (byte) b;
    }

    @Override
    public void write(byte[] b, int off, int len) {
      System.arraycopy(b, off, into, at, len);
      at += len;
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
