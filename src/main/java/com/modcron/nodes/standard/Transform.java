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
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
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
        String to = blank(c.targetPath()) ? "payload" : target;
        return op.equals("attachment-to-text")
            ? attachmentToText(in, host, a, to)
            : attachmentToBase64(in, host, a, to);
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
        String type = blank(c.contentType()) ? "text/plain; charset=utf-8" : c.contentType();
        return op.equals("text-to-attachment")
            ? textToAttachment(in, host, s, source, c.attachmentName(), type)
            : base64ToAttachment(in, host, s, source, c.attachmentName(), type);
      }
      switch (op) {
        case "base64-encode", "base64url-encode" -> {
          return encode(in, host, s, source, target, op.equals("base64url-encode"));
        }
        case "base64-decode", "base64url-decode" -> {
          return decode(in, host, s, source, target, op.equals("base64url-decode"));
        }
        default -> {}
      }
      JsonNode result =
          switch (op) {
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

  // ------------------------------------------------- text, bytes and base64, with their memory

  /**
   * Text to base64: the text is encoded to UTF-8 a piece at a time straight into the base64 bytes
   * (one array of the exact length, no array of the whole text's UTF-8), then the string made from
   * them (Latin-1, one byte a character).
   */
  private static Outputs encode(
      Message in, NodeHost<Config> host, String s, String source, String target, boolean url)
      throws NodeError {
    String op = url ? "base64url-encode" : "base64-encode";
    long e = base64Length(utf8Length(s), url);
    if (e > MAX_ARRAY) {
      throw new NodeError(
          "Cannot " + op + ": the text at " + source + " is more than one text can hold as base64");
    }
    MemoryLease lease =
        reserve(
            host,
            op,
            "the text at " + source + " (" + Sizes.count(s.length()) + " characters)",
            MemoryEstimate.bytes(e) + latin1(e));
    try {
      byte[] out = new byte[(int) e];
      Base64.Encoder encoder = url ? Base64.getUrlEncoder().withoutPadding() : Base64.getEncoder();
      try (OutputStream base64 = encoder.wrap(new Filling(out))) {
        CharsetEncoder utf8 = utf8Encoder();
        CharBuffer from = CharBuffer.wrap(s);
        ByteBuffer piece = ByteBuffer.allocate(48 * 1024);
        CoderResult r;
        do {
          r = utf8.encode(from, piece, true);
          base64.write(piece.array(), 0, piece.position());
          piece.clear();
        } while (r.isOverflow());
        while (utf8.flush(piece).isOverflow()) {
          base64.write(piece.array(), 0, piece.position());
          piece.clear();
        }
        base64.write(piece.array(), 0, piece.position());
      } catch (java.io.IOException never) {
        throw new java.io.UncheckedIOException(never); // an array is written
      }
      String encoded = new String(out, StandardCharsets.ISO_8859_1);
      return Outputs.to("out", Path.parse(target).write(in, text(encoded)));
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
    }
  }

  /**
   * Base64 to text: the base64 characters as bytes (whitespace left out, one array), the decoded
   * bytes, and the string made from them.
   */
  private static Outputs decode(
      Message in, NodeHost<Config> host, String s, String source, String target, boolean url)
      throws NodeError {
    String op = url ? "base64url-decode" : "base64-decode";
    long m = s.length() - whitespace(s);
    long d = decodedLength(m);
    MemoryLease lease =
        reserve(
            host,
            op,
            "the text at " + source + " (" + Sizes.count(s.length()) + " characters)",
            MemoryEstimate.bytes(m) + MemoryEstimate.bytes(d) + stringFromUtf8(d));
    try {
      byte[] bytes =
          (url ? Base64.getUrlDecoder() : Base64.getDecoder()).decode(base64Bytes(s, (int) m));
      String decoded = utf8Text(bytes, "The decoded value");
      return Outputs.to("out", Path.parse(target).write(in, text(decoded)));
    } catch (RuntimeException | NodeError ex) {
      lease.close();
      throw ex;
    }
  }

  /** Text to an attachment: the UTF-8 bytes in one array of the exact length, kept without a copy. */
  private static Outputs textToAttachment(
      Message in, NodeHost<Config> host, String s, String source, String name, String type)
      throws NodeError {
    long b = utf8Length(s);
    MemoryLease lease =
        reserve(
            host,
            "text-to-attachment",
            "the text at " + source + " (" + Sizes.count(s.length()) + " characters)",
            MemoryEstimate.bytes(b));
    try {
      return Outputs.to("out", withAttachment(in, lease, name, type, utf8(s, b)));
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
    }
  }

  /** Base64 to an attachment: the base64 characters as bytes, and the decoded bytes, kept without a copy. */
  private static Outputs base64ToAttachment(
      Message in, NodeHost<Config> host, String s, String source, String name, String type)
      throws NodeError {
    long m = s.length() - whitespace(s);
    MemoryLease lease =
        reserve(
            host,
            "base64-to-attachment",
            "the text at " + source + " (" + Sizes.count(s.length()) + " characters)",
            MemoryEstimate.bytes(m) + MemoryEstimate.bytes(decodedLength(m)));
    try {
      byte[] bytes = Base64.getDecoder().decode(base64Bytes(s, (int) m));
      return Outputs.to("out", withAttachment(in, lease, name, type, bytes));
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
    }
  }

  /** An attachment to base64: the encoded bytes and the string made from them (Latin-1). */
  private static Outputs attachmentToBase64(
      Message in, NodeHost<Config> host, Attachment a, String target) throws NodeError {
    byte[] bytes = a.bytesDoNotModify();
    long e = base64Length(bytes.length, false);
    if (e > MAX_ARRAY) {
      throw new NodeError(
          "Cannot attachment-to-base64: the attachment '"
              + a.name()
              + "' is "
              + Sizes.bytes(bytes.length)
              + ", more than one text can hold as base64");
    }
    MemoryLease lease =
        reserve(
            host,
            "attachment-to-base64",
            "the attachment '" + a.name() + "' (" + Sizes.bytes(bytes.length) + ")",
            MemoryEstimate.bytes(e) + latin1(e));
    try {
      return Outputs.to(
          "out", Path.parse(target).write(in, text(Base64.getEncoder().encodeToString(bytes))));
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
    }
  }

  /** An attachment to text: checked as UTF-8 first, then the string made from it. */
  private static Outputs attachmentToText(
      Message in, NodeHost<Config> host, Attachment a, String target) throws NodeError {
    byte[] bytes = a.bytesDoNotModify();
    String what = "The attachment '" + a.name() + "'";
    MemoryLease lease =
        reserve(
            host,
            "attachment-to-text",
            "the attachment '" + a.name() + "' (" + Sizes.bytes(bytes.length) + ")",
            stringFromUtf8(bytes, what));
    try {
      return Outputs.to("out", Path.parse(target).write(in, text(new String(bytes, StandardCharsets.UTF_8))));
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
    }
  }

  /**
   * The message with the bytes as an attachment, without a copy: the engine counts them as held
   * until the message is sent. On a host without a server (a hand-written test host) a plain one.
   */
  private static Message withAttachment(
      Message in, MemoryLease lease, String name, String type, byte[] bytes) {
    try {
      return in.withAttachment(lease.attachment(name, type, bytes));
    } catch (UnsupportedOperationException noServer) {
      return in.withAttachment(name, type, bytes);
    }
  }

  /** A string of this many Latin-1 characters (one byte each), such as base64. */
  static long latin1(long chars) {
    return MemoryEstimate.bytes(chars) + 24;
  }

  /** The length of base64 for this many bytes (no padding for base64url). */
  static long base64Length(long bytes, boolean url) {
    return url ? (4 * bytes + 2) / 3 : 4 * ((bytes + 2) / 3);
  }

  /** The most bytes this many base64 characters decode to. */
  static long decodedLength(long chars) {
    return 3 * ((chars + 3) / 4);
  }

  /**
   * The length of a string in UTF-8, as {@code getBytes(UTF_8)} writes it (a lone surrogate as one
   * '?').
   */
  static long utf8Length(String s) {
    long n = 0;
    int len = s.length();
    for (int i = 0; i < len; i++) {
      char c = s.charAt(i);
      if (c < 0x80) n++;
      else if (c < 0x800) n += 2;
      else if (Character.isHighSurrogate(c)
          && i + 1 < len
          && Character.isLowSurrogate(s.charAt(i + 1))) {
        n += 4;
        i++;
      } else if (Character.isSurrogate(c)) n++;
      else n += 3;
    }
    return n;
  }

  /**
   * The UTF-8 bytes of a string of that length, written once into an array of that length.
   * ({@code getBytes} makes an array of three bytes a character first for text outside Latin-1,
   * then copies it.) A lone surrogate becomes '?', as with {@code getBytes}.
   */
  static byte[] utf8(String s, long length) {
    byte[] out = new byte[Math.toIntExact(length)];
    CharsetEncoder encoder = utf8Encoder();
    ByteBuffer to = ByteBuffer.wrap(out);
    CoderResult r = encoder.encode(CharBuffer.wrap(s), to, true);
    if (!r.isUnderflow() || !encoder.flush(to).isUnderflow() || to.hasRemaining()) {
      throw new IllegalStateException("UTF-8 length miscounted"); // never: counted above
    }
    return out;
  }

  /** UTF-8 as {@code getBytes} writes it: a lone surrogate becomes '?'. */
  private static CharsetEncoder utf8Encoder() {
    return StandardCharsets.UTF_8
        .newEncoder()
        .onMalformedInput(CodingErrorAction.REPLACE)
        .onUnmappableCharacter(CodingErrorAction.REPLACE);
  }

  /** How many whitespace characters a text has (as \s matches them). */
  private static int whitespace(String s) {
    int n = 0;
    for (int i = 0; i < s.length(); i++) if (isSpace(s.charAt(i))) n++;
    return n;
  }

  private static boolean isSpace(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == 0x0B || c == '\f' || c == '\r';
  }

  /**
   * The base64 characters of a text as bytes, whitespace left out: one array, with no stripped
   * copy of the text. A character that cannot be base64 is refused as the decoder would.
   */
  private static byte[] base64Bytes(String s, int length) {
    byte[] out = new byte[length];
    int at = 0;
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (isSpace(c)) continue;
      if (c > 0xFF) throw new IllegalArgumentException("Illegal base64 character " + Integer.toString(c, 16));
      out[at++] = (byte) c;
    }
    return out;
  }

  /**
   * What the string made from these UTF-8 bytes takes while it is made and after, checking first
   * that they are UTF-8 text (with a small buffer, not a copy). The JDK copies the bytes once; text
   * outside Latin-1 then takes two bytes a byte while decoding and two bytes a character after.
   */
  static long stringFromUtf8(byte[] bytes, String what) throws NodeError {
    checkUtf8(bytes, what);
    long chars = 0;
    boolean ascii = true;
    boolean latin1 = true;
    for (byte x : bytes) {
      int v = x & 0xFF;
      if (v < 0x80) chars++;
      else if (v >= 0xC0) {
        ascii = false;
        chars += v >= 0xF0 ? 2 : 1; // four bytes: two chars
        if (v > 0xC3) latin1 = false;
      }
    }
    if (ascii) return latin1(bytes.length);
    if (latin1) return MemoryEstimate.bytes(bytes.length) + latin1(chars);
    return MemoryEstimate.bytes(bytes.length) + 2L * bytes.length + MemoryEstimate.text(chars);
  }

  /** The text of UTF-8 bytes, checked first ({@link #stringFromUtf8(byte[], String)}). */
  private static String utf8Text(byte[] bytes, String what) throws NodeError {
    checkUtf8(bytes, what);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static void checkUtf8(byte[] bytes, String what) throws NodeError {
    CharsetDecoder decoder =
        StandardCharsets.UTF_8
            .newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT);
    ByteBuffer from = ByteBuffer.wrap(bytes);
    CharBuffer into = CharBuffer.allocate(8192);
    while (true) {
      CoderResult r = decoder.decode(from, into, true);
      into.clear();
      if (r.isError()) {
        throw new NodeError(
            what + " is not UTF-8 text; to keep binary data use an attachment operation");
      }
      if (r.isUnderflow()) break;
    }
    while (decoder.flush(into).isOverflow()) into.clear();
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
