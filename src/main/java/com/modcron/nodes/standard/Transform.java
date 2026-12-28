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
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.Reader;
import java.io.UncheckedIOException;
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
    category = "basics",
    icon = "transform",
    simulateSafe = true,
    description =
        """
        Encodes or decodes the value at a path and writes the result to the same path or to \
        another one. Nothing is changed except the target (and, for the attachment operations, \
        one attachment).

        ## What it does

        Operations:

        - base64, base64url (no padding when encoding), hex and URL encoding and decoding of text;
        - JSON text to value and value to JSON text;
        - UTF-8 text to attachment and back;
        - base64 text to attachment and back;
        - upper case, lower case and trim;
        - Markdown to HTML.

        Encoding and decoding work on UTF-8 text.

        Markdown to HTML follows CommonMark with GitHub's tables and strikethrough \
        (commonmark-java); HTML written in the Markdown is shown as text unless Allow raw HTML \
        is on.

        ## Limits

        A text of more than\s"""
            + Markdown.MAX_CHARS_TEXT
            + """
         characters is refused in Markdown to HTML.

        JSON text to value needs many times the size of the text in working memory: \
        """
            + Json.SIZES_HELP
            + """
         (how much a server can read depends on its memory; a text too large for it is \
        refused in words).

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        These leave by the error output, with the message unchanged:

        - the source path holds no value;
        - the value is not text where text is needed;
        - the input is not valid for the operation (bad base64, odd-length hex, bad percent \
        escape, invalid JSON, decoded bytes that are not UTF-8 text);
        - the named attachment is missing;
        - the target cannot be written;
        - the server has no working memory for the work now (the words say how much it needs).

        ## Good to know

        To rename, remove, list or split attachments, or to turn one into a JSON value in one \
        step, use the Attachments node.

        It is safe to simulate.""")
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
                "trim",
                "markdown-to-html"
              },
              help =
                  "What to do with the value: encode or decode it (base64, base64url, hex, URL),"
                      + " turn JSON text into a value or back, move text to or from an"
                      + " attachment, change its case or trim it, or turn Markdown into HTML."
                      + " Encoding and decoding work on UTF-8 text.")
          String operation,
      @Field(
              intoMessage = true,
              label = "Source path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the value to transform is. Not used by attachment-to-text and"
                      + " attachment-to-base64, which read the attachment named below."
                      + "\n\nA message that came by an error output has its error text at"
                      + " error.what.")
          String sourcePath,
      @Field(
              label = "Target path",
              kind = FieldKind.PATH,
              help =
                  "Where to write the result. Leave empty to write back to the source path."
                      + "\n\nOnly payload, tags and priority can be written. Not used by"
                      + " text-to-attachment and base64-to-attachment, which write the attachment"
                      + " named below.")
          String targetPath,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              help =
                  "The attachment to create or read, for the four operations that have 'attachment'"
                      + " in their name. Creating one with a name that is already there replaces"
                      + " it.\n\nTo rename or remove an attachment, use the Attachments node.")
          String attachmentName,
      @Field(
              label = "Content type",
              kind = FieldKind.TEXT,
              defaultValue = "\"text/plain; charset=utf-8\"",
              help =
                  "The content type given to a new attachment (text-to-attachment and"
                      + " base64-to-attachment). Leave empty for the default.")
          String contentType,
      @Field(
              label = "Allow raw HTML",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=markdown-to-html",
              help =
                  "Off (the default): HTML written in the Markdown is shown as text, and link and"
                      + " image addresses other than http, https and mailto (and data, for images)"
                      + " are left empty (links get rel=\"nofollow\"). On: HTML in the Markdown goes"
                      + " into the result as it is, scripts and all.\n\nTurn it on only for Markdown you"
                      + " wrote yourself, never for text from outside (a chat message, a web form, an"
                      + " AI reply) when the HTML is shown in a browser or sent as mail.")
          Boolean allowHtml) {
    /** The fields before Allow raw HTML, for configs made by hand. */
    public Config(
        String operation,
        String sourcePath,
        String targetPath,
        String attachmentName,
        String contentType) {
      this(operation, sourcePath, targetPath, attachmentName, contentType, null);
    }
  }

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
          "trim",
          "markdown-to-html");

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
        case "markdown-to-html" -> {
          return markdown(in, host, s, source, target, Boolean.TRUE.equals(c.allowHtml()));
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
   * Markdown to HTML, at most {@link Markdown#MAX_CHARS} characters, with what the parsed document
   * and the HTML take reserved first. The lease is left open: the engine gives it back once it has
   * sent the message.
   */
  private static Outputs markdown(
      Message in, NodeHost<Config> host, String s, String source, String target, boolean allowHtml)
      throws NodeError {
    String what = "the text at " + source + " (" + Sizes.count(s.length()) + " characters)";
    if (s.length() > Markdown.MAX_CHARS)
      throw new NodeError(
          "Cannot markdown-to-html "
              + what
              + ": the most is "
              + Sizes.count(Markdown.MAX_CHARS)
              + " characters. Nothing was converted.");
    MemoryLease lease = reserve(host, "markdown-to-html", what, Markdown.estimate(s));
    try {
      return Outputs.to("out", Path.parse(target).write(in, text(Markdown.toHtml(s, allowHtml))));
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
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
            Json.treeEstimate(s));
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
              + Sizes.words(n)
              + " as JSON, more than one text can hold");
    }
    MemoryLease lease =
        reserve(
            host,
            "json-stringify",
            "the value at " + source + " (" + Sizes.words(n) + " as JSON)",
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
              + Sizes.words(bytes)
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

  // text, bytes and base64, with their memory

  /**
   * Text to base64: the text is encoded to UTF-8 a piece at a time ({@link LargeText#write})
   * straight into the base64 bytes, one array of the exact length (no array of the whole text's
   * UTF-8), then the string made from them (Latin-1, one byte a character).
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
        LargeText.write(s, StandardCharsets.UTF_8, false, base64);
      } catch (IOException never) {
        throw new UncheckedIOException(never); // an array is written
      }
      String encoded = new String(out, StandardCharsets.ISO_8859_1);
      return Outputs.to("out", Path.parse(target).write(in, text(encoded)));
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
    }
  }

  /**
   * Base64 to text with no array of the base64 or of the decoded bytes: the text is decoded as a
   * stream (whitespace left out, then base64, then UTF-8) twice, first to measure it, then to build
   * it from pieces ({@link LargeText}). What is held is the pieces and the text, reserved once
   * between the two reads.
   */
  private static Outputs decode(
      Message in, NodeHost<Config> host, String s, String source, String target, boolean url)
      throws NodeError {
    String op = url ? "base64url-decode" : "base64-decode";
    String what = "the text at " + source + " (" + Sizes.count(s.length()) + " characters)";
    Base64.Decoder decoder = url ? Base64.getUrlDecoder() : Base64.getDecoder();
    LargeText.Measure m;
    try {
      Base64Chars chars = new Base64Chars(s);
      m = LargeText.measure(utf8Reader(decoder.wrap(chars)));
      // a stream decoder stops at padding; anything after it is refused, as decode(byte[]) does
      if (chars.more()) {
        throw new NodeError(
            "Cannot " + op + ": the text goes on after the base64 padding, at character " + chars.at);
      }
    } catch (CharacterCodingException e) {
      throw new NodeError(
          "The decoded value is not UTF-8 text; to keep binary data use an attachment operation", e);
    } catch (IOException e) {
      throw new NodeError("Cannot " + op + ": " + e.getMessage(), e);
    }
    MemoryLease lease = reserve(host, op, what, m.building());
    try {
      String decoded;
      try {
        decoded = LargeText.build(utf8Reader(decoder.wrap(new Base64Chars(s))), m);
      } catch (IOException e) {
        throw new UncheckedIOException(e); // the same text, read again
      }
      return Outputs.to("out", Path.parse(target).write(in, text(decoded)));
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
    }
  }

  /**
   * The characters of a base64 text as bytes, one at a time, whitespace left out (as \s matches
   * it); a character beyond Latin-1 cannot be base64 and is refused as the decoder would.
   */
  static final class Base64Chars extends java.io.InputStream {
    private final String s;
    private int at;

    Base64Chars(String s) {
      this.s = s;
    }

    /** Whether anything but whitespace is left unread. */
    boolean more() {
      for (int i = at; i < s.length(); i++) if (!isSpace(s.charAt(i))) return true;
      return false;
    }

    @Override
    public int read() throws IOException {
      while (at < s.length()) {
        char c = s.charAt(at++);
        if (isSpace(c)) continue;
        if (c > 0xFF) throw new IOException("Illegal base64 character " + Integer.toString(c, 16));
        return c;
      }
      return -1;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      int n = 0;
      while (n < len) {
        int c = read();
        if (c < 0) break;
        b[off + n++] = (byte) c;
      }
      return n == 0 && len > 0 ? -1 : n;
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
      byte[] bytes;
      try {
        bytes = LargeText.encode(s, StandardCharsets.UTF_8, false, b);
      } catch (IOException never) {
        throw new UncheckedIOException(never); // counted above, written to an array
      }
      return Outputs.to("out", withAttachment(in, lease, name, type, bytes));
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
              + Sizes.words(bytes.length)
              + ", more than one text can hold as base64");
    }
    MemoryLease lease =
        reserve(
            host,
            "attachment-to-base64",
            "the attachment '" + a.name() + "' (" + Sizes.words(bytes.length) + ")",
            MemoryEstimate.bytes(e) + latin1(e));
    try {
      return Outputs.to(
          "out", Path.parse(target).write(in, text(Base64.getEncoder().encodeToString(bytes))));
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
    }
  }

  /**
   * An attachment to text: plain ASCII is one copy of the bytes; anything else is measured first
   * (and checked as UTF-8), then built from pieces ({@link LargeText}), the pieces and the text at
   * one or two bytes a character, reserved between the two reads.
   */
  private static Outputs attachmentToText(
      Message in, NodeHost<Config> host, Attachment a, String target) throws NodeError {
    byte[] bytes = a.bytesDoNotModify();
    String op = "attachment-to-text";
    String what = "the attachment '" + a.name() + "' (" + Sizes.words(bytes.length) + ")";
    MemoryLease lease = null;
    try {
      String t;
      if (ascii(bytes)) {
        lease = reserve(host, op, what, latin1(bytes.length));
        t = new String(bytes, StandardCharsets.US_ASCII);
      } else {
        LargeText.Measure m = measure(bytes, "The attachment '" + a.name() + "'");
        lease = reserve(host, op, what, m.building());
        t = build(bytes, m);
      }
      return Outputs.to("out", Path.parse(target).write(in, text(t)));
    } catch (RuntimeException | NodeError ex) {
      if (lease != null) lease.close();
      throw ex;
    }
  }

  private static LargeText.Measure measure(byte[] bytes, String whose) throws NodeError {
    try {
      return LargeText.measure(utf8Reader(bytes));
    } catch (CharacterCodingException e) {
      throw new NodeError(
          whose + " is not UTF-8 text; to keep binary data use an attachment operation", e);
    } catch (IOException e) {
      throw new UncheckedIOException(e); // an array is read
    }
  }

  static String build(byte[] bytes, LargeText.Measure m) {
    try {
      return LargeText.build(utf8Reader(bytes), m);
    } catch (IOException e) {
      throw new UncheckedIOException(e); // the same array, read again
    }
  }

  static boolean ascii(byte[] bytes) {
    for (byte b : bytes) if (b < 0) return false;
    return true;
  }

  /** Reads UTF-8, failing at the first byte that is not. */
  static Reader utf8Reader(byte[] bytes) {
    return utf8Reader(new ByteArrayInputStream(bytes));
  }

  private static Reader utf8Reader(java.io.InputStream bytes) {
    return new InputStreamReader(
        bytes,
        StandardCharsets.UTF_8
            .newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT));
  }

  /**
   * The message with the bytes as an attachment, without a copy: the engine counts them as held
   * until the message is sent. On a host without a server (a hand-written test host) a plain one.
   */
  static Message withAttachment(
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

  /** The length of a text in UTF-8, as {@code getBytes} writes it (a lone surrogate as '?'). */
  static long utf8Length(String s) {
    try {
      return LargeText.encodedLength(s, StandardCharsets.UTF_8, false);
    } catch (IOException never) {
      throw new UncheckedIOException(never); // counted, nothing kept
    }
  }

  /** How many whitespace characters a text has (as \s matches them). */
  static int whitespace(String s) {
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
  static byte[] base64Bytes(String s, int length) {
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
