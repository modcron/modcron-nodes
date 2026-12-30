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
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamNode;
import com.modcron.node.StreamOuts;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import tools.jackson.databind.node.ObjectNode;

/**
 * Stream Buffer: a stream in, messages out. Named so because Buffer, the node that limits the rate
 * of messages, already exists.
 */
@NodeType(
    id = "stream-buffer",
    name = "Stream Buffer",
    category = "files",
    icon = "arrows-split",
    outputs = {"out"},
    streamInputs = {"in"},
    simulateSafe = true,
    description =
        """
        Turns a stream into messages: connect a stream output, such as File Read's 'stream', \
        to its stream input. This is how a large file is read: File Read (Read as: stream) → \
        Stream Buffer → any node.

        ## What it does

        - 'split' (the default) sends one message per piece of the stream, cut on a delimiter \
        (a line end by default): payload `{text, index}`, or `{index, size}` with the piece as \
        an attachment. It sends each piece only when the nodes after it have room, and reads no \
        further while it waits, so the source waits too: nothing is refused or lost, and a \
        file of any size goes through the smallest server.
        - 'whole' sends one message when the stream has ended, with all of it as text (`{text, \
        size}`) or as an attachment (`{size, name}`), up to its size limit.

        ## Output

        Each message descends from the message the stream started from (its tags and trace go \
        on), and pieces are numbered from 0 in `payload.index`.

        When the stream has ended, 'ended' says how it ended, with the bytes read and the \
        messages sent.

        The last message made of a stream carries the tag `end-of-stream` (Mark the end: on \
        the last piece by default, or an empty message after it for a stream that arrives \
        slowly), and `delimiter-at-end` too when the stream ended with the delimiter, so a \
        Stream node collecting the messages back into a stream knows where it ends.

        ## Limits

        A piece longer than Largest piece, or a stream over the size limit in 'whole', fails \
        the stream: never cut short, and the pieces before it have gone on.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        A piece longer than Largest piece, or a stream over the size limit in 'whole', fails \
        the stream, in words, to the error output.

        A message sent to it (not a stream) goes to the error output.

        ## Good to know

        It changes nothing outside, so it is safe to simulate (simulating opens no stream).""")
public class StreamBuffer implements ProcessNode<StreamBuffer.Config>, StreamNode<StreamBuffer.Config> {
  static final int DEFAULT_LARGEST_PIECE = (int) Sizes.MIB;
  static final int MAX_LARGEST_PIECE = (int) (16 * Sizes.MIB);
  static final int DEFAULT_SIZE_MIB = 4;
  static final int MAX_SIZE_MIB = 256;

  /** The tag on the last message made of a stream, for Stream's Collect mode to close on. */
  static final String END_TAG = "end-of-stream";

  /**
   * The second tag on the last piece, when the stream ended with the delimiter: Stream's Collect
   * mode then writes its separator after the last message too, so a file passes through unchanged.
   */
  static final String DELIMITER_AT_END_TAG = "delimiter-at-end";

  public record Config(
      @Field(
              label = "Mode",
              kind = FieldKind.SELECT,
              options = {"split", "whole"},
              defaultValue = "\"split\"",
              help =
                  "split: one message per piece, cut on Delimiter, sent as the flow has room."
                      + " whole: one message with all of the stream, when it has ended, up to the"
                      + " size limit.")
          String mode,
      @Field(
              label = "Delimiter",
              kind = FieldKind.TEXT,
              defaultValue = "\"\\\\n\"",
              showWhen = "mode=split",
              help =
                  "What ends a piece; it is not part of the piece. The default, "
                  + "\\n, is a line end: a CR before it is left out too, so lines "
                  + "ending in CRLF (Windows) come out the same as lines ending in "
                  + "LF.\n\n"
                  + "As text: \\r, \\n, \\t, \\0 and \\\\ stand for themselves, and the "
                  + "text is encoded in Encoding. As hex: pairs of digits, such as "
                  + "1e or 0d 0a.")
          String delimiter,
      @Field(
              label = "Delimiter is",
              kind = FieldKind.SELECT,
              options = {"text", "hex"},
              defaultValue = "\"text\"",
              showWhen = "mode=split",
              help = "Whether Delimiter is written as text or as hex digits.")
          String delimiterAs,
      @Field(
              label = "Largest piece (bytes)",
              kind = FieldKind.NUMBER,
              defaultValue = "1048576",
              showWhen = "mode=split",
              help =
                  "The longest piece, in bytes, without its delimiter: 1 to "
                  + "16,777,216 (16 MB), default 1 MB.\n\n"
                  + "A longer one fails the stream, in words, with where it starts; "
                  + "the pieces before it have gone on.")
          Integer largestPiece,
      @Field(
              label = "Skip empty pieces",
              kind = FieldKind.BOOLEAN,
              showWhen = "mode=split",
              help =
                  "Sends no message for an empty piece, such as a blank line (still counted in"
                      + " payload.index). Off by default.")
          Boolean skipEmpty,
      @Field(
              label = "Size limit (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "4",
              showWhen = "mode=whole",
              help =
                  "The most the stream may carry, in MB (1 to 256, default 4). It is reserved from"
                      + " the server's working memory before the stream is read. A longer stream"
                      + " fails, in words, and nothing is sent: it is never cut short. For more, use"
                      + " split.")
          Integer sizeLimitMib,
      @Field(
              label = "Send as",
              kind = FieldKind.SELECT,
              options = {"text", "attachment"},
              defaultValue = "\"text\"",
              help =
                  "What each message holds.\n\n"
                  + "- text: the piece (or the whole stream) as text in "
                  + "payload.text, decoded in Encoding.\n"
                  + "- attachment: its bytes as they are, as an attachment named "
                  + "after the stream (such as the file's name), for binary data.")
          String sendAs,
      @Field(
              label = "Encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "Windows-1252", "ISO-8859-1", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              help =
                  "The character encoding of the text: the stream's for Send as "
                  + "text, and the Delimiter's when it is written as text.\n\n"
                  + "- UTF-8 for most files.\n"
                  + "- Windows-1252 for files saved by Excel on Windows in Western "
                  + "Europe.\n"
                  + "- ISO-8859-1 for older Latin-1 files.\n"
                  + "- UTF-16 for files with a UTF-16 byte order mark (big-endian "
                  + "without one).\n\n"
                  + "A byte order mark at the start is dropped from text. Bytes not "
                  + "valid in the encoding become �.")
          String encoding,
      @Field(
              label = "Mark the end",
              kind = FieldKind.SELECT,
              options = {"last-piece", "empty-message", "no"},
              defaultValue = "\"last-piece\"",
              newNodeValue = "\"empty-message\"",
              help =
                  "Puts the tag end-of-stream at the end of the messages made of a "
                  + "stream, so a Stream node collecting them back into one stream "
                  + "knows where it ends.\n\n"
                  + "- empty-message (new nodes start with it): each piece leaves at "
                  + "once, and one message with no text ({index}) carries the tag "
                  + "after the last piece, for event streams and other slow sources.\n"
                  + "- last-piece (nodes saved before keep it): the last message "
                  + "carries the tag. Each piece waits for the next one, so a slow "
                  + "stream delivers a piece late; choose 'empty-message' or 'no' to "
                  + "get pieces at once. If the stream fails, the piece being held "
                  + "is sent first, without the tag (the stream did not end "
                  + "cleanly), and then the failure.\n"
                  + "- no: no tag.\n\n"
                  + "When the stream ended with the delimiter (a file whose last "
                  + "line ends in a line end), the tagged message also gets the tag "
                  + "delimiter-at-end, and Stream writes its separator after the "
                  + "last line, so a file passes through unchanged. Other messages "
                  + "never carry these tags.")
          String markEnd) {
    /** How the end is marked: last-piece (also for a node saved before), empty-message or no. */
    String endMark() {
      return markEnd == null || markEnd.isBlank() ? "last-piece" : markEnd;
    }
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    throw new NodeError(
        "Stream Buffer takes streams, not messages: connect a stream output (such as File Read's"
            + " 'stream', with Read as: stream) to its stream input.");
  }

  @Override
  public void onStream(StreamIn in, StreamOuts outs, StreamHost<Config> host) throws Exception {
    Config c = host.config();
    if ("whole".equals(c.mode())) whole(in, c, host);
    else split(in, c, host);
  }

  private static boolean asText(Config c) {
    return !"attachment".equals(c.sendAs());
  }

  /** The stream's name for an attachment: the last part of its name, or "stream". */
  static String name(StreamIn in) {
    String n = in.info().name();
    if (n == null || n.isBlank()) return "stream";
    int slash = Math.max(n.lastIndexOf('/'), n.lastIndexOf('\\'));
    return slash < 0 ? n : n.substring(slash + 1);
  }

  static String contentType(StreamIn in) {
    String t = in.info().contentType();
    return t == null || t.isBlank() ? FileNodes.contentType(name(in)) : t;
  }

  /** How the text is decoded and split: the charset of a piece, and a byte order mark to skip. */
  record Text(Charset charset, int unit, int bom) {}

  static Text text(Charset cs, byte[] start, boolean asText) {
    if (cs.equals(StandardCharsets.UTF_16)) {
      boolean le = start.length >= 2 && start[0] == (byte) 0xFF && start[1] == (byte) 0xFE;
      boolean be = start.length >= 2 && start[0] == (byte) 0xFE && start[1] == (byte) 0xFF;
      return new Text(
          le ? StandardCharsets.UTF_16LE : StandardCharsets.UTF_16BE, 2, asText && (le || be) ? 2 : 0);
    }
    return new Text(cs, 1, asText ? LineSplitter.bomLength(cs, start) : 0);
  }

  /** The delimiter's bytes for this config and text; a refusal in words for a wrong one. */
  static byte[] delimiter(Config c, Text t) throws NodeError {
    String d = c.delimiter() == null || c.delimiter().isEmpty() ? "\\n" : c.delimiter();
    try {
      if ("hex".equals(c.delimiterAs())) return NetworkNodes.parseHex(d);
      String text = NetworkNodes.unescape(d);
      byte[] b = text.getBytes(t.charset());
      if (b.length == 0) throw new NodeError("Delimiter is empty: give the text or bytes that end a piece.");
      return b;
    } catch (IllegalArgumentException e) {
      throw new NodeError("Delimiter: " + e.getMessage());
    }
  }

  /** Whether the delimiter is a line end, after which a CR before it is left out too. */
  static boolean lineEnd(Config c) {
    if ("hex".equals(c.delimiterAs())) return false;
    return c.delimiter() == null || c.delimiter().isEmpty() || c.delimiter().equals("\\n");
  }

  private static void split(StreamIn in, Config c, StreamHost<Config> host) throws Exception {
    boolean asText = asText(c);
    int largest = c.largestPiece() == null ? DEFAULT_LARGEST_PIECE : c.largestPiece();
    boolean skipEmpty = Boolean.TRUE.equals(c.skipEmpty());
    Charset cs = TextDecoding.charset(c.encoding());
    // the encoding decides the delimiter's bytes and the unit it is matched on (two for UTF-16),
    // and a byte order mark at the start is looked for without losing a byte
    PushbackInputStream body = new PushbackInputStream(in.body(), 3);
    byte[] start = body.readNBytes(3);
    body.unread(start);
    Text t = text(cs, start, asText);
    byte[] delimiter = delimiter(c, t);
    int unit = "hex".equals(c.delimiterAs()) ? 1 : t.unit();
    PieceSplitter sp = new PieceSplitter(body, delimiter, unit, lineEnd(c), largest);
    sp.skip(t.bom());
    Message origin = in.origin();
    String name = name(in);
    String type = contentType(in);
    long index = 0;
    String mark = c.endMark();
    boolean hold = mark.equals("last-piece");
    Message held = null; // on the last piece: the piece sent once the next is found, or tagged at the end
    boolean delimitedAtEnd = false; // whether the last piece read was ended by the delimiter
    try {
      while (sp.next()) {
        delimitedAtEnd = sp.delimited();
        int n = sp.length();
        if (n == 0 && skipEmpty) {
          index++;
          continue;
        }
        ObjectNode p = host.json().objectNode();
        Message m;
        if (asText) {
          p.put("text", new String(sp.bytes(), 0, n, t.charset()));
          p.put("index", index);
          m = origin.withPayload(p);
        } else {
          p.put("index", index);
          p.put("size", n);
          m = piece(origin.withPayload(p), host.memory(), sp.bytes(), n, held != null, name, type);
        }
        if (hold) {
          if (held != null) host.send("out", held);
          held = tagged(m, false);
        } else host.send("out", mark.equals("no") ? m : tagged(m, false));
        index++;
      }
      Message last = null;
      if (held != null) last = tagged(held, true);
      else if (mark.equals("empty-message"))
        last = tagged(origin.withPayload(host.json().objectNode().put("index", index)), true);
      if (last != null) {
        if (delimitedAtEnd) last = withTag(last, DELIMITER_AT_END_TAG);
        host.send("out", last);
      }
    } catch (PieceSplitter.TooLong e) {
      if (held != null) host.send("out", held); // the stream failed: no piece is the last
      throw new NodeError(
          "Piece "
              + Sizes.count(index)
              + " of the stream"
              + (in.info().name() == null ? "" : " " + in.info().name())
              + ", from byte "
              + Sizes.count(sp.start())
              + ", is longer than Largest piece ("
              + Sizes.words(largest)
              + ") with no delimiter in it: raise Largest piece (at most 16 MB), or check"
              + " Delimiter and Encoding. "
              + (index == 0
                  ? "Nothing was sent"
                  : index == 1
                      ? "The piece before it was sent"
                      : "The " + Sizes.count(index) + " pieces before it were sent")
              + "; the stream failed here.");
    } catch (Exception e) {
      // the stream failed (the sender broke off, or the connection went): the piece held for the next
      // is complete, so it goes on (not as the last: the stream did not end cleanly), then the failure
      Message h = held;
      held = null;
      if (h != null) {
        try {
          host.send("out", h);
        } catch (Exception again) {
        }
      }
      throw e;
    }
  }

  /**
   * The message with a piece as an attachment: its copy out of the buffer is counted in working memory before it is
   * made, and becomes the attachment without another copy. It waits for room only while no piece
   * is held back (a node that holds memory never waits for more); otherwise it gets it at once or
   * is refused in words.
   */
  static Message piece(
      Message m,
      com.modcron.node.NodeMemory memory,
      byte[] buffer,
      int n,
      boolean holding,
      String name,
      String type) {
    String hint = "A lower Largest piece (bytes) asks for less.";
    MemoryLease lease =
        holding
            ? reserveNow(memory, MemoryEstimate.bytes(n), hint)
            : WorkWait.reserve(memory, MemoryEstimate.bytes(n), hint);
    try (lease) {
      byte[] copy = Arrays.copyOf(buffer, n);
      try {
        return m.withAttachment(lease.attachment(name, type, copy));
      } catch (UnsupportedOperationException noServer) {
        return m.withAttachment(name, type, copy); // a host without a server: a plain copy
      }
    }
  }

  private static MemoryLease reserveNow(
      com.modcron.node.NodeMemory memory, long bytes, String hint) {
    try {
      return memory.reserve(bytes);
    } catch (com.modcron.node.Overloaded refused) {
      throw WorkWait.hinted(refused, hint);
    }
  }

  private static void whole(StreamIn in, Config c, StreamHost<Config> host) throws Exception {
    boolean asText = asText(c);
    long limit = (c.sizeLimitMib() == null ? DEFAULT_SIZE_MIB : c.sizeLimitMib()) * Sizes.MIB;
    long known = in.info().length();
    // reserved before a byte is read, so the limit is real: the bytes, and for text the string
    // made of them (two bytes a character at most); the stream's length when it is known and less
    if (known > limit) throw tooLong(in, limit, known);
    long expect = known >= 0 ? known : limit;
    MemoryLease lease =
        WorkWait.reserve(
            host.memory(),
            MemoryEstimate.bytes(expect) + (asText ? 2 * expect : 0),
            "A lower Size limit (MB) asks for less.");
    byte[] all = new byte[(int) Math.min(limit + 1, expect + 1)];
    int size = 0;
    InputStream body = in.body();
    while (true) {
      if (size == all.length) {
        if (size > limit) break;
        // longer than it said it would be: ask for the rest as it comes
        int bigger = (int) Math.min(limit + 1, Math.max(2L * all.length, 64 * Sizes.KIB));
        lease.grow((long) (bigger - all.length) * (asText ? 3 : 1));
        all = Arrays.copyOf(all, bigger);
      }
      int r = body.read(all, size, all.length - size);
      if (r < 0) break;
      size += r;
    }
    if (size > limit) throw tooLong(in, limit, known);
    byte[] bytes = size == all.length ? all : Arrays.copyOf(all, size);
    ObjectNode p = host.json().objectNode();
    Message m;
    if (asText) {
      Text t = text(TextDecoding.charset(c.encoding()), Arrays.copyOf(bytes, Math.min(3, size)), true);
      p.put("text", new String(bytes, t.bom(), size - t.bom(), t.charset()));
      p.put("size", size);
      if (in.info().name() != null) p.put("name", name(in));
      m = in.origin().withPayload(p);
    } else {
      p.put("size", size);
      p.put("name", name(in));
      m = in.origin().withPayload(p).withAttachment(lease.attachment(name(in), contentType(in), bytes));
    }
    switch (c.endMark()) {
      case "no" -> host.send("out", m);
      case "empty-message" -> {
        host.send("out", tagged(m, false));
        host.send("out", tagged(in.origin().withPayload(host.json().objectNode()), true));
      }
      default -> host.send("out", tagged(m, true));
    }
  }

  /**
   * The message with the end tag, or without it and without the delimiter-at-end tag: tags the
   * origin carried are not this stream's end.
   */
  static Message tagged(Message m, boolean last) {
    java.util.Set<String> tags = new java.util.LinkedHashSet<>(m.tags());
    boolean changed = tags.remove(DELIMITER_AT_END_TAG);
    changed |= last ? tags.add(END_TAG) : tags.remove(END_TAG);
    return changed ? m.withTags(tags) : m;
  }

  private static Message withTag(Message m, String tag) {
    java.util.Set<String> tags = new java.util.LinkedHashSet<>(m.tags());
    tags.add(tag);
    return m.withTags(tags);
  }

  private static NodeError tooLong(StreamIn in, long limit, long known) {
    return new NodeError(
        "The stream"
            + (in.info().name() == null ? "" : " " + in.info().name())
            + " is longer than this node's size limit of "
            + Sizes.words(limit)
            + (known > limit ? " (it is " + Sizes.count(known) + " bytes)" : "")
            + ": nothing was sent, and the stream was ended. Raise the size limit (at most"
            + " 256 MB), or use Mode split.");
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.mode() != null && !List.of("split", "whole").contains(c.mode()))
      problems.add(Problem.error("mode", "Choose split or whole."));
    if (c.sendAs() != null && !List.of("text", "attachment").contains(c.sendAs()))
      problems.add(Problem.error("sendAs", "Choose text or attachment."));
    if (c.markEnd() != null && !List.of("last-piece", "empty-message", "no").contains(c.markEnd()))
      problems.add(Problem.error("markEnd", "Choose last-piece, empty-message or no."));
    if (c.delimiterAs() != null && !List.of("text", "hex").contains(c.delimiterAs()))
      problems.add(Problem.error("delimiterAs", "Choose text or hex."));
    String enc = TextDecoding.problem(c.encoding());
    if (enc != null) problems.add(Problem.error("encoding", enc));
    if (!"whole".equals(c.mode()) && enc == null) {
      try {
        byte[] d = delimiter(c, text(TextDecoding.charset(c.encoding()), new byte[0], true));
        if ("text".equals(c.delimiterAs()) || c.delimiterAs() == null)
          if (d.length == 0) problems.add(Problem.error("delimiter", "Give the text that ends a piece."));
      } catch (NodeError e) {
        problems.add(Problem.error("delimiter", e.getMessage()));
      }
    }
    if (c.largestPiece() != null && (c.largestPiece() < 1 || c.largestPiece() > MAX_LARGEST_PIECE))
      problems.add(
          Problem.error("largestPiece", "Largest piece is 1 to 16,777,216 bytes (16 MB)."));
    if (c.sizeLimitMib() != null && (c.sizeLimitMib() < 1 || c.sizeLimitMib() > MAX_SIZE_MIB))
      problems.add(Problem.error("sizeLimitMib", "The size limit is 1 to 256 MB."));
    else if ("whole".equals(c.mode()))
      Capacity.check(
          problems, draft, "sizeLimitMib", "The size limit",
          (c.sizeLimitMib() == null ? DEFAULT_SIZE_MIB : c.sizeLimitMib()) * Sizes.MIB);
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return "no".equals(c.endMark())
        ? com.modcron.node.Facts.none()
        : com.modcron.node.Facts.of(com.modcron.node.Fact.addsTag(END_TAG));
  }
}
