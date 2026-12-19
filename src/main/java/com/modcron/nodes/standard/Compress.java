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
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.StreamFailed;
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamInfo;
import com.modcron.node.StreamNode;
import com.modcron.node.StreamOuts;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipException;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "compress",
    name = "Compress",
    category = "files",
    icon = "file-zip",
    simulateSafe = true,
    streamInputs = {"in"},
    streamOutputs = {"stream"},
    description =
        """
        Compresses data with gzip, or decompresses gzip, on messages and on streams. On a \
        message it reads an attachment, or text at a path, and gives an attachment, or text at \
        a result path (compressed data as text is base64).

        ## What it does

        On a stream, what reaches the stream input 'in' leaves compressed or decompressed on \
        the stream output 'stream', at the pipe's pace, whatever its size.

        A gzip of several members is read as one.

        ## Limits

        Decompressing a message stops at Largest result (16 MB by default); on a stream there \
        is no such limit. Both refuse data that would decompress to more than 1,000 times its \
        compressed size, as no real data does.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        These go to the error output with the message unchanged and the reason in words (on a \
        stream, they fail the stream):

        - the attachment or text is missing;
        - the data is not gzip, is cut short or is damaged;
        - the result would pass Largest result or the 1,000 times guard;
        - decompressed data asked for as text is not valid UTF-8;
        - base64 text that is not base64.

        ## Good to know

        It changes nothing outside the message, so it is safe to simulate; simulating opens no \
        stream.

        For zip archives, use Zip.""")
public class Compress implements ProcessNode<Compress.Config>, StreamNode<Compress.Config> {
  static final String GZIP_TYPE = "application/gzip";
  static final Set<String> OPERATIONS = Set.of("compress", "decompress");
  static final int DEFAULT_LEVEL = 6;
  static final int DEFAULT_LARGEST_MIB = 16;
  static final int MAX_LARGEST_MIB = 256;
  /** Decompressed data may be at most this many times its compressed size. */
  static final int MAX_RATIO = 1000;
  /** The size of the pieces a stream is read and written in. */
  static final int PIECE = 64 * 1024;

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {"compress", "decompress"},
              defaultValue = "\"compress\"",
              help = "compress: data in, gzip out. decompress: gzip in, the data out.")
          String operation,
      @Field(
              label = "Input",
              kind = FieldKind.SELECT,
              options = {"attachment", "text"},
              defaultValue = "\"attachment\"",
              help =
                  "For messages: where the data is.\n\n"
                  + "- attachment: an attachment of the message.\n"
                  + "- text: the text at Property; compress takes it as UTF-8, "
                  + "decompress takes it as base64.\n\n"
                  + "A stream on the stream input needs no setting.")
          String input,
      @Field(
              label = "Attachment",
              kind = FieldKind.TEXT,
              showWhen = "input=attachment",
              help =
                  "The name of the attachment to read. Empty: the message's only attachment (a"
                      + " message with several needs the name here). The attachment read leaves"
                      + " the message.")
          String attachmentName,
      @Field(
              intoMessage = true,
              label = "Property",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "input=text",
              help = "Where the text is, such as payload or payload.data.")
          String property,
      @Field(
              label = "Output",
              kind = FieldKind.SELECT,
              options = {"attachment", "text"},
              defaultValue = "\"attachment\"",
              help =
                  "For messages: what the result is.\n\n"
                  + "- attachment: an attachment named Result name.\n"
                  + "- text: at Result path; compress writes the gzip as base64, "
                  + "decompress writes the data as UTF-8 text (data that is not "
                  + "valid UTF-8 goes to the error output).")
          String output,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "output=text",
              help = "Where the text result is written, such as payload or payload.gz.")
          String resultPath,
      @Field(
              label = "Result name",
              kind = FieldKind.TEXT,
              showWhen = "output=attachment",
              help =
                  "The name of the attachment made. Empty: compress adds .gz to the attachment's"
                      + " name (data.gz for text); decompress takes .gz or .gzip off it (data for"
                      + " text, or the name with .out added).")
          String resultName,
      @Field(
              label = "Level",
              kind = FieldKind.NUMBER,
              defaultValue = "6",
              showWhen = "operation=compress",
              help = "1 (fastest) to 9 (smallest, slowest). Default 6.")
          Integer level,
      @Field(
              label = "Largest result (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "16",
              showWhen = "operation=decompress",
              help =
                  "For messages: the most the decompressed data may be, in MB, 1 "
                  + "to 256, default 16. A stream has no such limit: it flows at the "
                  + "pipe's pace. On both, data may not decompress to more than "
                  + "1,000 times its compressed size.\n\n"
                  + "The result is passed on whole, so on a small server do not hand "
                  + "a script (a Function node, say) texts over about a megabyte. A "
                  + "larger result needs a server with the memory for it: the draft "
                  + "warns when this is more than the server gives a node. Data that "
                  + "decompresses to more goes to the error output, naming this "
                  + "setting.")
          Integer largestResultMib) {}

  // ---------------------------------------------------------------- messages

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    // What is built here is asked for first (working memory). The lease is left open: the result's
    // bytes stay counted until the engine has sent the message, then it gives the lease back.
    MemoryLease lease =
        new FirstReserve(
            host.memory(),
            decompressing(c) ? "A lower Largest result (MB) asks for less." : "A smaller input asks for less.");
    Input input = input(in, c, lease);
    Message out = input.attachment() == null ? in : in.withoutAttachment(input.attachment().name());
    if (decompressing(c) && text(c.output())) {
      String path = blank(c.resultPath()) ? "payload" : c.resultPath().strip();
      String value = decompressText(input, c, lease);
      try {
        return Outputs.to("out", Path.parse(path).write(out, host.json().stringNode(value)));
      } catch (IllegalArgumentException e) {
        throw new NodeError("Cannot write the result to " + path + ": " + e.getMessage(), e);
      }
    }
    byte[] result = decompressing(c) ? decompress(input, c, lease) : compress(input, c, lease);
    if (text(c.output())) {
      String path = blank(c.resultPath()) ? "payload" : c.resultPath().strip();
      // base64 is made as bytes, then copied into the text: both one byte a character
      lease.grow(MemoryEstimate.text(4L * ((result.length + 2) / 3)));
      String value = Base64.getEncoder().encodeToString(result);
      try {
        return Outputs.to("out", Path.parse(path).write(out, host.json().stringNode(value)));
      } catch (IllegalArgumentException e) {
        throw new NodeError("Cannot write the result to " + path + ": " + e.getMessage(), e);
      }
    }
    String name = resultName(c, input);
    String type = decompressing(c) ? FileNodes.contentType(name) : GZIP_TYPE;
    if (out.attachments().containsKey(name))
      throw new NodeError(
          "The message already has an attachment named '"
              + Unpacking.shown(name)
              + "': set Result name to another name.");
    // the result leaves without a copy: the engine counts it as held until the message is sent
    return Outputs.to("out", out.withAttachment(lease.attachment(name, type, result)));
  }

  /**
   * What a message's data is: its bytes (or, for text to compress, the text, turned into UTF-8 as
   * it is packed), and the attachment or the path they came from.
   */
  record Input(byte[] bytes, String text, Attachment attachment, String path) {
    Input(byte[] bytes, Attachment attachment, String path) {
      this(bytes, null, attachment, path);
    }

    String what() {
      return attachment != null ? "the attachment " + Unpacking.shown(attachment.name()) : "the text at " + path;
    }
  }

  private static Input input(Message in, Config c, MemoryLease lease) throws NodeError {
    if (!text(c.input())) {
      Attachment a = attachment(in, c);
      return new Input(a.bytesDoNotModify(), a, null);
    }
    String path = blank(c.property()) ? "payload" : c.property().strip();
    JsonNode v;
    try {
      v = Path.parse(path).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Property: " + e.getMessage(), e);
    }
    if (v == null || v.isMissingNode() || v.isNull())
      throw new NodeError("There is no text at " + path + " in the message.");
    if (!v.isString())
      throw new NodeError(path + " is not text (it is " + v.getNodeType().name().toLowerCase() + ").");
    String s = v.asString();
    if (!decompressing(c)) return new Input(null, s, null, path);
    lease.grow(MemoryEstimate.bytes(3L * s.length() / 4 + 3));
    try {
      return new Input(Base64.getDecoder().decode(s.strip()), null, path);
    } catch (IllegalArgumentException e) {
      throw new NodeError(
          "The text at " + path + " is not base64, so it cannot be gzip data to decompress: " + e.getMessage(), e);
    }
  }

  private static Attachment attachment(Message in, Config c) throws NodeError {
    Map<String, Attachment> all = in.attachments();
    String op = decompressing(c) ? "decompress" : "compress";
    if (!blank(c.attachmentName())) {
      Attachment a = all.get(c.attachmentName().strip());
      if (a == null)
        throw new NodeError(
            "The message has no attachment named '"
                + Unpacking.shown(c.attachmentName().strip())
                + "'"
                + (all.isEmpty() ? "." : " (it has: " + String.join(", ", all.keySet()) + ")."));
      return a;
    }
    if (all.isEmpty())
      throw new NodeError(
          "The message has no attachment to " + op + ". Set Input to text to " + op + " text.");
    if (all.size() > 1)
      throw new NodeError(
          "The message has "
              + all.size()
              + " attachments ("
              + String.join(", ", all.keySet())
              + "): name the one to "
              + op
              + " in Attachment.");
    return all.values().iterator().next();
  }

  private static byte[] compress(Input input, Config c, MemoryLease lease) throws NodeError {
    byte[] data = input.bytes();
    String text = input.text();
    long length;
    try {
      length = text != null ? LargeText.encodedLength(text, StandardCharsets.UTF_8, false) : data.length;
    } catch (IOException e) {
      throw new NodeError("The text could not be turned into UTF-8: " + FileNodes.words(e), e);
    }
    long bound = Zip.packedBound(length, 1);
    // the packed bytes while they are made and the copy that leaves (one copy, above
    // Packing.TWO_PASSES_FROM), in one go
    lease.grow(Packing.copies(bound) * MemoryEstimate.bytes(bound));
    int level = level(c);
    try {
      return Packing.pack(
          bound,
          out -> {
            try (OutputStream z = gzip(out, level)) {
              // a text is turned into UTF-8 as it is packed (each pass), with no copy of it
              if (text != null) LargeText.write(text, StandardCharsets.UTF_8, false, z);
              else z.write(data);
            }
          });
    } catch (IOException e) {
      throw new NodeError("The gzip could not be made: " + FileNodes.words(e), e);
    }
  }

  private static byte[] decompress(Input input, Config c, MemoryLease lease) throws NodeError {
    byte[] gz = input.bytes();
    if (gz.length < 2 || (gz[0] & 0xFF) != 0x1f || (gz[1] & 0xFF) != 0x8b)
      throw new NodeError(notGzip(input.what(), gz.length == 0));
    long limit = largest(c) * Sizes.MIB;
    long ratioLimit = (long) MAX_RATIO * gz.length;
    // the size gzip says its last member decompresses to (its last four bytes), when believable,
    // is reserved at once; otherwise the result grows by doubling, each time asking first
    long said =
        gz.length < 18
            ? -1
            : (gz[gz.length - 4] & 0xFFL)
                | (gz[gz.length - 3] & 0xFFL) << 8
                | (gz[gz.length - 2] & 0xFFL) << 16
                | (gz[gz.length - 1] & 0xFFL) << 24;
    long cap = Math.min(limit, ratioLimit);
    Unpacking.Bytes out = new Unpacking.Bytes(said > 0 && said <= cap ? said : -1, cap, lease);
    byte[] buf = new byte[16 * 1024];
    long size = 0;
    try (InputStream z = new GZIPInputStream(new ByteArrayInputStream(gz), buf.length)) {
      for (int r; (r = z.read(buf)) > 0; ) {
        size += r;
        if (size > limit)
          throw new NodeError(
              "The gzip data in "
                  + input.what()
                  + " decompresses to more than "
                  + Sizes.words(limit)
                  + ", the limit set by Largest result (MB); nothing was decompressed.");
        if (size > ratioLimit) throw new NodeError(ratioWords(input.what()));
        out.write(buf, 0, r);
      }
    } catch (Unpacking.GrowRefused e) {
      throw e.error;
    } catch (IOException e) {
      throw new NodeError(damaged(input.what(), e), e);
    }
    return out.take();
  }

  /**
   * Gzip data as text: decompressed twice, once to count the characters, once into a builder of
   * that size (see {@link LargeText}), so the decompressed bytes are never held whole; the same
   * limits as for bytes apply to each pass.
   */
  private static String decompressText(Input input, Config c, MemoryLease lease) throws NodeError {
    byte[] gz = input.bytes();
    if (gz.length < 2 || (gz[0] & 0xFF) != 0x1f || (gz[1] & 0xFF) != 0x8b)
      throw new NodeError(notGzip(input.what(), gz.length == 0));
    long limit = largest(c) * Sizes.MIB;
    long ratioLimit = (long) MAX_RATIO * gz.length;
    try {
      LargeText.Measure m = LargeText.measure(utf8(inflated(gz, limit, ratioLimit, input)));
      lease.grow(m.building());
      return LargeText.build(utf8(inflated(gz, limit, ratioLimit, input)), m);
    } catch (Refused e) {
      throw e.error;
    } catch (CharacterCodingException e) {
      throw new NodeError(
          "The decompressed data of "
              + input.what()
              + " is not valid UTF-8 text: set Output to attachment to get it as it is.",
          e);
    } catch (IOException e) {
      throw new NodeError(damaged(input.what(), e), e);
    }
  }

  /** A limit passed while decompressing, in words. */
  private static final class Refused extends IOException {
    private static final long serialVersionUID = 1L;
    final transient NodeError error;

    Refused(NodeError error) {
      super(error.getMessage());
      this.error = error;
    }
  }

  /** The decompressed bytes, refused in words past Largest result or the 1,000 times guard. */
  private static InputStream inflated(byte[] gz, long limit, long ratioLimit, Input input) throws IOException {
    InputStream z = new GZIPInputStream(new ByteArrayInputStream(gz), PIECE);
    return new FilterInputStream(z) {
      long size;

      @Override
      public int read() throws IOException {
        byte[] one = new byte[1];
        return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
      }

      @Override
      public int read(byte[] b, int off, int len) throws IOException {
        int r = super.read(b, off, len);
        if (r > 0) {
          size += r;
          if (size > limit)
            throw new Refused(
                new NodeError(
                    "The gzip data in "
                        + input.what()
                        + " decompresses to more than "
                        + Sizes.words(limit)
                        + ", the limit set by Largest result (MB); nothing was decompressed."));
          if (size > ratioLimit) throw new Refused(new NodeError(ratioWords(input.what())));
        }
        return r;
      }
    };
  }

  private static java.io.Reader utf8(InputStream in) {
    return new java.io.InputStreamReader(
        in,
        StandardCharsets.UTF_8
            .newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT));
  }

  private static String resultName(Config c, Input input) {
    if (!blank(c.resultName())) return c.resultName().strip();
    String name = input.attachment() == null ? "data" : input.attachment().name();
    return decompressing(c) ? decompressedName(name) : name + ".gz";
  }

  /** a.csv.gz is a.csv; a name without .gz or .gzip gets .out. */
  static String decompressedName(String name) {
    if (name.endsWith(".gz") && name.length() > 3) return name.substring(0, name.length() - 3);
    if (name.endsWith(".gzip") && name.length() > 5) return name.substring(0, name.length() - 5);
    return name + ".out";
  }

  // ---------------------------------------------------------------- streams

  @Override
  public void onStream(StreamIn in, StreamOuts outs, StreamHost<Config> host) throws Exception {
    Config c = host.config();
    StreamInfo info = in.info();
    String name = info == null ? null : info.name();
    if (decompressing(c)) {
      String outName = name == null ? null : decompressedName(name);
      String type = outName == null ? null : FileNodes.contentType(outName);
      decompress(in.body(), () -> outs.open("stream", new StreamInfo(outName, type, -1)));
    } else {
      OutputStream out = outs.open("stream", new StreamInfo(name == null ? null : name + ".gz", GZIP_TYPE, -1));
      GZIPOutputStream z = gzip(out, level(c));
      byte[] buf = new byte[PIECE];
      for (int r; (r = in.body().read(buf)) >= 0; ) z.write(buf, 0, r);
      z.finish();
    }
  }

  /** Where a decompressed stream goes, opened once the gzip header has been read. */
  interface Opener {
    OutputStream open() throws IOException;
  }

  /** Decompresses a stream piece by piece, with the 1,000 times guard; fails it in words. */
  static void decompress(InputStream body, Opener opener) throws NodeError, IOException {
    long[] read = {0};
    InputStream counted =
        new FilterInputStream(body) {
          @Override
          public int read() throws IOException {
            int b = super.read();
            if (b >= 0) read[0]++;
            return b;
          }

          @Override
          public int read(byte[] b, int off, int len) throws IOException {
            int n = super.read(b, off, len);
            if (n > 0) read[0] += n;
            return n;
          }
        };
    String what = "the stream";
    GZIPInputStream z;
    try {
      z = new GZIPInputStream(counted, PIECE);
    } catch (StreamFailed e) {
      throw e;
    } catch (EOFException e) {
      throw new NodeError(notGzip(what, read[0] == 0), e);
    } catch (ZipException e) {
      throw new NodeError(notGzip(what, false), e);
    }
    OutputStream out = opener.open();
    byte[] buf = new byte[PIECE];
    long written = 0;
    try {
      for (int r; (r = z.read(buf)) >= 0; ) {
        written += r;
        if (written > (long) MAX_RATIO * Math.max(read[0], 1)) throw new NodeError(ratioWords(what));
        out.write(buf, 0, r);
      }
    } catch (StreamFailed e) {
      throw e;
    } catch (IOException e) {
      if (e.getCause() instanceof StreamFailed f) throw f;
      throw new NodeError(damaged(what, e), e);
    }
  }

  // ---------------------------------------------------------------- shared

  private static GZIPOutputStream gzip(OutputStream out, int level) throws IOException {
    return new GZIPOutputStream(out, PIECE) {
      {
        def.setLevel(level);
      }
    };
  }

  private static String notGzip(String what, boolean empty) {
    return empty
        ? "There is nothing to decompress: " + what + " is empty."
        : "The data in " + what + " is not gzip: it does not start as gzip does.";
  }

  private static String damaged(String what, IOException e) {
    if (e instanceof EOFException)
      return "The gzip data in " + what + " ends too soon: it was cut short.";
    return "The gzip data in "
        + what
        + " is damaged and cannot be decompressed ("
        + FileNodes.words(e)
        + ").";
  }

  private static String ratioWords(String what) {
    return "The gzip data in "
        + what
        + " decompresses to more than "
        + Sizes.count(MAX_RATIO)
        + " times its compressed size, which no real data does: it was refused, and nothing"
        + " more was decompressed.";
  }

  static boolean decompressing(Config c) {
    return "decompress".equals(c.operation());
  }

  private static boolean text(String inputOrOutput) {
    return "text".equals(inputOrOutput);
  }

  private static int level(Config c) {
    return c.level() == null ? DEFAULT_LEVEL : c.level();
  }

  static long largest(Config c) {
    return c.largestResultMib() == null ? DEFAULT_LARGEST_MIB : c.largestResultMib();
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.operation() != null && !OPERATIONS.contains(c.operation()))
      problems.add(Problem.error("operation", "Choose compress or decompress."));
    if (c.input() != null && !List.of("attachment", "text").contains(c.input()))
      problems.add(Problem.error("input", "Choose attachment or text."));
    if (c.output() != null && !List.of("attachment", "text").contains(c.output()))
      problems.add(Problem.error("output", "Choose attachment or text."));
    if (text(c.input()) && !blank(c.property())) Paths.checkPath("property", c.property(), problems);
    if (text(c.output()) && !blank(c.resultPath())) {
      Paths.checkPath("resultPath", c.resultPath(), problems);
      if (Path.isValid(c.resultPath().strip())
          && !Set.of("payload", "tags", "priority").contains(Path.parse(c.resultPath().strip()).root()))
        problems.add(
            Problem.error("resultPath", "Only payload, tags and priority can be written: " + c.resultPath()));
    }
    if (!text(c.output()) && !blank(c.resultName())) {
      String bad = Unpacking.badName(c.resultName().strip());
      if (bad != null)
        problems.add(Problem.error("resultName", "The name is refused because " + bad + "."));
    }
    if (c.level() != null && (c.level() < 1 || c.level() > 9))
      problems.add(Problem.error("level", "Level is 1 to 9."));
    if (c.largestResultMib() != null
        && (c.largestResultMib() < 1 || c.largestResultMib() > MAX_LARGEST_MIB))
      problems.add(
          Problem.error("largestResultMib", "Largest result is 1 to " + MAX_LARGEST_MIB + " MB."));
    else if (decompressing(c))
      Capacity.check(problems, draft, "largestResultMib", "Largest result", largest(c) * Sizes.MIB);
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
