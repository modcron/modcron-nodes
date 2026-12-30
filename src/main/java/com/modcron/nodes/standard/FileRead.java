// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.FileRef;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.StreamFailed;
import com.modcron.node.StreamInfo;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "file-read",
    name = "File Read",
    category = "files",
    icon = "file-import",
    outputs = {"out", "done"},
    streamOutputs = {"stream"},
    simulateSafe = true,
    description =
        
        """
        Reads a file named by an area and a path, such as `files:in/a.csv`, or by a whole path \
        from the root, such as `/mnt/x/a.csv`, where the server allows any path. Read as chooses \
        what is sent: the whole file as an attachment (the default) or as text, one page of lines \
        or chunks, or a stream of any size. It only reads, so it is safe to simulate.

        ## Output

        - 'attachment' (the default) sends the whole file on as an attachment named after the \
        file, with `{area, path, size, modified}` as the payload.
        - 'text' sends it as text in `payload.text`, beside the same fields.
        - Result path is where 'attachment' and 'text' write these fields. When it is set, the \
        rest of the payload stays; when it is empty, they replace the payload.
        - 'lines' and 'chunks' read the file as one page: one message per line (`{line, number, \
        path}`) or per chunk of bytes (an attachment, with `{index, offset, size, last, path}`), \
        at most Limit of them, each marked as Split marks its parts (tags \
        `split:<depth>:<index>:<count>:<kind>:<group>`), so Join puts them back together. After \
        the parts one message leaves by 'done' with the totals."""
            + Paging.ONE_PAGE_HELP
            + """

        - 'stream' reads a file of any size: it sends the whole file, as bytes in order, on the \
        stream output 'stream', at the pace of the slowest node reading it, and nothing on 'out'. \
        To make messages of it, connect Stream Buffer (one message per line, say); to copy it, \
        File Write's stream input. The stream starts from the message, with `payload.file`, \
        `payload.size` and `payload.modified` set (other payload fields stay). When it has ended, \
        'ended' says how, with the bytes.

        ## Limits

        - 'attachment' and 'text' refuse a file larger than the size limit.
        - Text with characters beyond Latin-1 is held at two bytes a character, twice over while \
        it is made: on a small server, read large text of that kind as lines."""
            + WorkWait.HELP
            + """


        ## Errors

        Every failure goes to the error output in words, naming the file:

        - a missing file (unless 'If missing' is skip);
        - a path leading out of the area;
        - a file over the size limit;
        - a line over the line length limit;
        - a page over the size limit.

        A file that shrinks, or is changed or replaced while it streams, fails the stream whole, \
        in words: nothing after it treats what it had as whole, and File Write leaves no file.

        ## Good to know

        - A file that grows while it is read (a log being written) is read up to the size it had \
        when it started. A file being appended to is read as far as it has been written.
        - Simulating 'stream' opens no stream, and the node log shows the file, its size and its \
        first 200 bytes.""")
public class FileRead implements ProcessNode<FileRead.Config> {
  /** After the server's words, when a wait for working memory ran out. */
  private static final String HINT =
      "A lower Size limit (MB), or reading by lines or in chunks, asks for less.";

  static final int DEFAULT_SIZE_MIB = 16;
  static final int MAX_SIZE_MIB = 256;
  static final int DEFAULT_LINE_LIMIT = (int) Sizes.MIB;
  static final int DEFAULT_CHUNK = (int) Sizes.MIB;
  static final int MIN_CHUNK = (int) (64 * Sizes.KIB);
  static final int MAX_CHUNK = (int) (16 * Sizes.MIB);
  static final int DEFAULT_LIMIT_LINES = 1_000;
  static final int MAX_LIMIT = 100_000;
  /** Bytes of the file's start compared between pages, to see that it is the same file. */
  static final int CHECK_BYTES = 64 * 1024;

  public record Config(
      @Field(
              intoMessage = true,
              label = "File",
              kind = FieldKind.FILE,
              required = true,
              templates = true,
              defaultValue = "\"{{payload.file}}\"",
              help =
                  """
                  The file: an area and a path, such as files:in/orders.csv; a whole path from the\
                   root, such as /mnt/x/a.csv, where the server allows any path.

                  The default, {{payload.file}}, is the file the message names (File Watch sends \
                  it as payload.file): the message chooses the file, in any area this namespace \
                  may use, or anywhere on the machine if the server allows any path; to allow only\
                   one area, set Only in area.

                  Otherwise the path may contain {{path}} templates, such as \
                  files:in/{{payload.name}}.

                  A path from the message is checked when it is read: one leading out of the area,\
                   or in an area this namespace may not use, or (where the server does not allow \
                  any path) a whole path, goes to the error output.

                  Refused: a value from the message that brings a .. into the path, or that leaves \
                  the end of the path empty. {{vars.x}} and {{secrets.x}} are not checked. A value \
                  such as C:/a or //host/a after other text stays inside the folder.""")
          String file,
      @Field(
              label = "Only in area",
              kind = FieldKind.TEXT,
              help =
                  """
                  Optional: the name of one file area, such as files. A message that names a file \
                  in another area goes to the error output, in words, and so does a whole path \
                  such as /mnt/x/a.csv, which names no area.

                  Empty (the default): any area this namespace may use, and a whole path where the\
                   server allows any path.

                  Set it when File is taken from a message you do not control, such as an HTTP In \
                  request.""")
          String onlyInArea,
      @Field(
              label = "Read as",
              kind = FieldKind.SELECT,
              options = {"attachment", "text", "lines", "chunks", "stream"},
              defaultValue = "\"attachment\"",
              help =
                  """
                  - attachment: the whole file as an attachment (for CSV, Mail, HTTP Request).
                  - text: the whole file as text in payload.text.
                  - lines: one message per line, in pages.
                  - chunks: one message per chunk of bytes, in pages.
                  - stream: the whole file, any size, as a stream on the output 'stream' (to \
                  Stream Buffer or File Write); this is how a large file is read.""")
          String readAs,
      @Field(
              label = "Size limit (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "16",
              help =
                  """
                  - attachment and text: the largest file read, in MB (1 to 256): a larger one \
                  goes to the error output; read it as lines or chunks instead.
                  - lines and chunks: the most one page may have together.""")
          Integer sizeLimitMib,
      @Field(
              label = "From",
              kind = FieldKind.TEXT,
              templates = true,
              defaultValue = Paging.FROM_DEFAULT,
              showWhen = "readAs=lines|chunks",
              help =
                  """
                  Empty: the whole file is read as one page, and refused if it has more lines or \
                  chunks than one page.

                  A line number (lines, from 1) or a byte (chunks, from 0), or the 'next' of a \
                  'done' message ({{payload.next}}, the default): where a page starts, on \
                  purpose; never refused for having more.""")
          String from,
      @Field(
              label = "Limit",
              kind = FieldKind.NUMBER,
              showWhen = "readAs=lines|chunks",
              help =
                  "The most lines or chunks one page sends (1 to 100,000). Empty: 1,000 lines, or"
                      + " as many chunks as fit in the size limit.")
          Integer limit,
      @Field(
              label = "Line length limit (bytes)",
              kind = FieldKind.NUMBER,
              defaultValue = "1048576",
              showWhen = "readAs=lines",
              help =
                  "The longest line, in bytes (default 1 MB). A longer line goes to the error"
                      + " output with its line number; read the file as chunks instead.")
          Integer lineLimit,
      @Field(
              label = "Chunk size (bytes)",
              kind = FieldKind.NUMBER,
              defaultValue = "1048576",
              showWhen = "readAs=chunks",
              help = "The bytes in each chunk: 65,536 (64 KB) to 16,777,216 (16 MB). Default 1 MB.")
          Integer chunkSize,
      @Field(
              label = "Encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "Windows-1252", "ISO-8859-1", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              showWhen = "readAs=text|lines",
              help = TextDecoding.HELP)
          String encoding,
      @Field(
              label = "Content type",
              kind = FieldKind.TEXT,
              showWhen = "readAs=attachment|stream",
              help =
                  "The attachment's (or stream's) content type, such as text/csv. Empty: from the file's"
                      + " extension (application/octet-stream when it is not known).")
          String contentType,
      @Field(
              label = "If missing",
              kind = FieldKind.SELECT,
              options = {"error", "skip"},
              defaultValue = "\"error\"",
              help =
                  """
                  - error: a missing file goes to the error output.
                  - skip: nothing is sent, and the node log says so.""")
          String ifMissing,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              showWhen = "readAs=attachment|text",
              help =
                  """
                  Where the file's details are written: its area, path, size and time modified, and \
                  for text also the text itself. For example payload.document; the rest of the \
                  payload stays. Must be under payload.

                  Empty (the default): they replace the whole payload.""")
          String resultPath) {
    /** The settings of before the details could be written at a path. */
    public Config(
        String file,
        String onlyInArea,
        String readAs,
        Integer sizeLimitMib,
        String from,
        Integer limit,
        Integer lineLimit,
        Integer chunkSize,
        String encoding,
        String contentType,
        String ifMissing) {
      this(
          file,
          onlyInArea,
          readAs,
          sizeLimitMib,
          from,
          limit,
          lineLimit,
          chunkSize,
          encoding,
          contentType,
          ifMissing,
          null);
    }
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    FileRef f = FileNodes.file(host, "File", c.file(), in, c.onlyInArea(), false);
    if (!f.exists()) {
      if ("skip".equals(c.ifMissing())) {
        host.log().info("There is no file " + f.text() + "; nothing sent (If missing: skip).");
        return Outputs.none();
      }
      throw new NodeError("There is no file " + f.text() + ".");
    }
    if (f.isDirectory()) throw new NodeError(f.text() + " is a folder, not a file.");
    long sizeLimit = sizeLimit(c);
    String mode = c.readAs() == null ? "attachment" : c.readAs();
    try {
      return switch (mode) {
        case "stream" -> stream(in, f, c, host);
        case "text" -> Outputs.to("out", text(in, f, sizeLimit, c, host));
        case "lines" -> lines(in, f, sizeLimit, c, host);
        case "chunks" -> chunks(in, f, sizeLimit, c, host);
        default -> Outputs.to("out", attachment(in, f, sizeLimit, c, host));
      };
    } catch (TooLarge e) {
      throw e.error;
    } catch (IOException e) {
      throw new NodeError(f.text() + " could not be read: " + FileNodes.words(e), e);
    }
  }

  static long sizeLimit(Config c) {
    int mib = c.sizeLimitMib() == null ? DEFAULT_SIZE_MIB : c.sizeLimitMib();
    return mib * Sizes.MIB;
  }

  private static ObjectNode about(FileRef f, long size, NodeHost<?> host) throws NodeError {
    ObjectNode p = host.json().objectNode();
    FileNodes.where(p, f);
    p.put("size", size);
    var m = f.modified();
    if (m != null) p.put("modified", m.toString());
    return p;
  }

  /** The whole file, at most {@code limit} bytes; refused in words beyond it. */
  private static byte[] whole(FileRef f, long limit, String instead) throws NodeError, IOException {
    long size = f.size();
    if (size > limit) throw tooLarge(f, size, limit, instead);
    try (InputStream s = f.read()) {
      byte[] b = Bytes.upTo(s, size, (int) limit + 1);
      if (b.length > limit) throw tooLarge(f, Math.max(b.length, f.size()), limit, instead);
      return b;
    }
  }

  private static NodeError tooLarge(FileRef f, long size, long limit, String instead) {
    return new NodeError(
        "File "
            + f.text()
            + " is "
            + Sizes.words(size)
            + ", over this node's size limit of "
            + Sizes.words(limit)
            + ": "
            + instead);
  }

  private static Message attachment(
      Message in, FileRef f, long limit, Config c, NodeHost<Config> host)
      throws NodeError, IOException {
    // the file's size is reserved before it is read, and the bytes go on the message without a
    // copy; the lease is not closed here, the server takes it back with the handler
    MemoryLease lease =
        WorkWait.reserve(host.memory(), MemoryEstimate.bytes(Math.min(f.size(), limit + 1)), HINT);
    byte[] bytes = whole(f, limit, "read it as lines or chunks, or raise the limit (at most 256 MB).");
    String type =
        c.contentType() == null || c.contentType().isBlank()
            ? FileNodes.contentType(f.path())
            : c.contentType().strip();
    return withResult(in, about(f, bytes.length, host), c)
        .withAttachment(lease.attachment(FileNodes.name(f), type, bytes));
  }

  private static Message text(Message in, FileRef f, long limit, Config c, NodeHost<Config> host)
      throws NodeError, IOException {
    String instead = "read it as lines, or raise the limit (at most 256 MB).";
    long size = f.size();
    if (size > limit) throw tooLarge(f, size, limit, instead);
    Charset cs = TextDecoding.charset(c.encoding());
    // read twice, keeping no bytes: the first time counts the characters (and whether one is beyond
    // Latin-1), so only the builder of exactly that size and the text it makes are asked for
    LargeText.Measure m;
    long read;
    try (Limited s = new Limited(f.read(), f, limit, instead);
        var r = new TextDecoding.CountingReader(s, cs)) {
      m = LargeText.measure(new WithoutBom(r));
      read = s.count;
    }
    // the lease is not closed here, the server takes it back with the handler
    WorkWait.reserve(host.memory(), m.building(), HINT);
    String text;
    long replaced;
    try (Limited s = new Limited(f.read(), f, limit, instead);
        var r = new TextDecoding.CountingReader(s, cs)) {
      text = LargeText.build(new WithoutBom(r), m);
      replaced = r.replaced();
      if (s.count != read || text.length() != m.chars())
        throw new NodeError("File " + f.text() + " changed while it was read: nothing was sent; read it again.");
    } catch (LargeText.Changed e) {
      throw new NodeError("File " + f.text() + " changed while it was read: nothing was sent; read it again.", e);
    }
    ObjectNode p = about(f, read, host);
    p.put("text", text);
    p.put("replaced", replaced);
    return withResult(in, p, c);
  }

  /** The message with the file's details at Result path; empty: in place of the payload. */
  private static Message withResult(Message in, ObjectNode details, Config c) throws NodeError {
    if (c.resultPath() == null || c.resultPath().isBlank()) return in.withPayload(details);
    try {
      return com.modcron.node.Path.parse(c.resultPath().strip()).write(in, details);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the file's details: " + Why.of(e), e);
    }
  }

  /** The file's bytes, refused in words past the limit; counts them. */
  private static final class Limited extends java.io.FilterInputStream {
    private final FileRef f;
    private final long limit;
    private final String instead;
    long count;

    Limited(InputStream in, FileRef f, long limit, String instead) {
      super(in);
      this.f = f;
      this.limit = limit;
      this.instead = instead;
    }

    @Override
    public int read() throws IOException {
      byte[] one = new byte[1];
      return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      int n = super.read(b, off, len);
      if (n > 0) {
        count += n;
        if (count > limit) {
          long size = count;
          try {
            size = Math.max(count, f.size());
          } catch (NodeError e) {
            // the count read so far
          }
          throw new TooLarge(tooLarge(f, size, limit, instead));
        }
      }
      return n;
    }
  }

  /** A file over the size limit, found while it is read. */
  private static final class TooLarge extends IOException {
    private static final long serialVersionUID = 1L;
    final transient NodeError error;

    TooLarge(NodeError error) {
      super(error.getMessage());
      this.error = error;
    }
  }

  /** The characters, without a byte order mark at the start. */
  private static final class WithoutBom extends java.io.Reader {
    private final java.io.Reader in;
    private boolean started;

    WithoutBom(java.io.Reader in) {
      this.in = in;
    }

    @Override
    public int read(char[] b, int off, int len) throws IOException {
      int n = in.read(b, off, len);
      if (!started && n > 0) {
        started = true;
        if (b[off] == '\uFEFF') {
          System.arraycopy(b, off + 1, b, off, n - 1);
          return n - 1 == 0 ? read(b, off, len) : n - 1;
        }
      }
      return n;
    }

    @Override
    public void close() throws IOException {
      in.close();
    }
  }

  // stream

  /**
   * The whole file on the stream output, read by the writer on the stream's own thread once the
   * result is accepted. The size and time at the start are what the file must still have at the end
   * (a file that grows is read to the size it had); its first bytes are compared again, so a file
   * replaced by another of the same size is told apart.
   */
  private static Outputs stream(Message in, FileRef f, Config c, NodeHost<Config> host)
      throws NodeError, IOException {
    long size = f.size();
    java.time.Instant modified = f.modified();
    ObjectNode p =
        in.payload() != null && in.payload().isObject()
            ? (ObjectNode) in.payload().deepCopy()
            : host.json().objectNode();
    p.put("file", f.text());
    p.put("size", size);
    if (modified != null) p.put("modified", modified.toString());
    else p.putNull("modified");
    Message origin = in.withPayload(p);
    String type =
        c.contentType() == null || c.contentType().isBlank()
            ? FileNodes.contentType(f.path())
            : c.contentType().strip();
    // simulating opens no stream: what it would start with is shown here instead
    if (host.simulating()) {
      byte[] head;
      try (InputStream s = f.read()) {
        head = s.readNBytes((int) Math.min(size, NetworkNodes.PREVIEW_BYTES));
      }
      var preview = NetworkNodes.preview(head, StandardCharsets.UTF_8);
      host.log()
          .info(
              "Stream of "
                  + f.text()
                  + " on 'stream': "
                  + Sizes.words(size)
                  + (modified == null ? "" : ", modified " + modified)
                  + "; "
                  + (size > head.length ? "the first " + head.length + " bytes" : "all of it")
                  + " as "
                  + preview.as()
                  + ": "
                  + preview.start());
    }
    return Outputs.none()
        .andStream(
            "stream",
            origin,
            new StreamInfo(FileNodes.name(f), type, size),
            out -> write(f, size, modified, out));
  }

  /** Writes the file's bytes, up to its size at the start, and checks it is the same file after. */
  static void write(FileRef f, long size, java.time.Instant modified, OutputStream out)
      throws Exception {
    var crc = new java.util.zip.CRC32();
    long checked = Math.min(size, CHECK_BYTES);
    long sent = 0;
    try (InputStream s = f.read()) {
      byte[] b = new byte[64 * 1024];
      while (sent < size) {
        int n;
        try {
          n = s.read(b, 0, (int) Math.min(b.length, size - sent));
        } catch (IOException e) {
          throw new NodeError(
              f.text() + " could not be read at byte " + Sizes.count(sent) + ": " + FileNodes.words(e), e);
        }
        if (n < 0)
          throw changed(
              f,
              "it ended at byte "
                  + Sizes.count(sent)
                  + ", before the "
                  + Sizes.words(size)
                  + " it had when the stream started: it shrank or was replaced");
        if (sent < checked) crc.update(b, 0, (int) Math.min(n, checked - sent));
        out.write(b, 0, n); // waits while the readers are behind; StreamFailed once taken down
        sent += n;
      }
    } catch (NodeError | StreamFailed e) {
      throw e;
    } catch (IOException e) {
      throw new NodeError(f.text() + " could not be read: " + FileNodes.words(e), e);
    }
    long now;
    java.time.Instant then;
    String start;
    try {
      if (!f.exists()) throw changed(f, "it was deleted or moved away");
      now = f.size();
      then = f.modified();
      start = check(f, Long.toHexString(0) + ":" + checked);
    } catch (IOException e) {
      throw new NodeError(f.text() + " could not be checked after streaming: " + FileNodes.words(e), e);
    }
    if (now < size)
      throw changed(
          f,
          "it is now "
              + Sizes.words(now)
              + ", less than the "
              + Sizes.words(size)
              + " it had when the stream started: it shrank or was replaced");
    if (now == size && modified != null && !modified.equals(then))
      throw changed(f, "it was written to (modified " + then + ", not " + modified + " as at the start)");
    if (!start.equals(Long.toHexString(crc.getValue()) + ":" + checked))
      throw changed(f, "its first bytes are not the ones streamed: it was replaced");
  }

  private static NodeError changed(FileRef f, String what) {
    return new NodeError(
        "File "
            + f.text()
            + " changed while it was streamed: "
            + what
            + ". The stream failed whole, so nothing after it treats what it had as the file (File"
            + " Write leaves no file); read it again once it is no longer being changed.");
  }

  // pages

  /** The size at the page's start, after checking the file is the one the previous page read. */
  private static long pageStart(FileRef f, Paging.Start start, long resumeAt)
      throws NodeError, IOException {
    long size = f.size();
    if (start.check() != null) {
      if (size < resumeAt)
        throw new NodeError(
            "File "
                + f.text()
                + " is now "
                + Sizes.words(size)
                + ", shorter than where this page starts (byte "
                + Sizes.count(resumeAt)
                + "): it shrank or was replaced since the last page. Read it again from the start"
                + " (From empty).");
      if (!start.check().equals(check(f, start.check())))
        throw new NodeError(
            "File "
                + f.text()
                + " was replaced since the last page: its first bytes are not the ones the last"
                + " page read. Read it again from the start (From empty).");
    }
    return size;
  }

  /**
   * The file's start as {@code crc32:length} in hex and bytes, over at most {@link #CHECK_BYTES}
   * bytes, or over the length a previous check names.
   */
  static String check(FileRef f, String previous) throws NodeError, IOException {
    long want = CHECK_BYTES;
    if (previous != null) {
      int colon = previous.indexOf(':');
      try {
        want = Long.parseLong(previous.substring(colon + 1));
      } catch (RuntimeException e) {
        throw new NodeError(
            "From's check '" + previous + "' was not made by this node: give From empty or a"
                + " number.");
      }
    }
    var crc = new java.util.zip.CRC32();
    long n = 0;
    try (InputStream s = f.read()) {
      byte[] b = new byte[8192];
      while (n < want) {
        int r = s.read(b, 0, (int) Math.min(b.length, want - n));
        if (r < 0) break;
        crc.update(b, 0, r);
        n += r;
      }
    }
    return Long.toHexString(crc.getValue()) + ":" + n;
  }

  private static ObjectNode next(long from, long offset, String check, long total, NodeHost<?> h) {
    ObjectNode n = h.json().objectNode();
    n.put("from", from);
    if (offset >= 0) n.put("offset", offset);
    n.put("check", check);
    n.put("total", total);
    return n;
  }

  private static int limit(Config c, int dflt) {
    return c.limit() == null || c.limit() <= 0 ? dflt : c.limit();
  }

  private Outputs lines(Message in, FileRef f, long sizeLimit, Config c, NodeHost<Config> host)
      throws NodeError, IOException {
    Paging.Start start = Paging.start(c.from(), in, 1, "line number");
    Charset cs = TextDecoding.charset(c.encoding());
    int lineLimit = c.lineLimit() == null ? DEFAULT_LINE_LIMIT : c.lineLimit();
    int limit = limit(c, DEFAULT_LIMIT_LINES);
    boolean whole = Paging.wholeFile(start);
    long resumeAt = start.offset() >= 0 ? start.offset() : 0;
    long end = pageStart(f, start, resumeAt);
    String check = start.check() != null ? start.check() : check(f, null);
    byte[] head;
    try (InputStream s = f.read()) {
      head = s.readNBytes(3);
    }
    List<String> lines = new ArrayList<>();
    // a page's lines are reserved for as they are read (the text twice over, and a part for each)
    WorkBudget budget = new WorkBudget(WorkWait.reserve(host.memory(), WorkBudget.STEP, HINT), HINT);
    long firstNumber;
    long replaced;
    long nextOffset;
    boolean finished;
    try (InputStream s = f.read()) {
      LineSplitter sp;
      long number;
      if (start.offset() >= 0) {
        s.skipNBytes(start.offset());
        sp = new LineSplitter(s, start.offset(), end, cs, head, lineLimit);
        number = start.from();
      } else {
        sp = new LineSplitter(s, 0, end, cs, head, lineLimit);
        sp.skip(LineSplitter.bomLength(cs, head));
        number = 1;
        try {
          while (number < start.from() && sp.next() != null) number++;
        } catch (LineSplitter.TooLong e) {
          throw lineTooLong(f, number, lineLimit);
        }
        if (number < start.from())
          throw new NodeError(
              "File "
                  + f.text()
                  + " has "
                  + Sizes.count(number - 1)
                  + " lines, so there is no line "
                  + Sizes.count(start.from())
                  + " to start from.");
      }
      firstNumber = number;
      long bytes = 0;
      long pageCost = 0;
      String line = null;
      try {
        while (lines.size() < limit && (lines.isEmpty() || pageCost < Paging.LINES_PAGE_COST)) {
          long before = sp.offset();
          line = sp.next();
          if (line == null) {
            if (sp.offset() < end) throw shrank(f);
            break;
          }
          bytes += sp.offset() - before;
          if (bytes > sizeLimit)
            throw new NodeError(
                "Lines "
                    + Sizes.count(firstNumber)
                    + " to "
                    + Sizes.count(firstNumber + lines.size())
                    + " of "
                    + f.text()
                    + " take more than this node's size limit of "
                    + Sizes.words(sizeLimit)
                    + " for one page: lower Limit, or raise the size limit (at most 256 MB).");
          pageCost += Paging.partCost(3, line.length());
          budget.add(500 + 4L * line.length());
          lines.add(line);
        }
      } catch (LineSplitter.TooLong e) {
        throw lineTooLong(f, firstNumber + lines.size(), lineLimit);
      }
      nextOffset = sp.offset();
      finished = nextOffset >= end;
      if (!finished && whole) {
        long about = Math.max(lines.size() + 1, lines.size() * end / Math.max(1, nextOffset));
        throw new NodeError(
            lines.size() < limit
                ? "File "
                    + f.text()
                    + " has more lines than this node reads at once: a page is at most about "
                    + Sizes.words(Paging.LINES_PAGE_COST)
                    + " as the inboxes count it, which is about "
                    + Sizes.count(lines.size())
                    + " lines of this file (it has about "
                    + Sizes.count(about)
                    + "), and this build cannot raise that. Split the file, or read it as chunks."
                    + " Nothing was sent."
                : "File "
                    + f.text()
                    + " has more than one page of lines: this node reads up to its Limit of "
                    + Sizes.count(limit)
                    + " lines, and the file has about "
                    + Sizes.count(about)
                    + ". Raise Limit (at most "
                    + Sizes.count(MAX_LIMIT)
                    + "; a page is also cut at about "
                    + Sizes.words(Paging.LINES_PAGE_COST)
                    + " as the inboxes count it), or split the file, or read it as chunks. Nothing"
                    + " was sent.");
      }
      replaced = sp.replaced();
    }
    long total = start.total() + lines.size();
    var nextAt = finished ? null : next(firstNumber + lines.size(), nextOffset, check, total, host);
    List<Message> parts = new ArrayList<>(lines.size());
    for (int i = 0; i < lines.size(); i++) {
      ObjectNode p = host.json().objectNode();
      p.put("line", lines.get(i));
      p.put("number", firstNumber + i);
      p.put("path", f.path());
      if (i == lines.size() - 1) last(p, finished, nextAt);
      parts.add(SplitParts.mark(in.withPayload(p), in.id(), i, lines.size(), "string", "\n"));
    }
    ObjectNode page = Paging.pagePayload(finished, nextAt, "lines", lines.size());
    FileNodes.where(page, f);
    page.put("total", total);
    page.put("replaced", replaced);
    return pageOutputs(in, parts, page);
  }

  private static NodeError shrank(FileRef f) {
    return new NodeError(
        "File "
            + f.text()
            + " shrank while it was read, so this page was not sent: read it again from the"
            + " start (From empty).");
  }

  private static NodeError lineTooLong(FileRef f, long number, int limit) {
    return new NodeError(
        "Line "
            + Sizes.count(number)
            + " of "
            + f.text()
            + " is longer than this node's line length limit of "
            + Sizes.words(limit)
            + ": read the file as chunks, or raise the limit. Lines before it in this page were"
            + " not sent; From "
            + number
            + " starts at that line.");
  }

  private static void last(ObjectNode p, boolean finished, ObjectNode nextAt) {
    p.put("done", finished);
    p.set("next", nextAt == null ? p.nullNode() : nextAt);
  }

  private static Outputs pageOutputs(
      Message in, List<Message> parts, ObjectNode page) {
    Message pageMessage = in.withPayload(page);
    Outputs o = parts.isEmpty() ? Outputs.none() : Outputs.toAll("out", parts);
    return o.and("done", pageMessage).allOrNothing();
  }

  private Outputs chunks(Message in, FileRef f, long sizeLimit, Config c, NodeHost<Config> host)
      throws NodeError, IOException {
    Paging.Start start = Paging.start(c.from(), in, 0, "byte");
    int chunk = c.chunkSize() == null ? DEFAULT_CHUNK : c.chunkSize();
    int limit = limit(c, (int) Math.max(1, sizeLimit / chunk));
    if ((long) limit * chunk > sizeLimit)
      throw new NodeError(
          "A page of "
              + Sizes.count(limit)
              + " chunks of "
              + Sizes.words(chunk)
              + " is over this node's size limit of "
              + Sizes.words(sizeLimit)
              + ": lower Limit or Chunk size, or raise the size limit.");
    long from = start.from();
    long end = pageStart(f, start, from);
    String check = start.check() != null ? start.check() : check(f, null);
    if (start.check() == null && from > end)
      throw new NodeError(
          "File "
              + f.text()
              + " is "
              + Sizes.words(end)
              + ", so there is no byte "
              + Sizes.count(from)
              + " to start from.");
    // the chunks of a page, and a part for each; each chunk goes on its message without a copy
    MemoryLease lease =
        WorkWait.reserve(
            host.memory(),
            MemoryEstimate.bytes(Math.min((long) limit * chunk, end - from))
                + 800L * Math.min(limit, (end - from + chunk - 1) / chunk),
            HINT);
    List<Message> parts = new ArrayList<>();
    long at = from;
    String name = FileNodes.name(f);
    String type = FileNodes.contentType(f.path());
    try (InputStream s = f.read()) {
      s.skipNBytes(from);
      while (parts.size() < limit && at < end) {
        int want = (int) Math.min(chunk, end - at);
        byte[] b = Bytes.upTo(s, want, want);
        if (b.length < Math.min(chunk, end - at)) throw shrank(f);
        ObjectNode p = host.json().objectNode();
        p.put("index", parts.size());
        p.put("offset", at);
        p.put("size", b.length);
        at += b.length;
        p.put("last", at >= end);
        p.put("path", f.path());
        parts.add(in.withPayload(p).withAttachment(lease.attachment(name, type, b)));
      }
    }
    boolean finished = at >= end;
    if (!finished && Paging.wholeFile(start))
      throw new NodeError(
          "File "
              + f.text()
              + " has more than one page of chunks: this build reads up to "
              + Sizes.count(limit)
              + " chunks of "
              + Sizes.words(chunk)
              + ", and the file has "
              + Sizes.count((end + chunk - 1) / chunk)
              + ". Raise Limit (and the Size limit, which a page of that many chunks must fit),"
              + " or Chunk size, or split the file. Nothing was sent.");
    long total = start.total() + parts.size();
    ObjectNode nextAt = finished ? null : next(at, -1, check, total, host);
    List<Message> marked = new ArrayList<>(parts.size());
    for (int i = 0; i < parts.size(); i++) {
      Message m = parts.get(i);
      if (i == parts.size() - 1) {
        ObjectNode p = (ObjectNode) m.payload().deepCopy();
        last(p, finished, nextAt);
        m = m.withPayload(p);
      }
      marked.add(SplitParts.mark(m, in.id(), i, parts.size(), "array", null));
    }
    ObjectNode page = Paging.pagePayload(finished, nextAt, "chunks", parts.size());
    FileNodes.where(page, f);
    page.put("total", total);
    return pageOutputs(in, marked, page);
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (draft != null && draft.outputWired("more"))
      problems.add(
          Problem.error(
              null,
              "File Read has no output 'more' in this build: a file is read as one page, and a"
                  + " large file as a stream (Read as: stream, into Stream Buffer). Remove the"
                  + " connection from 'more'."));
    if (c.file() != null) Paths.checkTemplate("file", c.file(), problems);
    boolean fromMessage =
        c.file() == null
            || c.file().isBlank()
            || c.file().strip().matches("\\{\\{[^{}]+}}");
    if (fromMessage && (c.onlyInArea() == null || c.onlyInArea().isBlank()) && draft != null) {
      List<String> callers = draft.outsideInputTriggersUpstream();
      if (!callers.isEmpty())
        problems.add(
            Problem.warning(
                "onlyInArea",
                "A caller of "
                    + String.join(" or ", callers)
                    + " can choose which file this node reads, in any area this namespace may use, or"
                    + " anywhere on the machine if the server allows any path: set Only in area, or give the File a fixed folder."));
    }
    if (c.onlyInArea() != null && !c.onlyInArea().isBlank() && !c.onlyInArea().strip().matches("[^:/\\s]+"))
      problems.add(
          Problem.error("onlyInArea", "Only in area is the name of one file area, such as files."));
    if (c.readAs() != null
        && !List.of("attachment", "text", "lines", "chunks", "stream").contains(c.readAs()))
      problems.add(Problem.error("readAs", "Choose attachment, text, lines, chunks or stream."));
    if (c.sizeLimitMib() != null && (c.sizeLimitMib() < 1 || c.sizeLimitMib() > MAX_SIZE_MIB))
      problems.add(Problem.error("sizeLimitMib", "The size limit is 1 to 256 MB."));
    else
      Capacity.check(
          problems, draft, "sizeLimitMib", "The size limit",
          (c.sizeLimitMib() == null ? DEFAULT_SIZE_MIB : c.sizeLimitMib()) * Sizes.MIB);
    if (c.limit() != null && (c.limit() < 1 || c.limit() > MAX_LIMIT))
      problems.add(Problem.error("limit", "Limit is 1 to 100,000, or empty."));
    if (c.lineLimit() != null && (c.lineLimit() < 1 || c.lineLimit() > MAX_CHUNK))
      problems.add(
          Problem.error("lineLimit", "The line length limit is 1 to 16,777,216 bytes (16 MB)."));
    if (c.chunkSize() != null && (c.chunkSize() < MIN_CHUNK || c.chunkSize() > MAX_CHUNK))
      problems.add(
          Problem.error("chunkSize", "The chunk size is 65,536 (64 KB) to 16,777,216 (16 MB)."));
    if ("chunks".equals(c.readAs())
        && c.limit() != null
        && (long) c.limit() * (c.chunkSize() == null ? DEFAULT_CHUNK : c.chunkSize())
            > sizeLimit(c))
      problems.add(
          Problem.error(
              "limit",
              "Limit chunks of the chunk size are over the size limit: lower Limit or Chunk size,"
                  + " or raise the size limit."));
    String enc = TextDecoding.problem(c.encoding());
    if (enc != null) problems.add(Problem.error("encoding", enc));
    if (c.ifMissing() != null && !List.of("error", "skip").contains(c.ifMissing()))
      problems.add(Problem.error("ifMissing", "Choose error or skip."));
    Paging.check("from", c.from(), problems);
    if (c.resultPath() != null && !c.resultPath().isBlank()) {
      Paths.checkPath("resultPath", c.resultPath(), problems);
      if (com.modcron.node.Path.isValid(c.resultPath())
          && !com.modcron.node.Path.parse(c.resultPath()).root().equals("payload"))
        problems.add(
            Problem.error("resultPath", "The details can only be written under payload."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
