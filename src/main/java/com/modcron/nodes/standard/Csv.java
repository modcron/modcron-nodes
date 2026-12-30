// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.Context;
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
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "csv",
    name = "CSV",
    category = "data",
    icon = "table",
    outputs = {"out", "done"},
    oneWorker = true,
    simulateSafe = true,
    description =
        """
        Reads CSV into rows, or writes rows as CSV, as RFC 4180 says: quoted fields may \
        contain the delimiter, doubled quotes and line ends; a byte order mark is dropped. \
        'parse' reads the CSV from an attachment (the default, so File Read → CSV works as it \
        is) or from text in the payload. 'write' turns payload (an array of objects or arrays, \
        or one row) into CSV text at Text path or into an attachment; quotes are written only \
        where needed.

        ## What it does

        With a header row each row becomes an object named by it, otherwise an array.

        - 'one-message-per-row' (the default) sends `{row, number, line}` per row, at most \
        Limit rows, each marked as Split marks its parts (tags \
        `split:<depth>:<index>:<count>:<kind>:<group>`, count being the rows sent), so Join or \
        Batch put them back together.
        - 'all-rows' sends one message with every row in an array. Every row is held at once, \
        so it needs many times the file's size in working memory: a file too large for the \
        server's memory is refused in words. Read larger files a page of rows at a time (one-message-per-row) or \
        with line-in-row-out.
        - 'line-in-row-out' reads a CSV file of any size a line at a time: File Read (Read as: \
        stream) → Stream Buffer (split) → CSV, each message one line (`{text, index}` at Text \
        path), each leaving as one row `{row, number, line}`, the header taken from the line \
        with index 0 or given in Columns; a quoted field holding a line end goes to the error \
        output with the lines up to the one that closes its quote, none of them a row (read \
        such a file as one page).

        The 'done' message says how many rows there were and how many empty lines were \
        skipped, ragged rows kept and invalid bytes replaced.

        ## Pages

        In 'one-message-per-row' mode a message reads one page of a file."""
            + Paging.ONE_PAGE_HELP
            + """

        ## Limits

        """
            + WorkWait.PARAGRAPH
            + """

        ## Errors

        Goes to the error output in words:

        - a quote that is never closed;
        - a field over the field length limit (naming the row and line);
        - a ragged row when Ragged rows is error;
        - more rows than Limit for all-rows;
        - a page over the page text limit;
        - a file with more rows than one page;
        - no attachment or text to read;
        - rows that cannot be written.

        ## Good to know

        It is safe to simulate.

        Runs one worker only: line-in-row-out keeps the header per trace and needs the lines \
        in order.""")
public class Csv implements ProcessNode<Csv.Config> {
  /** After the server's words, when a wait for working memory ran out. */
  private static final String PAGE_HINT = "A lower Page text limit (MB) or Limit asks for less.";

  private static final String WRITE_HINT = "Fewer rows in one message ask for less.";

  static final int DEFAULT_LIMIT = 10_000;
  static final int MAX_LIMIT = 100_000;
  static final int DEFAULT_FIELD_LIMIT = (int) Sizes.MIB;
  static final int DEFAULT_PAGE_MIB = 4;
  static final String EXTRA = "_extra";

  public record Config(
      @Field(
              label = "Direction",
              kind = FieldKind.SELECT,
              options = {"parse", "write"},
              defaultValue = "\"parse\"",
              help = "Which way.\n\n"
                  + "- parse: CSV to rows.\n"
                  + "- write: rows to CSV.")
          String direction,
      @Field(
              label = "Delimiter",
              kind = FieldKind.SELECT,
              options = {",", ";", "tab", "|", "other"},
              defaultValue = "\",\"",
              help =
                  "What separates the fields: a comma, a semicolon (Excel in much of Europe), a"
                      + " tab, a bar, or another character given below.")
          String delimiter,
      @Field(
              label = "Other delimiter",
              kind = FieldKind.TEXT,
              showWhen = "delimiter=other",
              help = "The one character that separates the fields.")
          String otherDelimiter,
      @Field(
              label = "Quote",
              kind = FieldKind.SELECT,
              options = {"\"", "'", "none"},
              defaultValue = "\"\\\"\"",
              help =
                  "The quote character around fields that contain the delimiter, quotes or line"
                      + " ends; a quote inside is doubled. none: fields are never quoted.")
          String quote,
      @Field(
              label = "Header row",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              help =
                  "parse: the first row names the columns and each row becomes an "
                  + "object; off: each row is an array (or an object named by "
                  + "Columns).\n\n"
                  + "write: a header row is written first, from Columns or the first "
                  + "row's keys.")
          Boolean header,
      @Field(
              label = "Columns",
              kind = FieldKind.LIST,
              help =
                  "parse with the header row off: names for the columns, in order.\n\n"
                  + "write: the columns and their order (a value a row lacks is "
                  + "written empty).\n\n"
                  + "Empty: from the header row (parse) or the first row's keys "
                  + "(write).")
          List<String> columns,
      @Field(
              label = "Input from",
              kind = FieldKind.SELECT,
              options = {"attachment", "payload-text"},
              defaultValue = "\"attachment\"",
              showWhen = "direction=parse",
              help =
                  "Where the CSV comes from.\n\n"
                  + "- attachment: an attachment of the message, as File Read sends "
                  + "it.\n"
                  + "- payload-text: the text at Text path.")
          String inputFrom,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              help =
                  "- parse: which attachment to read; empty for the message's only "
                  + "one.\n"
                  + "- write with Output to attachment: the name of the attachment "
                  + "made; empty for data.csv.")
          String attachmentName,
      @Field(
              intoMessage = true,
              label = "Text path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "- parse with Input from payload-text: where the CSV text is.\n"
                  + "- line-in-row-out: where the line is (Input from does not "
                  + "apply), or {text, index} as Stream Buffer sends it.\n"
                  + "- write with Output to payload-text: where the CSV text is "
                  + "written.")
          String textPath,
      @Field(
              label = "Emit",
              kind = FieldKind.SELECT,
              options = {"one-message-per-row", "all-rows", "line-in-row-out"},
              defaultValue = "\"one-message-per-row\"",
              showWhen = "direction=parse",
              help =
                  "What is sent.\n\n"
                  + "- one-message-per-row: a message per row ({row, number, line}), "
                  + "at most Limit per page.\n"
                  + "- all-rows: one message whose payload is the array of rows.\n"
                  + "- line-in-row-out: each message holds one line of CSV, as "
                  + "Stream Buffer sends a file's lines ({text, index} at Text "
                  + "path), and leaves as one row, {row, number, line}: for a CSV "
                  + "file of any size, File Read (Read as: stream) → Stream Buffer → "
                  + "CSV.\n\n"
                  + "With Header row on and no Columns, the line with index 0 is the "
                  + "header for the lines after it from the same stream (it sends "
                  + "nothing).\n\n"
                  + "A quoted field holding a line end cannot be read a line at a "
                  + "time: its line and the lines up to the one that closes the "
                  + "quote go to the error output, none of them a row. Read such a "
                  + "file as one page (File Read's attachment).")
          String emit,
      @Field(
              label = "From",
              kind = FieldKind.TEXT,
              templates = true,
              defaultValue = Paging.FROM_DEFAULT,
              showWhen = "direction=parse",
              help =
                  "Empty: the whole file is read as one page, and refused if it "
                  + "has more rows than one page.\n\n"
                  + "A number from 1 (the first row after the header), or the 'next' "
                  + "of a 'done' message ({{payload.next}}, the default): a page "
                  + "from a given start, which is never refused for having more rows.")
          String from,
      @Field(
              label = "Limit",
              kind = FieldKind.NUMBER,
              defaultValue = "10000",
              showWhen = "direction=parse",
              help =
                  "- one-message-per-row: the most rows one page sends (1 to "
                  + "100,000). The page is also cut at about 4 MB as the inboxes "
                  + "count it, which usually comes first: about 3,700 rows of four "
                  + "short fields, fewer of wide rows, so do not plan on the 10,000; "
                  + "a CSV with more is refused, in words.\n"
                  + "- all-rows: the most rows the array may have; a CSV with more "
                  + "goes to the error output.")
          Integer limit,
      @Field(
              label = "Types",
              kind = FieldKind.SELECT,
              options = {"text", "numbers-and-booleans"},
              defaultValue = "\"text\"",
              showWhen = "direction=parse",
              help =
                  "What the values become.\n\n"
                  + "- text: every value is text.\n"
                  + "- numbers-and-booleans: unquoted 42, -3.5, 1e3, true and false "
                  + "become numbers and booleans; numbers with leading zeros (007, "
                  + "postcodes) stay text. A number too large or too small for a "
                  + "decimal value (such as 1e400) is kept as text, with a line in "
                  + "the log.")
          String types,
      @Field(
              label = "Empty lines",
              kind = FieldKind.SELECT,
              options = {"skip", "keep"},
              defaultValue = "\"skip\"",
              showWhen = "direction=parse",
              help =
                  "- skip: empty lines are left out and counted (skipped).\n"
                  + "- keep: each is a row of empty values.")
          String emptyLines,
      @Field(
              label = "Trim spaces",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "direction=parse",
              help = "Drops spaces around each field (spaces inside quotes are kept).")
          Boolean trimSpaces,
      @Field(
              label = "Ragged rows",
              kind = FieldKind.SELECT,
              options = {"keep", "error"},
              defaultValue = "\"keep\"",
              showWhen = "direction=parse",
              help =
                  "A row with more or fewer fields than the header.\n\n"
                  + "- keep: extra fields go in _extra, missing ones are null, and "
                  + "the row is counted (ragged).\n"
                  + "- error: the message goes to the error output naming the row.")
          String raggedRows,
      @Field(
              label = "Field length limit (characters)",
              kind = FieldKind.NUMBER,
              defaultValue = "1048576",
              showWhen = "direction=parse",
              help =
                  "The longest field (default 1,048,576 characters). A longer one goes to the error"
                      + " output naming its row: usually a quote that is never closed.")
          Integer fieldLimit,
      @Field(
              label = "Page text limit (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "4",
              showWhen = "direction=parse",
              help =
                  "The most text the rows of one page (or the all-rows array) may "
                  + "have together, in MB (1 to 256, default 4, which two CSV nodes "
                  + "at once fit in the smallest supported memory).\n\n"
                  + "Past it the message goes to the error output: lower Limit.")
          Integer pageLimitMib,
      @Field(
              label = "Encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "Windows-1252", "ISO-8859-1", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              help =
                  TextDecoding.HELP
                      + " parse: of the attachment read. write: of the attachment made (a"
                      + " character it cannot encode goes to the error output).")
          String encoding,
      @Field(
              label = "Output to",
              kind = FieldKind.SELECT,
              options = {"payload-text", "attachment"},
              defaultValue = "\"payload-text\"",
              showWhen = "direction=write",
              help =
                  "- payload-text: the CSV text at Text path.\n"
                  + "- attachment: an attachment (text/csv), for File Write or Mail.")
          String outputTo,
      @Field(
              label = "Line end",
              kind = FieldKind.SELECT,
              options = {"CRLF", "LF"},
              defaultValue = "\"CRLF\"",
              showWhen = "direction=write",
              help = "CRLF as RFC 4180 and Excel expect, or LF.")
          String lineEnd,
      @Field(
              label = "Append rows across messages",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "direction=write",
              help =
                  "On: the header row is written only with the first message, and "
                  + "later messages write their rows with the same columns, so their "
                  + "texts appended to one file (File Write, append) make one CSV.\n\n"
                  + "The columns are kept in node context; delete the key 'columns' "
                  + "there to start a new file. Off: each message's CSV has its own "
                  + "header.")
          Boolean appendRows) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    try {
      if ("write".equals(c.direction())) return write(in, c, host);
      if (LINE_IN_ROW_OUT.equals(c.emit())) return lineInRowOut(in, c, host);
      return parse(in, c, host);
    } catch (IOException e) {
      throw new NodeError("The CSV could not be read: " + FileNodes.words(e), e);
    }
  }

  static char delimiter(Config c) {
    String d = c.delimiter() == null ? "," : c.delimiter();
    return switch (d) {
      case "tab" -> '\t';
      case "other" -> c.otherDelimiter() == null || c.otherDelimiter().isEmpty() ? ',' : c.otherDelimiter().charAt(0);
      default -> d.isEmpty() ? ',' : d.charAt(0);
    };
  }

  static int quote(Config c) {
    String q = c.quote() == null ? "\"" : c.quote();
    return "none".equals(q) || q.isEmpty() ? -1 : q.charAt(0);
  }

  // parse

  /** Where the CSV comes from: opened afresh for each pass, never copied as a whole. */
  private interface Source {
    Reader open();

    String words();

    long replaced(Reader r);

    boolean keepOnPage();

    /** Its size in characters at most (bytes for an attachment). */
    long size();

    /** What this input is, to tell a later page that it is the same one. */
    String check();
  }

  private static Source source(Message in, Config c) throws NodeError {
    if ("payload-text".equals(c.inputFrom())) {
      String path = c.textPath() == null || c.textPath().isBlank() ? "payload" : c.textPath();
      JsonNode v;
      try {
        v = Path.parse(path).read(in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Text path: " + e.getMessage(), e);
      }
      if (v == null || v.isNull())
        throw new NodeError(
            "There is no CSV text at "
                + path
                + (in.attachments().isEmpty()
                    ? "."
                    : ": the message has an attachment; choose Input from attachment."));
      if (!v.isString())
        throw new NodeError("The value at " + path + " is not text, so it is not read as CSV.");
      String text = v.asString();
      return new Source() {
        public Reader open() {
          return new StringReader(text);
        }

        public String words() {
          return "the text at " + path;
        }

        public long replaced(Reader r) {
          return 0;
        }

        public boolean keepOnPage() {
          return false;
        }

        public long size() {
          return text.length();
        }

        public String check() {
          return "text:" + text.length() + ":" + Integer.toHexString(text.hashCode());
        }
      };
    }
    Map<String, Attachment> all = in.attachments();
    Attachment a;
    if (c.attachmentName() == null || c.attachmentName().isBlank()) {
      if (all.isEmpty())
        throw new NodeError(
            "The message has no attachment to read as CSV: Input from is attachment. Read the"
                + " file with File Read (as attachment) first, or choose payload-text.");
      if (all.size() > 1)
        throw new NodeError(
            "The message has "
                + all.size()
                + " attachments ("
                + String.join(", ", all.keySet())
                + "): name the CSV in Attachment name.");
      a = all.values().iterator().next();
    } else {
      a = all.get(c.attachmentName());
      if (a == null)
        throw new NodeError(
            "The message has no attachment named '"
                + c.attachmentName()
                + "'"
                + (all.isEmpty() ? "; it has none." : "; it has " + String.join(", ", all.keySet()) + "."));
    }
    Charset cs = TextDecoding.charset(c.encoding());
    Attachment att = a;
    return new Source() {
      public Reader open() {
        return new TextDecoding.CountingReader(att.openStream(), cs);
      }

      public String words() {
        return "the attachment " + att.name();
      }

      public long replaced(Reader r) {
        return ((TextDecoding.CountingReader) r).replaced();
      }

      public boolean keepOnPage() {
        return true;
      }

      public long size() {
        return att.size();
      }

      public String check() {
        return "attachment:" + att.size() + ":" + att.checksum();
      }
    };
  }

  /**
   * What one row of the all-rows list takes at the peak: its object (the object node, its map, the
   * map's table and an entry a column) once for the node and once in each of the engine's copies of
   * the list's lists and objects ({@link Json#COPIES} in all), its texts once (the copies share
   * them: a text node, the string and its bytes, a byte a character for Latin-1, else two), and the
   * row's line number and list places.
   *
   * <p>Measurements: docs/notes/memory-estimates.md, "CSV rows".
   */
  static long listRowBytes(CsvReader.Row row, int columns) {
    int table = 16;
    while (columns > table * 3 / 4) table *= 2;
    long object = 152 + 4L * (table - 16) + 32L * columns;
    int extra = row.fields().size() - columns;
    if (extra > 0) object += 64 + 8L * extra; // the extra fields' list
    long texts = 0;
    for (String f : row.fields()) {
      long bytes = LargeText.wide(f) ? 2L * f.length() : f.length();
      texts += 56 + (bytes + 7) / 8 * 8;
    }
    return Json.COPIES * object + texts + ROW_PLACES;
  }

  /** A row's line number (a boxed long) and its places in the two lists, as they grow. */
  static final long ROW_PLACES = 32;

  /**
   * What a row sent as a message of its own takes, with the message and the engine's copy of it:
   * measured, high.
   */
  static final long ROW_BYTES = 800;

  static final long FIELD_BYTES = 200;

  private static long rowChars(CsvReader.Row row) {
    long n = 0;
    for (String f : row.fields()) n += f.length();
    return n;
  }

  /** What one page found, besides its rows. */
  private static final class Counts {
    long skipped;
    long ragged;
    long keptAsText;
    String firstKept;
  }

  /** One line a message, however many numbers. */
  private static void logKeptAsText(NodeHost<Config> host, Counts counts) {
    if (counts.keptAsText > 0)
      host.log()
          .warn(
              "Kept as text, too large or too small for a decimal value: "
                  + Sizes.count(counts.keptAsText)
                  + " number(s), the first "
                  + counts.firstKept);
  }

  private Outputs parse(Message in, Config c, NodeHost<Config> host)
      throws NodeError, IOException {
    Source src = source(in, c);
    // The rows are reserved for as they are built, one step at a time, and the reservation is not
    // closed here: the server takes it back once the rows have gone on (it covers the engine's own
    // copy of each part). A refusal is in the server's words.
    long pageLimit = (c.pageLimitMib() == null ? DEFAULT_PAGE_MIB : c.pageLimitMib()) * Sizes.MIB;
    boolean allRows = "all-rows".equals(c.emit());
    // what the rows are likely to take, from the text it may read: 24 bytes for each (rows of many
    // short fields take more, and the reservation grows as they are built); a page of one message
    // per row ends at about 4 MiB as the inboxes count it, so it never asks for more than four
    // times that at the start
    long first = 24 * Math.min(pageLimit, src.size());
    if (!allRows) first = Math.min(first, 4 * Paging.CSV_PAGE_COST);
    WorkBudget budget = new WorkBudget(
            WorkWait.reserve(host.memory(), Math.max(WorkBudget.STEP, first), PAGE_HINT), PAGE_HINT);
    boolean header = c.header() == null || c.header();
    boolean numbers = "numbers-and-booleans".equals(c.types());
    boolean keepEmpty = "keep".equals(c.emptyLines());
    boolean raggedError = "error".equals(c.raggedRows());
    int limit = c.limit() == null || c.limit() <= 0 ? DEFAULT_LIMIT : c.limit();
    int fieldLimit = c.fieldLimit() == null || c.fieldLimit() <= 0 ? DEFAULT_FIELD_LIMIT : c.fieldLimit();
    Paging.Start start = Paging.start(c.from(), in, 1, "row number");

    List<JsonNode> rows = new ArrayList<>();
    List<Long> lines = new ArrayList<>();
    Counts counts = new Counts();
    long number = 0; // data rows seen
    boolean more = false;
    boolean byCost = false; // the page ended at its cost, not at Limit
    long replaced;
    long chars = 0;
    long pageCost = 0; // what the rows cost in an inbox, about
    long[] resumeAt = null; // where the first row not sent starts: position, line, rows read
    String check = null;
    try (Reader r = src.open()) {
      check = src.check();
      CsvReader csv =
          new CsvReader(r, delimiter(c), quote(c), fieldLimit, src.words())
              .trimSpaces(Boolean.TRUE.equals(c.trimSpaces()));
      List<String> names = c.columns() == null || c.columns().isEmpty() ? null : names(c.columns());
      boolean resume = start.offset() >= 0 && start.line() > 0 && start.read() >= 0;
      if (resume) {
        if (!src.check().equals(start.check()))
          throw new NodeError(
              "The CSV in "
                  + src.words()
                  + " is not the one the last page read, so its next page cannot be found: read it"
                  + " again from the first row (From empty).");
        // the header again, then straight to where the last page stopped (no rows parsed between)
        while (header && names == null) {
          CsvReader.Row h = csv.read();
          if (h == null) break;
          if (h.blank() && !keepEmpty) continue;
          names = names(h.fields());
        }
        csv.resume(start.offset(), start.line(), start.read());
        number = start.from() - 1;
      }
      while (true) {
        long rowAt = csv.position();
        long rowLine = csv.line();
        long readBefore = csv.rowsRead();
        CsvReader.Row row = csv.read();
        if (row == null) break;
        if (row.blank() && !keepEmpty) {
          if (number + 1 >= start.from()) counts.skipped++;
          continue;
        }
        if (header && names == null) {
          names = names(row.fields());
          continue;
        }
        number++;
        if (number < start.from()) continue;
        if (rows.size() >= limit || (!allRows && !rows.isEmpty() && pageCost >= Paging.CSV_PAGE_COST)) {
          more = true;
          byCost = rows.size() < limit;
          resumeAt = new long[] {rowAt, rowLine, readBefore};
          break;
        }
        if (raggedError && names != null && !row.blank() && row.fields().size() != names.size())
          throw new NodeError(
              "Row "
                  + Sizes.count(number)
                  + " of "
                  + src.words()
                  + " (line "
                  + row.line()
                  + ") has "
                  + row.fields().size()
                  + " fields, not the "
                  + names.size()
                  + " of the header: fix the file, or choose Ragged rows: keep.");
        for (String f : row.fields()) chars += f.length();
        pageCost += Paging.partCost(row.fields().size() + 3, rowChars(row));
        budget.add(
            allRows
                ? listRowBytes(row, names == null ? row.fields().size() : names.size())
                : ROW_BYTES + row.fields().size() * FIELD_BYTES + 4L * rowChars(row));
        if (chars > pageLimit)
          throw new NodeError(
              "Rows "
                  + Sizes.count(start.from())
                  + " to "
                  + Sizes.count(number)
                  + " of "
                  + src.words()
                  + " have more than this node's page text limit of "
                  + Sizes.words(pageLimit)
                  + ": lower Limit"
                  + (allRows ? ", or emit one message per row" : "")
                  + ", or raise the limit (at most 256 MB).");
        rows.add(toRow(row, names, numbers, counts));
        lines.add(row.line());
      }
      replaced = src.replaced(r);
    } catch (CsvReader.CsvError e) {
      throw new NodeError(e.getMessage());
    }
    logKeptAsText(host, counts);
    if (start.from() > number + 1)
      throw new NodeError(
          "The CSV in "
              + src.words()
              + " has "
              + Sizes.count(number)
              + " rows, so there is no row "
              + Sizes.count(start.from())
              + " to start from.");
    if (allRows) {
      if (more)
        throw new NodeError(
            "The CSV in "
                + src.words()
                + " has more than "
                + Sizes.count(limit)
                + " rows"
                + (start.from() > 1 ? " from row " + Sizes.count(start.from()) : "")
                + ": emit one message per row, or raise the limit (at most 100,000).");
      ArrayNode array = host.json().arrayNode();
      rows.forEach(array::add);
      Message out = in.withPayload(array);
      if (src.keepOnPage()) out = withoutAttachments(out);
      ObjectNode page = pagePayload(true, null, rows.size(), start.total(), counts, replaced);
      Message done = (src.keepOnPage() ? withoutAttachments(in) : in).withPayload(page);
      return Outputs.to("out", out).and("done", done).allOrNothing();
    }
    if (more && Paging.wholeFile(start)) {
      long seen = resumeAt[2];
      long where = Math.max(1, resumeAt[0]);
      String about = Sizes.count(Math.max(rows.size() + 1, seen * src.size() / where));
      throw new NodeError(
          byCost
              ? "The CSV in "
                  + src.words()
                  + " has more rows than this node reads at once: a page is at most about "
                  + Sizes.words(Paging.CSV_PAGE_COST)
                  + " as the inboxes count it, which is about "
                  + Sizes.count(rows.size())
                  + " rows of this file (it has about "
                  + about
                  + "), and this build cannot raise that. Split the file. Nothing was sent."
              : "The CSV in "
                  + src.words()
                  + " has more than one page of rows: this node reads up to its Limit of "
                  + Sizes.count(limit)
                  + " rows, and the CSV has about "
                  + about
                  + ". Raise Limit (at most "
                  + Sizes.count(MAX_LIMIT)
                  + "; a page is also cut at about "
                  + Sizes.words(Paging.CSV_PAGE_COST)
                  + " as the inboxes count it), or split the file. Nothing was sent.");
    }
    long total = start.total() + rows.size();
    ObjectNode nextAt = null;
    if (more) {
      nextAt = host.json().objectNode();
      nextAt.put("from", start.from() + rows.size());
      nextAt.put("offset", resumeAt[0]);
      nextAt.put("line", resumeAt[1]);
      nextAt.put("read", resumeAt[2]);
      nextAt.put("check", check);
      nextAt.put("total", total);
    }
    List<Message> parts = new ArrayList<>(rows.size());
    Message base = src.keepOnPage() ? withoutAttachments(in) : in;
    for (int i = 0; i < rows.size(); i++) {
      ObjectNode p = host.json().objectNode();
      p.set("row", rows.get(i));
      p.put("number", start.from() + i);
      p.put("line", lines.get(i));
      if (i == rows.size() - 1) {
        p.put("done", !more);
        p.set("next", nextAt == null ? p.nullNode() : nextAt);
      }
      parts.add(SplitParts.mark(base.withPayload(p), in.id(), i, rows.size(), "array", null));
    }
    ObjectNode page = pagePayload(!more, nextAt, rows.size(), total, counts, replaced);
    Message pageMessage = base.withPayload(page);
    Outputs o = parts.isEmpty() ? Outputs.none() : Outputs.toAll("out", parts);
    return o.and("done", pageMessage).allOrNothing();
  }

  private static ObjectNode pagePayload(
      boolean done, JsonNode next, int rows, long total, Counts counts, long replaced) {
    ObjectNode p = Paging.pagePayload(done, next, "rows", rows);
    p.put("total", total);
    p.put("skipped", counts.skipped);
    p.put("ragged", counts.ragged);
    p.put("replaced", replaced);
    return p;
  }

  // line in, row out

  static final String LINE_IN_ROW_OUT = "line-in-row-out";

  /** The streams whose header this instance has read, by trace: the newest 1,000. */
  private final Map<String, List<String>> headers =
      new java.util.LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, List<String>> eldest) {
          return size() > 1_000;
        }
      };

  /** The streams whose last quoted field is still open, by trace: the line that opened it. */
  private final Map<String, Long> openQuotes =
      new java.util.LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Long> eldest) {
          return size() > 1_000;
        }
      };

  /**
   * Whether a quoted field is still open at the end of this line, reading the quotes in order: a
   * line that starts inside a quoted field ({@code startInside}) is inside until a quote that is
   * not doubled; a quote opens a field only at the start of a field (after the delimiter or at the
   * line's start), and one in the middle of an unquoted field or after a closed one is plain text.
   * With {@code trim} (Trim spaces), spaces before a field are dropped first, as the reader does,
   * so a quote after them opens the field. Counting the quotes by odd or even gets lines such as {@code x",5" pipe,"y} wrong: three
   * quotes, but the last one opens a field.
   */
  static boolean endsInsideQuotes(
      String line, int quote, char delimiter, boolean trim, boolean startInside) {
    if (quote < 0) return false;
    final int atStart = 0, inField = 1, inQuotes = 2;
    int state = startInside ? inQuotes : atStart;
    for (int i = 0; i < line.length(); i++) {
      char ch = line.charAt(i);
      switch (state) {
        case inQuotes -> {
          if (ch == quote) {
            if (i + 1 < line.length() && line.charAt(i + 1) == quote) i++; // a doubled quote: text
            else state = inField; // the field closes; what follows is outside it
          }
        }
        case atStart -> {
          if (trim && delimiter != ' ' && ch == ' ') continue; // spaces before a field are dropped
          if (ch == quote) state = inQuotes;
          else if (ch != delimiter) state = inField;
        }
        default -> {
          if (ch == delimiter) state = atStart;
        }
      }
    }
    return state == inQuotes;
  }

  /**
   * One line of CSV in, one row out. The line is the text at Text path, or that value's 'text'
   * when it is an object (Stream Buffer's {text, index}); its index (from 0) says which line of the
   * file it is. The header of a stream is its line with index 0, remembered by the trace the lines
   * share (the message the stream started from).
   */
  private Outputs lineInRowOut(Message in, Config c, NodeHost<Config> host)
      throws NodeError, IOException {
    String path = c.textPath() == null || c.textPath().isBlank() ? "payload" : c.textPath();
    JsonNode v;
    try {
      v = Path.parse(path).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Text path: " + e.getMessage(), e);
    }
    long index = -1;
    if (v != null && v.isObject()) {
      if (v.path("index").isIntegralNumber()) index = v.get("index").asLong();
      v = v.get("text");
    }
    if (v == null || v.isMissingNode() || v.isNull() || !v.isString())
      throw new NodeError(
          "There is no line of CSV at "
              + path
              + " (nor at "
              + path
              + ".text): line-in-row-out takes one line of text, as Stream Buffer sends it.");
    String line = v.asString();
    boolean header = c.header() == null || c.header();
    List<String> names = c.columns() == null || c.columns().isEmpty() ? null : names(c.columns());
    boolean takesHeader = header && names == null;
    String where = index >= 0 ? "Line " + Sizes.count(index + 1) : "The line";
    int fieldLimit = c.fieldLimit() == null || c.fieldLimit() <= 0 ? DEFAULT_FIELD_LIMIT : c.fieldLimit();
    Long openedAt;
    synchronized (openQuotes) {
      openedAt = openQuotes.get(in.traceId());
      if (openedAt != null && index >= 0 && index < openedAt) openedAt = null; // a new stream
      // the field stays open until a line whose quotes, read in order, end outside it
      if (openedAt == null || !endsInsideQuotes(
              line, quote(c), delimiter(c), Boolean.TRUE.equals(c.trimSpaces()), true))
        openQuotes.remove(in.traceId());
    }
    if (openedAt != null)
      throw new NodeError(
          where
              + " belongs to the quoted field that line "
              + Sizes.count(openedAt)
              + " opened and did not close, so it is not a row of its own and is left out with"
              + " it. Lines go on as a row once the quote is closed.");
    CsvReader.Row row;
    try (Reader r = new java.io.StringReader(line)) {
      CsvReader csv =
          new CsvReader(r, delimiter(c), quote(c), fieldLimit, "the line")
              .trimSpaces(Boolean.TRUE.equals(c.trimSpaces()));
      row = csv.read();
      if (row != null && csv.read() != null)
        throw new NodeError(
            where
                + " holds more than one row (a line end inside it): line-in-row-out takes one line"
                + " at a time.");
    } catch (CsvReader.CsvError e) {
      if (e.getMessage().contains("never closed")) {
        if (index >= 0)
          synchronized (openQuotes) {
            openQuotes.put(in.traceId(), index + 1);
          }
        throw new NodeError(
            where
                + " opens a quote that is not closed on the line. A quoted field holding a line"
                + " end cannot be read a line at a time: read this file as one page (File Read's"
                + " attachment, then CSV), or check the line's quotes, or choose Quote: none."
                + " The lines after it, up to the one that closes the quote, are left out with it.");
      }
      throw new NodeError(where + ": " + e.getMessage());
    }
    if (takesHeader && index == 0) {
      synchronized (headers) {
        headers.put(in.traceId(), names(row == null ? List.of() : row.fields()));
      }
      return Outputs.none();
    }
    if (takesHeader) {
      if (index < 0)
        throw new NodeError(
            "The line has no index, so its header line cannot be found: Header row is on. Give the"
                + " column names in Columns, or turn Header row off, or send lines as Stream Buffer"
                + " does ({text, index}).");
      synchronized (headers) {
        names = headers.get(in.traceId());
      }
      if (names == null)
        throw new NodeError(
            where
                + " came before its header line (the line with index 0 of the same stream), or"
                + " the header was forgotten (a restart, or more than 1,000 streams at once). Lines"
                + " must reach CSV in order: give it one worker, or give the column names in"
                + " Columns.");
    }
    boolean blank = row == null || row.blank();
    if (blank && !"keep".equals(c.emptyLines())) return Outputs.none();
    if (row == null) row = new CsvReader.Row(List.of(""), new java.util.BitSet(), 1, true);
    if ("error".equals(c.raggedRows()) && names != null && !row.blank() && row.fields().size() != names.size())
      throw new NodeError(
          where
              + " has "
              + row.fields().size()
              + " fields, and the header "
              + names.size()
              + " (Ragged rows: error).");
    Counts counts = new Counts();
    JsonNode out = toRow(row, names, "numbers-and-booleans".equals(c.types()), counts);
    logKeptAsText(host, counts);
    ObjectNode p = JsonNodeFactory.instance.objectNode();
    p.set("row", out);
    if (index >= 0) {
      p.put("number", takesHeader ? index : index + 1);
      p.put("line", index + 1);
    }
    return Outputs.to("out", in.withPayload(p));
  }

  private static Message withoutAttachments(Message m) {
    Message out = m;
    for (String name : m.attachments().keySet()) out = out.withoutAttachment(name);
    return out;
  }

  /** Column names: a blank one becomes {@code column<N>}, a repeated one gets _2, _3. */
  static List<String> names(List<String> header) {
    List<String> out = new ArrayList<>(header.size());
    Set<String> seen = new LinkedHashSet<>();
    for (int i = 0; i < header.size(); i++) {
      String n = header.get(i) == null || header.get(i).isBlank() ? "column" + (i + 1) : header.get(i);
      String unique = n;
      for (int k = 2; seen.contains(unique); k++) unique = n + "_" + k;
      seen.add(unique);
      out.add(unique);
    }
    return out;
  }

  private static final Pattern NUMBER = Pattern.compile("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?");

  static JsonNode value(String text, boolean quoted, boolean numbers, Counts counts) {
    JsonNodeFactory j = JsonNodeFactory.instance;
    if (!numbers || quoted) return j.stringNode(text);
    if (text.equals("true") || text.equals("TRUE") || text.equals("True")) return j.booleanNode(true);
    if (text.equals("false") || text.equals("FALSE") || text.equals("False")) return j.booleanNode(false);
    if (text.length() <= 400 && NUMBER.matcher(text).matches()) {
      if (text.indexOf('.') < 0 && text.indexOf('e') < 0 && text.indexOf('E') < 0) {
        BigInteger b = new BigInteger(text);
        return b.bitLength() < 64 ? j.numberNode(b.longValue()) : j.numberNode(b);
      }
      if (!NumberText.fitsDouble(text)) {
        if (counts.keptAsText++ == 0) counts.firstKept = text;
        return j.stringNode(text);
      }
      double dv = Double.parseDouble(text);
      // before the decimal: a zero's exponent may be more than a decimal can carry
      if (dv == 0) return j.numberNode(dv);
      BigDecimal d = new BigDecimal(text);
      // a plain double when it says the same, so 3.5 stays 3.5 and is no BigDecimal in JSON
      if (new BigDecimal(Double.toString(dv)).compareTo(d) == 0)
        return j.numberNode(dv);
      return j.numberNode(d);
    }
    return j.stringNode(text);
  }

  private static JsonNode toRow(CsvReader.Row row, List<String> names, boolean numbers, Counts counts) {
    JsonNodeFactory j = JsonNodeFactory.instance;
    List<String> f = row.fields();
    if (names == null) {
      ArrayNode a = j.arrayNode();
      if (row.blank()) return a;
      for (int i = 0; i < f.size(); i++) a.add(value(f.get(i), row.quoted().get(i), numbers, counts));
      return a;
    }
    ObjectNode o = j.objectNode();
    if (row.blank()) {
      for (String n : names) o.put(n, "");
      return o;
    }
    if (f.size() != names.size()) counts.ragged++;
    for (int i = 0; i < names.size(); i++)
      o.set(names.get(i), i < f.size() ? value(f.get(i), row.quoted().get(i), numbers, counts) : j.nullNode());
    if (f.size() > names.size()) {
      ArrayNode extra = j.arrayNode();
      for (int i = names.size(); i < f.size(); i++)
        extra.add(value(f.get(i), row.quoted().get(i), numbers, counts));
      o.set(EXTRA, extra);
    }
    return o;
  }

  // write

  private Outputs write(Message in, Config c, NodeHost<Config> host) throws NodeError, IOException {
    JsonNode payload = in.payload();
    List<JsonNode> rows = new ArrayList<>();
    if (payload != null && payload.isArray()) payload.forEach(rows::add);
    else if (payload != null && payload.isObject()) rows.add(payload);
    else
      throw new NodeError(
          "The payload is "
              + (payload == null || payload.isNull() ? "empty" : "not an array or an object")
              + ": CSV writes an array of rows (objects or arrays), or one row.");
    // The text is built beside the rows (a builder, then a string, then the bytes of an attachment):
    // about three times the text the rows hold, reserved first; given back with the result.
    MemoryLease lease =
        WorkWait.reserve(host.memory(), 3 * MemoryEstimate.text(rowsChars(payload)), WRITE_HINT);
    boolean header = c.header() == null || c.header();
    boolean append = Boolean.TRUE.equals(c.appendRows());
    Context ctx = append ? host.context(Context.Level.NODE) : null;
    List<String> columns = c.columns() == null || c.columns().isEmpty() ? null : c.columns();
    boolean writeHeader = header;
    if (append) {
      JsonNode kept = ctx.get("columns");
      if (kept != null && kept.isArray()) {
        writeHeader = false;
        if (columns == null) {
          columns = new ArrayList<>();
          for (JsonNode n : kept) columns.add(n.asString());
        }
      }
    }
    if (columns == null) {
      for (JsonNode r : rows) {
        if (r.isObject()) {
          columns = new ArrayList<>();
          for (var e : r.properties()) if (!e.getKey().equals(EXTRA)) columns.add(e.getKey());
          break;
        }
        if (!r.isNull()) break;
      }
    }
    StringBuilder sb = new StringBuilder();
    CsvWriter w =
        new CsvWriter(sb, delimiter(c), quote(c), "LF".equals(c.lineEnd()) ? "\n" : "\r\n");
    Set<String> ignored = new LinkedHashSet<>();
    try {
      if (writeHeader && columns != null) w.row(columns, "the header");
      for (int i = 0; i < rows.size(); i++) {
        JsonNode r = rows.get(i);
        List<String> fields = new ArrayList<>();
        if (r.isObject()) {
          if (columns == null)
            throw new NodeError("Row " + (i + 1) + " is an object, but the columns are not known.");
          for (String col : columns) fields.add(text(r.get(col)));
          for (var e : r.properties())
            if (!columns.contains(e.getKey()) && !e.getKey().equals(EXTRA)) ignored.add(e.getKey());
          JsonNode extra = r.get(EXTRA);
          if (extra != null && extra.isArray()) for (JsonNode x : extra) fields.add(text(x));
        } else if (r.isArray()) {
          for (JsonNode x : r) fields.add(text(x));
        } else {
          fields.add(text(r));
        }
        w.row(fields, "row " + (i + 1));
      }
    } catch (CsvWriter.CsvError e) {
      throw new NodeError(e.getMessage());
    }
    if (!ignored.isEmpty())
      host.log()
          .warn(
              "Keys not in the columns were not written: "
                  + String.join(", ", ignored)
                  + ". Add them to Columns to write them.");
    if (append && columns != null && ctx.get("columns") == null) {
      ArrayNode keep = host.json().arrayNode();
      columns.forEach(keep::add);
      ctx.set("columns", keep);
    }
    String text = sb.toString();
    if ("attachment".equals(c.outputTo())) {
      String name =
          c.attachmentName() == null || c.attachmentName().isBlank() ? "data.csv" : c.attachmentName();
      String enc = c.encoding() == null || c.encoding().isBlank() ? TextDecoding.UTF_8 : c.encoding();
      byte[] bytes = encode(text, TextDecoding.charset(enc), enc);
      ObjectNode p = host.json().objectNode();
      p.put("rows", w.rows() - (writeHeader && columns != null ? 1 : 0));
      p.put("attachment", name);
      p.put("size", bytes.length);
      String type = "text/csv; charset=" + TextDecoding.charset(enc).name();
      return Outputs.to(
          "out", in.withPayload(p).withAttachment(lease.attachment(name, type, bytes)));
    }
    String path = c.textPath() == null || c.textPath().isBlank() ? "payload" : c.textPath();
    try {
      return Outputs.to("out", Path.parse(path).write(in, host.json().stringNode(text)));
    } catch (IllegalArgumentException e) {
      throw new NodeError("Text path: " + e.getMessage(), e);
    }
  }

  /** The characters the rows of a payload hold, and a few for each value (the text written is that). */
  static long rowsChars(JsonNode payload) {
    long n = 0;
    java.util.ArrayDeque<JsonNode> todo = new java.util.ArrayDeque<>();
    todo.push(payload);
    while (!todo.isEmpty()) {
      JsonNode v = todo.pop();
      if (v == null) continue;
      if (v.isContainer()) {
        for (JsonNode x : v.values()) todo.push(x);
        if (v.isObject()) for (var e : v.properties()) n += e.getKey().length();
      } else n += v.isString() ? v.asString().length() + 3 : 12;
    }
    return n;
  }

  private static String text(JsonNode v) {
    if (v == null || v.isNull() || v.isMissingNode()) return "";
    if (v.isString()) return v.asString();
    if (v.isNumber() || v.isBoolean()) return v.asString();
    return v.toString();
  }

  private static byte[] encode(String text, Charset cs, String name) throws NodeError {
    try {
      ByteBuffer b = TextDecoding.strictEncoder(cs).encode(CharBuffer.wrap(text));
      byte[] out = new byte[b.remaining()];
      b.get(out);
      return out;
    } catch (CharacterCodingException e) {
      throw new NodeError(
          "The CSV has a character that "
              + name
              + " cannot encode: choose UTF-8 or UTF-16 as the encoding.");
    }
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (draft != null && draft.outputWired("more"))
      problems.add(
          Problem.error(
              null,
              "CSV has no output 'more' in this build: a file is read as one page, and a large"
                  + " file a line at a time (File Read, Read as: stream, into Stream Buffer, into CSV"
                  + " with Emit line-in-row-out). Remove the connection from 'more'."));
    if (c.direction() != null && !List.of("parse", "write").contains(c.direction()))
      problems.add(Problem.error("direction", "Choose parse or write."));
    if (c.delimiter() != null && !List.of(",", ";", "tab", "|", "other").contains(c.delimiter()))
      problems.add(Problem.error("delimiter", "Choose , ; tab | or other."));
    if ("other".equals(c.delimiter())
        && (c.otherDelimiter() == null || c.otherDelimiter().length() != 1))
      problems.add(Problem.error("otherDelimiter", "Give exactly one character."));
    else if ("other".equals(c.delimiter())
        && (c.otherDelimiter().equals("\r") || c.otherDelimiter().equals("\n")))
      problems.add(Problem.error("otherDelimiter", "A line end cannot be the delimiter."));
    if (c.quote() != null && !List.of("\"", "'", "none").contains(c.quote()))
      problems.add(Problem.error("quote", "Choose \" ' or none."));
    if (c.quote() != null && quote(c) >= 0 && quote(c) == delimiter(c))
      problems.add(Problem.error("quote", "The quote cannot be the delimiter."));
    if (c.inputFrom() != null && !List.of("attachment", "payload-text").contains(c.inputFrom()))
      problems.add(Problem.error("inputFrom", "Choose attachment or payload-text."));
    if (c.textPath() != null && !c.textPath().isBlank()) Paths.checkPath("textPath", c.textPath(), problems);
    if (c.emit() != null
        && !List.of("one-message-per-row", "all-rows", LINE_IN_ROW_OUT).contains(c.emit()))
      problems.add(Problem.error("emit", "Choose one-message-per-row, all-rows or line-in-row-out."));
    if (c.limit() != null && (c.limit() < 1 || c.limit() > MAX_LIMIT))
      problems.add(Problem.error("limit", "Limit is 1 to 100,000."));
    if (c.types() != null && !List.of("text", "numbers-and-booleans").contains(c.types()))
      problems.add(Problem.error("types", "Choose text or numbers-and-booleans."));
    if (c.emptyLines() != null && !List.of("skip", "keep").contains(c.emptyLines()))
      problems.add(Problem.error("emptyLines", "Choose skip or keep."));
    if (c.raggedRows() != null && !List.of("keep", "error").contains(c.raggedRows()))
      problems.add(Problem.error("raggedRows", "Choose keep or error."));
    if (c.fieldLimit() != null && (c.fieldLimit() < 1 || c.fieldLimit() > 256 * Sizes.MIB))
      problems.add(Problem.error("fieldLimit", "The field length limit is 1 to 268,435,456."));
    if (c.pageLimitMib() != null && (c.pageLimitMib() < 1 || c.pageLimitMib() > 256))
      problems.add(Problem.error("pageLimitMib", "The page text limit is 1 to 256 MB."));
    else
      Capacity.check(
          problems, draft, "pageLimitMib", "The page text limit (this node needs several times the text in working memory)",
          (c.pageLimitMib() == null ? DEFAULT_PAGE_MIB : c.pageLimitMib()) * Sizes.MIB);
    String enc = TextDecoding.problem(c.encoding());
    if (enc != null) problems.add(Problem.error("encoding", enc));
    if (c.outputTo() != null && !List.of("payload-text", "attachment").contains(c.outputTo()))
      problems.add(Problem.error("outputTo", "Choose payload-text or attachment."));
    if (c.lineEnd() != null && !List.of("CRLF", "LF").contains(c.lineEnd()))
      problems.add(Problem.error("lineEnd", "Choose CRLF or LF."));
    Paging.check("from", c.from(), problems);
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
