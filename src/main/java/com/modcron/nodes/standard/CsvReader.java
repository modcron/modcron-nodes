// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.io.Reader;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

/**
 * Reads CSV row by row from a stream of characters, as RFC 4180 says, and a little more leniently:
 *
 * <ul>
 *   <li>a row ends at CR, LF or CRLF (also a file that mixes them), and the last row needs no line
 *       end;
 *   <li>a field that starts with the quote character is quoted: it may contain the delimiter, line
 *       ends (CR, LF, CRLF, kept as they are) and the quote doubled ({@code ""} is one {@code "});
 *   <li>a quote inside a field that did not start with one is an ordinary character, and text
 *       after a closing quote, before the next delimiter, is added to the field ({@code "ab"c} is
 *       {@code abc}), as spreadsheet programs read them;
 *   <li>a byte order mark at the very start is dropped.
 * </ul>
 *
 * Only one row is kept at a time, and a field longer than the field length limit stops the reading
 * in words (a quote that is never closed would otherwise read the rest of the file into one field).
 * A quote still open at the end of the input is an error in words, naming the row and line where it
 * opened.
 */
final class CsvReader {
  /** A failure to read the CSV, in words. */
  static final class CsvError extends Exception {
    CsvError(String what) {
      super(what);
    }
  }

  /**
   * One row as read.
   *
   * @param fields its fields, never empty
   * @param quoted which fields were quoted (so "42" in quotes stays text)
   * @param line the line of the input the row starts on, from 1
   * @param blank true for an empty line (no characters at all between two line ends)
   */
  record Row(List<String> fields, BitSet quoted, long line, boolean blank) {}

  private final Reader in;
  private final char delimiter;
  private final int quote; // -1: no quoting
  private final int fieldLimit;
  private final String source;
  private boolean trim;
  private final char[] buf = new char[8192];
  private int pos;
  private int len;
  private boolean started;
  private boolean ended;
  private long line = 1;
  private long rows;
  private long position; // characters taken from the input, a byte order mark included

  /**
   * @param in the characters (read with its own buffering here; closed by the caller)
   * @param delimiter between fields
   * @param quote the quote character, or -1 for none (then a field cannot contain the delimiter or a
   *     line end)
   * @param fieldLimit the longest field, in characters
   * @param source what the input is, for the words of an error ("the attachment data.csv")
   */
  CsvReader(Reader in, char delimiter, int quote, int fieldLimit, String source) {
    this.in = in;
    this.delimiter = delimiter;
    this.quote = quote;
    this.fieldLimit = fieldLimit;
    this.source = source;
  }

  /**
   * Drops spaces around each field: before an opening quote and after a closing one, and at both
   * ends of an unquoted field (spaces inside quotes are kept).
   */
  CsvReader trimSpaces(boolean on) {
    this.trim = on;
    return this;
  }

  /** Characters taken from the input so far: where the next row starts, between rows. */
  long position() {
    return position;
  }

  /** The line the next row starts on. */
  long line() {
    return line;
  }

  /**
   * Goes on from a place an earlier reading of the same input reached between two rows (its
   * {@link #position()}, {@link #line()} and {@link #rowsRead()}), skipping the characters before
   * it without reading them as CSV. Only forward.
   */
  void resume(long at, long atLine, long rowsBefore) throws IOException {
    if (!started) {
      started = true;
      if (peek() == '\uFEFF') next();
    }
    long skip = at - position;
    long inBuffer = Math.min(skip, len - pos);
    pos += (int) inBuffer;
    position += inBuffer;
    skip -= inBuffer;
    while (skip > 0) {
      long n = in.skip(skip);
      if (n <= 0) {
        if (in.read() < 0) break;
        n = 1;
      }
      skip -= n;
      position += n;
    }
    line = atLine;
    rows = rowsBefore;
  }

  /** Rows read so far, blank lines included. */
  long rowsRead() {
    return rows;
  }

  private int peek() throws IOException {
    if (pos == len) {
      if (ended) return -1;
      int n;
      do {
        n = in.read(buf, 0, buf.length);
      } while (n == 0);
      if (n < 0) {
        ended = true;
        return -1;
      }
      pos = 0;
      len = n;
    }
    return buf[pos];
  }

  private int next() throws IOException {
    int c = peek();
    if (c >= 0) {
      pos++;
      position++;
    }
    return c;
  }

  /** The next row, or null at the end of the input. */
  Row read() throws IOException, CsvError {
    if (!started) {
      started = true;
      if (peek() == '\uFEFF') next();
    }
    if (peek() < 0) return null;
    long startLine = line;
    List<String> fields = new ArrayList<>();
    BitSet quoted = new BitSet();
    StringBuilder f = new StringBuilder();
    boolean any = false; // a character of the row was read (other than its line end)
    while (true) {
      // one field
      f.setLength(0);
      int c = peek();
      if (trim && delimiter != ' ') {
        while (c == ' ') {
          next();
          any = true;
          c = peek();
        }
      }
      if (quote >= 0 && c == quote) {
        any = true;
        next();
        quoted.set(fields.size());
        long openLine = line;
        while (true) {
          c = next();
          if (c < 0)
            throw new CsvError(
                "Row "
                    + (rows + 1)
                    + " of "
                    + source
                    + " opens a quote on line "
                    + openLine
                    + " that is never closed: the file ends inside it. Check that row's quotes,"
                    + " or choose Quote: none if the file does not quote its fields.");
          if (c == quote) {
            if (peek() == quote) {
              next();
              add(f, (char) quote, startLine);
              continue;
            }
            break; // the closing quote
          }
          if (c == '\r') {
            if (peek() == '\n') {
              next();
              add(f, '\r', startLine);
              c = '\n';
            }
            line++;
          } else if (c == '\n') {
            line++;
          }
          add(f, (char) c, startLine);
        }
        // text after the closing quote, up to the delimiter or line end, is added as it is
        while ((c = peek()) >= 0 && c != delimiter && c != '\r' && c != '\n') {
          next();
          if (trim && c == ' ') continue;
          add(f, (char) c, startLine);
        }
      } else {
        while ((c = peek()) >= 0 && c != delimiter && c != '\r' && c != '\n') {
          next();
          any = true;
          add(f, (char) c, startLine);
        }
        if (trim) {
          int end = f.length();
          while (end > 0 && f.charAt(end - 1) == ' ') end--;
          f.setLength(end);
        }
      }
      fields.add(f.toString());
      c = next();
      if (c == delimiter) {
        any = true;
        continue;
      }
      if (c == '\r') {
        if (peek() == '\n') next();
        line++;
      } else if (c == '\n') {
        line++;
      }
      rows++;
      return new Row(fields, quoted, startLine, !any);
    }
  }

  private void add(StringBuilder f, char c, long startLine) throws CsvError {
    if (f.length() >= fieldLimit)
      throw new CsvError(
          "Row "
              + (rows + 1)
              + " of "
              + source
              + " (from line "
              + startLine
              + ") has a field longer than this node's field length limit of "
              + Sizes.count(fieldLimit)
              + " characters"
              + (quote >= 0
                  ? ": often a quote that is never closed. Check that row's quotes, or raise the"
                      + " limit."
                  : ": raise the limit if the field is meant to be that long."));
    f.append(c);
  }
}
