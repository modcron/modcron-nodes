// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.util.List;

/**
 * Writes CSV rows as RFC 4180 says: a field is quoted only when it needs to be (it contains the
 * delimiter, the quote character, a line end, or starts or ends with a space), and a quote inside
 * it is doubled. Rows end in CRLF or LF.
 */
final class CsvWriter {
  /** A row that cannot be written as CSV with these settings, in words. */
  static final class CsvError extends Exception {
    CsvError(String what) {
      super(what);
    }
  }

  private final Appendable out;
  private final char delimiter;
  private final int quote; // -1: no quoting
  private final String lineEnd;
  private long rows;

  CsvWriter(Appendable out, char delimiter, int quote, String lineEnd) {
    this.out = out;
    this.delimiter = delimiter;
    this.quote = quote;
    this.lineEnd = lineEnd;
  }

  /** Rows written so far. */
  long rows() {
    return rows;
  }

  /**
   * Writes one row.
   *
   * @param what the row as people count it, for the words of an error ("row 3", "the header")
   */
  void row(List<String> fields, String what) throws IOException, CsvError {
    for (int i = 0; i < fields.size(); i++) {
      if (i > 0) out.append(delimiter);
      String f = fields.get(i) == null ? "" : fields.get(i);
      if (needsQuotes(f)) {
        if (quote < 0)
          throw new CsvError(
              "Column "
                  + (i + 1)
                  + " of "
                  + what
                  + " contains the delimiter or a line end, which cannot be written with Quote:"
                  + " none. Choose a quote character, or another delimiter.");
        out.append((char) quote);
        for (int k = 0; k < f.length(); k++) {
          char c = f.charAt(k);
          if (c == quote) out.append(c);
          out.append(c);
        }
        out.append((char) quote);
      } else {
        out.append(f);
      }
    }
    // a row of one empty field would read back as an empty line: quote it so it stays a row
    if (fields.size() == 1 && (fields.getFirst() == null || fields.getFirst().isEmpty())) {
      if (quote >= 0) out.append((char) quote).append((char) quote);
    }
    out.append(lineEnd);
    rows++;
  }

  private boolean needsQuotes(String f) {
    if (f.isEmpty()) return false;
    // spaces at an edge are quoted so a reader that trims keeps them; without quoting they stay
    if (quote >= 0 && (f.charAt(0) == ' ' || f.charAt(f.length() - 1) == ' ')) return true;
    for (int k = 0; k < f.length(); k++) {
      char c = f.charAt(k);
      if (c == delimiter || c == '\r' || c == '\n' || c == quote) return true;
    }
    return false;
  }
}
