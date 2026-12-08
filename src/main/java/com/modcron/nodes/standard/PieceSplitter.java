// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;

/**
 * Cuts a stream of bytes into pieces on a delimiter, holding at most one piece (and the delimiter)
 * at a time, whatever the stream's length. A delimiter split across two reads is found as one. The
 * delimiter is matched only at whole units (one byte, or two for UTF-16 text), so a UTF-16 line end
 * is never found inside a character. With {@code dropCrBeforeLf} a CR right before the delimiter
 * (LF) is left out of the piece too, so a file with CRLF line ends gives the same pieces as one with
 * LF. The last piece needs no delimiter; a stream that ends with the delimiter has no empty piece
 * after it.
 */
final class PieceSplitter {
  /** A piece longer than the largest allowed. */
  static final class TooLong extends Exception {
    TooLong() {
      super(null, null, false, false);
    }
  }

  private final InputStream in;
  private final byte[] delimiter;
  private final int unit;
  private final boolean dropCrBeforeLf;
  private final int largest;
  private final byte[] buf = new byte[64 * 1024];
  private int pos;
  private int len;
  private boolean ended;
  private byte[] piece = new byte[256];
  private int pieceLength;
  private long consumed; // bytes of the stream taken into pieces and delimiters so far
  private long pieceStart; // the byte the current piece starts at
  private boolean delimited; // whether the current piece was ended by the delimiter

  /**
   * @param delimiter the bytes that end a piece (at least one, a whole number of units)
   * @param unit 1, or 2 for UTF-16 text
   * @param dropCrBeforeLf whether a CR unit right before the delimiter is left out too
   * @param largestPiece the longest piece, in bytes, without its delimiter
   */
  PieceSplitter(
      InputStream in, byte[] delimiter, int unit, boolean dropCrBeforeLf, int largestPiece) {
    if (delimiter.length == 0 || delimiter.length % unit != 0)
      throw new IllegalArgumentException("the delimiter is a whole number of units");
    this.in = in;
    this.delimiter = delimiter.clone();
    this.unit = unit;
    this.dropCrBeforeLf = dropCrBeforeLf;
    this.largest = largestPiece;
  }

  /** The current piece's bytes, from 0 to {@link #length()}; valid until the next {@link #next()}. */
  byte[] bytes() {
    return piece;
  }

  /** The current piece's length in bytes. */
  int length() {
    return pieceLength;
  }

  /** Whether the current piece was ended by the delimiter (false for a last piece without one). */
  boolean delimited() {
    return delimited;
  }

  /** The byte of the stream the current piece starts at. */
  long start() {
    return pieceStart;
  }

  /** The bytes read from the stream so far. */
  long consumed() {
    return consumed;
  }

  /** Skips bytes at the start, such as a byte order mark. */
  void skip(int n) throws IOException {
    for (int i = 0; i < n && fill(); i++) {
      pos++;
      consumed++;
    }
  }

  /** Reads ahead when the buffer is used up; false at the end of the stream. */
  private boolean fill() throws IOException {
    if (pos < len) return true;
    if (ended) return false;
    int n = in.read(buf, 0, buf.length);
    while (n == 0) n = in.read(buf, 0, buf.length);
    if (n < 0) {
      ended = true;
      return false;
    }
    pos = 0;
    len = n;
    return true;
  }

  private void append(byte[] from, int off, int n) {
    int need = pieceLength + n;
    if (need > piece.length)
      piece =
          Arrays.copyOf(
              piece,
              (int) Math.min(Math.max(need, 2L * piece.length), (long) largest + slack() + buf.length));
    System.arraycopy(from, off, piece, pieceLength, n);
    pieceLength = need;
  }

  /** What a piece may hold beyond the largest while it is matched: the delimiter, and a CR. */
  private int slack() {
    return delimiter.length + (dropCrBeforeLf ? unit : 0);
  }

  /**
   * Moves to the next piece.
   *
   * @return false at the end of the stream (no more pieces)
   * @throws TooLong once a piece passes the largest allowed
   */
  boolean next() throws IOException, TooLong {
    pieceLength = 0;
    pieceStart = consumed;
    delimited = false;
    if (!fill()) return false;
    byte lastByte = delimiter[delimiter.length - 1];
    while (fill()) {
      if (unit == 1) {
        // find the delimiter's last byte in what was read with a tight loop, then look behind it
        int i = pos;
        while (i < len && buf[i] != lastByte) i++;
        boolean found = i < len;
        int upTo = found ? i + 1 : len;
        append(buf, pos, upTo - pos);
        consumed += upTo - pos;
        pos = upTo;
        if (found && pieceLength >= delimiter.length && endsWithDelimiter()) {
          pieceLength -= delimiter.length;
          return ended();
        }
      } else {
        // any other delimiter: a unit at a time, matched at whole units only
        int n = Math.min(unit, len - pos);
        append(buf, pos, n);
        pos += n;
        consumed += n;
        while (n < unit && fill()) { // a unit cut in two by the read: take the rest of it
          append(buf, pos, 1);
          pos++;
          consumed++;
          n++;
        }
        if (pieceLength >= delimiter.length && endsWithDelimiter()) {
          pieceLength -= delimiter.length;
          return ended();
        }
      }
      if (pieceLength > largest + slack()) throw new TooLong();
    }
    // the end of the stream: what is left is the last piece, with no delimiter after it
    if (pieceLength > largest) throw new TooLong();
    return true;
  }

  /** A piece ended by the delimiter: its CR left out if asked, and its length checked. */
  private boolean ended() throws TooLong {
    delimited = true;
    dropCr();
    if (pieceLength > largest) throw new TooLong();
    return true;
  }

  private boolean endsWithDelimiter() {
    int from = pieceLength - delimiter.length;
    if (from % unit != 0) return false;
    for (int i = 0; i < delimiter.length; i++) if (piece[from + i] != delimiter[i]) return false;
    return true;
  }

  private void dropCr() {
    if (!dropCrBeforeLf || pieceLength < unit) return;
    if (unit == 1) {
      if (piece[pieceLength - 1] == '\r') pieceLength--;
      return;
    }
    // UTF-16: the CR unit in the same byte order as the LF of the delimiter
    boolean bigEndian = delimiter[0] == 0;
    byte hi = piece[pieceLength - 2], lo = piece[pieceLength - 1];
    if (bigEndian ? hi == 0 && lo == '\r' : lo == 0 && hi == '\r') pieceLength -= 2;
  }
}
