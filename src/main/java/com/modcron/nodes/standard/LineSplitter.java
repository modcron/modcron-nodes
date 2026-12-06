// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * Splits a file into lines on its bytes, so each line's byte offset is known (a later page starts
 * there without reading the file again from the start). A line ends at LF, CR or CRLF; the last
 * line needs no line end. Bytes are split by the encoding's unit: one byte, or two for UTF-16 (whose
 * byte order comes from the mark at the file's start, big-endian without one). Each line is decoded
 * on its own, bytes not valid in the encoding replaced with U+FFFD and counted.
 */
final class LineSplitter {
  /** A line too long for the limit, in bytes. */
  static final class TooLong extends Exception {
    TooLong() {
      super(null, null, false, false);
    }
  }

  private final InputStream in;
  private final int unit; // 1, or 2 for UTF-16
  private final boolean littleEndian;
  private final Charset lineCharset; // without a byte order mark
  private final long end; // read no byte at or past this offset
  private final int lineLimit;
  private final byte[] buf = new byte[64 * 1024];
  private int pos;
  private int len;
  private long offset; // of buf[pos] in the file
  private long replaced;
  private int pendingUnit = -1; // a unit read ahead (after a CR)

  /**
   * @param in the file's bytes from {@code offset} on
   * @param offset where {@code in} starts in the file
   * @param end the size the file had when the page started: nothing at or past it is read
   * @param bomOrder the file's first bytes: for UTF-16 its byte order mark says the byte order
   */
  LineSplitter(
      InputStream in, long offset, long end, Charset cs, byte[] bomOrder, int lineLimitBytes) {
    this.in = in;
    this.offset = offset;
    this.end = end;
    this.lineLimit = lineLimitBytes;
    if (cs.equals(StandardCharsets.UTF_16)) {
      unit = 2;
      littleEndian =
          bomOrder != null && bomOrder.length >= 2 && bomOrder[0] == (byte) 0xFF
              && bomOrder[1] == (byte) 0xFE;
      lineCharset = littleEndian ? StandardCharsets.UTF_16LE : StandardCharsets.UTF_16BE;
    } else {
      unit = 1;
      littleEndian = false;
      lineCharset = cs;
    }
  }

  /** The byte offset of the next line to be read. */
  long offset() {
    return offset;
  }

  /** Invalid bytes replaced so far. */
  long replaced() {
    return replaced;
  }

  /** The byte order mark's length at the file's start for this encoding and those bytes. */
  static int bomLength(Charset cs, byte[] start) {
    if (start.length >= 3
        && cs.equals(StandardCharsets.UTF_8)
        && start[0] == (byte) 0xEF
        && start[1] == (byte) 0xBB
        && start[2] == (byte) 0xBF) return 3;
    if (start.length >= 2
        && cs.equals(StandardCharsets.UTF_16)
        && ((start[0] == (byte) 0xFE && start[1] == (byte) 0xFF)
            || (start[0] == (byte) 0xFF && start[1] == (byte) 0xFE))) return 2;
    return 0;
  }

  /** Skips bytes at the start (a byte order mark). */
  void skip(int n) throws IOException {
    for (int i = 0; i < n; i++) if (nextByte() < 0) return;
  }

  private int nextByte() throws IOException {
    if (pos == len) {
      long left = end - offset;
      if (left <= 0) return -1;
      int n = in.read(buf, 0, (int) Math.min(buf.length, left));
      if (n < 0) return -1;
      pos = 0;
      len = n;
    }
    offset++;
    return buf[pos++] & 0xFF;
  }

  /** The next unit (a byte, or a UTF-16 code unit), or -1 at the end. */
  private int nextUnit() throws IOException {
    if (pendingUnit >= 0) {
      int u = pendingUnit;
      pendingUnit = -1;
      offset += unit;
      return u;
    }
    int a = nextByte();
    if (a < 0 || unit == 1) return a;
    int b = nextByte();
    if (b < 0) return a; // an odd last byte: decoded (and replaced) with the line
    return littleEndian ? (b << 8) | a : (a << 8) | b;
  }

  private void putUnit(ByteArrayOutputStream line, int u) {
    if (unit == 1) {
      line.write(u);
    } else if (littleEndian) {
      line.write(u & 0xFF);
      line.write(u >> 8);
    } else {
      line.write(u >> 8);
      line.write(u & 0xFF);
    }
  }

  /** The next line without its line end, or null at the end; its bytes counted against the limit. */
  String next() throws IOException, TooLong {
    int u = nextUnit();
    if (u < 0) return null;
    ByteArrayOutputStream line = new ByteArrayOutputStream();
    while (u >= 0 && u != '\n' && u != '\r') {
      if (line.size() >= lineLimit) throw new TooLong();
      putUnit(line, u);
      u = nextUnit();
    }
    if (u == '\r') {
      int after = nextUnit();
      if (after >= 0 && after != '\n') {
        pendingUnit = after;
        offset -= unit;
      }
    }
    return decode(line.toByteArray());
  }

  private String decode(byte[] bytes) {
    CharsetDecoder d =
        lineCharset
            .newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT);
    ByteBuffer bb = ByteBuffer.wrap(bytes);
    CharBuffer cb = CharBuffer.allocate((int) (bytes.length * (double) d.maxCharsPerByte()) + 4);
    while (true) {
      CoderResult r = d.decode(bb, cb, true);
      if (r.isError()) {
        bb.position(bb.position() + r.length());
        cb.put('\uFFFD');
        replaced++;
        continue;
      }
      if (r.isOverflow()) {
        CharBuffer bigger = CharBuffer.allocate(cb.capacity() * 2 + 4);
        cb.flip();
        bigger.put(cb);
        cb = bigger;
        continue;
      }
      break;
    }
    d.flush(cb);
    cb.flip();
    return cb.toString();
  }
}
