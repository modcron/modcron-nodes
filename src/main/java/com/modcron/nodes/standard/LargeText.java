// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryEstimate;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Reader;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.util.ArrayList;
import java.util.List;

/**
 * Turning a large text into bytes, and bytes into a large text, with as few copies of it in memory
 * as Java allows, and saying how much those copies hold so a node can reserve them first.
 *
 * <p>Java holds a text as one byte a character while every character is Latin-1, and two bytes a
 * character otherwise. The JDK's shortcuts make copies a node does not see: {@code
 * getBytes(UTF_8)} of a text with a character beyond Latin-1 makes an array of three bytes a
 * character and then trims it (about 4 bytes a character at the peak); a decoder's {@code
 * decode(...).toString()} about 5 bytes a character of the result; {@code new String(bytes,
 * UTF_8)} about 5. Here a text is encoded a piece at a time, so nothing its size is made, and a
 * text is built in two passes: the first counts its characters and whether any is beyond Latin-1,
 * the second decodes into small pieces joined once into the text, so what is held at the peak is
 * the pieces and the text (2 bytes a character each, or 1 for Latin-1), and the text is the only
 * large array.
 */
final class LargeText {
  private LargeText() {}

  /** The size of the pieces a text is encoded or decoded in. */
  static final int PIECE = 8 * 1024;

  /**
   * What a text of this many characters holds: one byte a character when all are Latin-1 (with
   * compact strings, as every server runs; without them it would be two).
   */
  static long held(long chars, boolean wide) {
    return wide ? MemoryEstimate.text(chars) : MemoryEstimate.bytes(chars) + 32;
  }

  /** Whether the text has a character beyond Latin-1, so that Java holds it at two bytes a character. */
  static boolean wide(String s) {
    for (int i = 0, n = s.length(); i < n; i++) if (s.charAt(i) > 0xFF) return true;
    return false;
  }

  /**
   * Writes the text to {@code out} in the charset, a piece at a time.
   *
   * @param strict fail on a character the charset cannot encode; otherwise it is replaced, as
   *     {@code String.getBytes} does
   * @throws CharacterCodingException (strict only) at the first character that cannot be encoded
   */
  static void write(String s, Charset cs, boolean strict, OutputStream out) throws IOException {
    write(new String[] {s}, cs, strict, out);
  }

  /** As {@link #write(String, Charset, boolean, OutputStream)}, for texts written one after another as one. */
  static void write(String[] texts, Charset cs, boolean strict, OutputStream out) throws IOException {
    CodingErrorAction action = strict ? CodingErrorAction.REPORT : CodingErrorAction.REPLACE;
    CharsetEncoder e = cs.newEncoder().onMalformedInput(action).onUnmappableCharacter(action);
    char[] piece = new char[PIECE];
    CharBuffer in = CharBuffer.wrap(piece);
    in.limit(0);
    ByteBuffer bytes = ByteBuffer.allocate((int) (PIECE * e.maxBytesPerChar()) + 16);
    int t = 0;
    int at = 0;
    while (true) {
      // what the encoder left (half of a surrogate pair) goes first, then the next piece
      in.compact();
      while (in.hasRemaining() && t < texts.length) {
        int k = Math.min(in.remaining(), texts[t].length() - at);
        texts[t].getChars(at, at + k, piece, in.position());
        in.position(in.position() + k);
        at += k;
        if (at == texts[t].length()) {
          t++;
          at = 0;
        }
      }
      in.flip();
      boolean last = t == texts.length;
      CoderResult r = e.encode(in, bytes, last);
      if (r.isError()) r.throwException();
      drain(bytes, out);
      if (r.isOverflow()) continue; // the rest of this piece: the buffer is empty again
      if (last && !in.hasRemaining()) break;
    }
    while (true) {
      CoderResult r = e.flush(bytes);
      drain(bytes, out);
      if (r.isUnderflow()) break;
    }
  }

  private static void drain(ByteBuffer bytes, OutputStream out) throws IOException {
    bytes.flip();
    if (bytes.hasRemaining()) out.write(bytes.array(), bytes.position(), bytes.remaining());
    bytes.clear();
  }

  /** The number of bytes {@link #write} writes, found without keeping them. */
  static long encodedLength(String s, Charset cs, boolean strict) throws IOException {
    return encodedLength(new String[] {s}, cs, strict);
  }

  static long encodedLength(String[] texts, Charset cs, boolean strict) throws IOException {
    Counting c = new Counting();
    write(texts, cs, strict, c);
    return c.size;
  }

  /**
   * The text in the charset, in an array of exactly its size: the bytes are counted first, then
   * written once. The array is the only copy (reserve {@code MemoryEstimate.bytes(length)}, from
   * {@link #encodedLength}).
   */
  static byte[] encode(String s, Charset cs, boolean strict, long length) throws IOException {
    return encode(new String[] {s}, cs, strict, length);
  }

  static byte[] encode(String[] texts, Charset cs, boolean strict, long length) throws IOException {
    if (length > Integer.MAX_VALUE - 16) throw new IOException("the text is too long to be held as bytes");
    Exact exact = new Exact(new byte[(int) length]);
    write(texts, cs, strict, exact);
    if (exact.at != exact.bytes.length) throw new IOException("the text gave a different length the second time");
    return exact.bytes;
  }

  /** How long a text is, in characters, and whether any is beyond Latin-1. */
  record Measure(long chars, boolean wide) {
    /** What the pieces and the text they make hold together, at the peak of {@link #build}. */
    long building() {
      return 2 * held(chars, wide);
    }
  }

  /** Reads all of {@code r}, keeping nothing: what {@link #build} will need. */
  static Measure measure(Reader r) throws IOException {
    char[] piece = new char[PIECE];
    long chars = 0;
    boolean wide = false;
    for (int n; (n = r.read(piece, 0, piece.length)) >= 0; ) {
      if (!wide)
        for (int i = 0; i < n; i++)
          if (piece[i] > 0xFF) {
            wide = true;
            break;
          }
      chars += n;
    }
    return new Measure(chars, wide);
  }

  /**
   * The text {@code r} reads, which {@link #measure} measured on an earlier read of the same
   * source, built from small pieces joined once into the text. Reserve {@link
   * Measure#building()} first.
   *
   * @throws Changed if the source gives other characters than were measured (more, fewer, or
   *     wide where it measured none)
   */
  static String build(Reader r, Measure m) throws IOException {
    if (m.chars() > Integer.MAX_VALUE - 16) throw new IOException("the text is too long to be held as one text");
    // read into small texts of a piece each, then joined once into the text: the text is the only
    // large array made. A builder of the text's size would be a second one, and two arrays of that
    // size may not fit side by side in the heap even when the memory for both was given (G1 needs
    // each in contiguous regions of its own, Serial in its old generation)
    List<String> pieces = new ArrayList<>((int) (m.chars() / BUILD_PIECE) + 1);
    char[] piece = new char[BUILD_PIECE];
    long length = 0;
    while (true) {
      int n = r.read(piece, 0, piece.length);
      if (n < 0) break;
      if (n == 0) continue;
      // fill the piece before it becomes a text, so the pieces are few
      while (n < piece.length) {
        int k = r.read(piece, n, piece.length - n);
        if (k < 0) break;
        n += k;
      }
      length += n;
      if (length > m.chars()) throw new Changed();
      // a text measured as Latin-1 that turns wide was reserved at one byte a character
      if (!m.wide())
        for (int i = 0; i < n; i++) if (piece[i] > 0xFF) throw new Changed();
      pieces.add(new String(piece, 0, n));
    }
    if (length != m.chars()) throw new Changed();
    return String.join("", pieces);
  }

  /**
   * The characters of each piece {@link #build} joins: 128 KiB at two bytes a character, well under
   * the size the collectors treat as one large object.
   */
  static final int BUILD_PIECE = 64 * 1024;

  /**
   * A source that gave more or fewer characters than when it was measured, or one beyond Latin-1
   * where it measured none: it changed in between.
   */
  static final class Changed extends IOException {
    private static final long serialVersionUID = 1L;

    Changed() {
      super("the data changed while it was read");
    }
  }

  private static final class Counting extends OutputStream {
    long size;

    @Override
    public void write(int b) {
      size++;
    }

    @Override
    public void write(byte[] b, int off, int len) {
      size += len;
    }
  }

  private static final class Exact extends OutputStream {
    final byte[] bytes;
    int at;

    Exact(byte[] bytes) {
      this.bytes = bytes;
    }

    @Override
    public void write(int b) throws IOException {
      write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      if (len > bytes.length - at) throw new IOException("the text gave a different length the second time");
      System.arraycopy(b, off, bytes, at, len);
      at += len;
    }
  }

  /**
   * A writer that keeps what is written as texts of {@link #BUILD_PIECE} characters, joined once
   * into the whole text by {@link #text}: at the peak the pieces and the text (each at one byte a
   * character while all are Latin-1), where a {@code StringWriter} or Jackson's own writer holds
   * the characters at two bytes each and then the text.
   */
  static final class PieceWriter extends java.io.Writer {
    private final List<String> pieces = new ArrayList<>();
    private final char[] piece = new char[BUILD_PIECE];
    private int n;

    @Override
    public void write(char[] c, int off, int len) {
      while (len > 0) {
        int k = Math.min(len, piece.length - n);
        System.arraycopy(c, off, piece, n, k);
        n += k;
        off += k;
        len -= k;
        if (n == piece.length) flush();
      }
    }

    @Override
    public void write(String s, int off, int len) {
      while (len > 0) {
        int k = Math.min(len, piece.length - n);
        s.getChars(off, off + k, piece, n);
        n += k;
        off += k;
        len -= k;
        if (n == piece.length) flush();
      }
    }

    @Override
    public void flush() {
      if (n > 0) pieces.add(new String(piece, 0, n));
      n = 0;
    }

    @Override
    public void close() {
      flush();
    }

    /** The whole text written; the pieces are let go. */
    String text() {
      flush();
      String all = String.join("", pieces);
      pieces.clear();
      return all;
    }
  }
}
