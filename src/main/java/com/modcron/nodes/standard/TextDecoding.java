// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * The character encodings the file and CSV nodes offer, and a decoding reader that replaces bytes
 * that are not valid in the encoding with U+FFFD and counts them, so a node can say how many it
 * replaced instead of failing on the first.
 */
final class TextDecoding {
  /** The encodings offered, as the fields show them. */
  static final String UTF_8 = "UTF-8";

  static final String WINDOWS_1252 = "Windows-1252";
  static final String ISO_8859_1 = "ISO-8859-1";
  static final String UTF_16 = "UTF-16";
  static final List<String> ENCODINGS = List.of(UTF_8, WINDOWS_1252, ISO_8859_1, UTF_16);

  /** Help text for an encoding field. */
  static final String HELP =
      "The character encoding of the text. UTF-8 for most files; Windows-1252 for files saved by"
          + " Excel on Windows in Western Europe (é, ü, €); ISO-8859-1 for older Latin-1 files;"
          + " UTF-16 for files with a UTF-16 byte order mark (Excel's 'Unicode text'). A byte order"
          + " mark at the start is dropped. Bytes that are not valid in the encoding are replaced"
          + " with � and counted ('replaced').";

  private TextDecoding() {}

  /** The charset for a field's value; null or blank is UTF-8. */
  static Charset charset(String name) {
    if (name == null || name.isBlank()) return StandardCharsets.UTF_8;
    return switch (name) {
      case UTF_8 -> StandardCharsets.UTF_8;
      case WINDOWS_1252 -> Charset.forName("windows-1252");
      case ISO_8859_1 -> StandardCharsets.ISO_8859_1;
      case UTF_16 -> StandardCharsets.UTF_16;
      default ->
          throw new IllegalArgumentException(
              "Unknown encoding '" + name + "': choose one of " + String.join(", ", ENCODINGS) + ".");
    };
  }

  /** The problem with an encoding field's value, or null. */
  static String problem(String name) {
    if (name == null || name.isBlank() || ENCODINGS.contains(name)) return null;
    return "Choose one of " + String.join(", ", ENCODINGS) + ".";
  }

  /** An encoder for writing that fails on characters the encoding cannot encode. */
  static CharsetEncoder strictEncoder(Charset cs) {
    return cs.newEncoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT);
  }

  /**
   * A reader of the bytes as characters in the charset; invalid bytes become U+FFFD and are counted
   * ({@link #replaced()}). It also counts the bytes taken from the stream.
   */
  static final class CountingReader extends Reader {
    private final InputStream in;
    private final CharsetDecoder decoder;
    private final ByteBuffer bytes = ByteBuffer.allocate(16 * 1024);
    private final CharBuffer chars = CharBuffer.allocate(16 * 1024);
    private boolean eof;
    private boolean flushed;
    private long replaced;

    CountingReader(InputStream in, Charset cs) {
      this.in = in;
      this.decoder =
          cs.newDecoder()
              .onMalformedInput(CodingErrorAction.REPORT)
              .onUnmappableCharacter(CodingErrorAction.REPORT);
      bytes.flip();
      chars.flip();
    }

    /** Invalid bytes (or byte sequences) replaced so far. */
    long replaced() {
      return replaced;
    }

    @Override
    public int read(char[] dst, int off, int len) throws IOException {
      if (len == 0) return 0;
      while (!chars.hasRemaining()) {
        if (flushed) return -1;
        fill();
      }
      int n = Math.min(len, chars.remaining());
      chars.get(dst, off, n);
      return n;
    }

    private void fill() throws IOException {
      chars.clear();
      try {
        while (chars.position() == 0) {
          if (!eof && bytes.remaining() < 16) {
            bytes.compact();
            int n = in.read(bytes.array(), bytes.position(), bytes.remaining());
            if (n < 0) eof = true;
            else bytes.position(bytes.position() + n);
            bytes.flip();
          }
          CoderResult r = decoder.decode(bytes, chars, eof);
          if (r.isError()) {
            bytes.position(bytes.position() + r.length());
            if (chars.remaining() < 1) break;
            chars.put('\uFFFD');
            replaced++;
            continue;
          }
          if (r.isOverflow()) break;
          if (eof) {
            if (bytes.hasRemaining()) continue;
            decoder.flush(chars);
            flushed = true;
            break;
          }
        }
      } finally {
        chars.flip();
      }
    }

    @Override
    public void close() throws IOException {
      in.close();
    }
  }
}
