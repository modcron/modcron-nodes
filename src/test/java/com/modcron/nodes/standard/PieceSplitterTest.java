// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * Cutting a stream into pieces: a delimiter split across reads is found as one, CRLF lines come out
 * as LF lines, empty pieces are kept, and UTF-16 line ends are matched on whole characters.
 */
class PieceSplitterTest {
  /** Gives at most a few bytes a read, as a network or a pipe may. */
  static InputStream trickle(byte[] b, long seed) {
    Random r = new Random(seed);
    return new ByteArrayInputStream(b) {
      @Override
      public synchronized int read(byte[] to, int off, int len) {
        return super.read(to, off, Math.min(len, 1 + r.nextInt(3)));
      }
    };
  }

  static List<String> pieces(InputStream in, byte[] delimiter, int unit, boolean cr, int largest)
      throws Exception {
    PieceSplitter s = new PieceSplitter(in, delimiter, unit, cr, largest);
    List<String> out = new ArrayList<>();
    while (s.next()) out.add(HexFormat.of().formatHex(Arrays.copyOf(s.bytes(), s.length())));
    return out;
  }

  static List<String> hex(String... texts) {
    return Arrays.stream(texts)
        .map(t -> HexFormat.of().formatHex(t.getBytes(StandardCharsets.UTF_8)))
        .toList();
  }

  static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  @Test
  void linesEndingInLfOrCrlfGiveTheSamePiecesAndEmptyLinesAreKept() throws Exception {
    for (long seed = 0; seed < 20; seed++) {
      assertThat(pieces(trickle(utf8("a\r\nbb\n\r\n\nccc"), seed), utf8("\n"), 1, true, 100))
          .isEqualTo(hex("a", "bb", "", "", "ccc"));
    }
    // a stream ending with the delimiter has no empty piece after it; an empty stream has none
    assertThat(pieces(trickle(utf8("x\n"), 1), utf8("\n"), 1, true, 100)).isEqualTo(hex("x"));
    assertThat(pieces(trickle(new byte[0], 1), utf8("\n"), 1, true, 100)).isEmpty();
    assertThat(pieces(trickle(utf8("\n"), 1), utf8("\n"), 1, true, 100)).isEqualTo(hex(""));
  }

  @Test
  void aCrInsideALineStaysAndOnlyOneBeforeTheLfIsLeftOut() throws Exception {
    assertThat(pieces(trickle(utf8("a\rb\r\r\n"), 3), utf8("\n"), 1, true, 100))
        .isEqualTo(hex("a\rb\r"));
    assertThat(pieces(trickle(utf8("a\r\n"), 3), utf8("\n"), 1, false, 100))
        .isEqualTo(hex("a\r"));
  }

  @Test
  void aDelimiterOfSeveralBytesIsFoundWhereverTheReadsCutIt() throws Exception {
    Random r = new Random(42);
    for (int round = 0; round < 200; round++) {
      // pieces made of the delimiter's own bytes, so false starts are many
      StringBuilder sb = new StringBuilder();
      List<String> want = new ArrayList<>();
      int n = r.nextInt(6);
      for (int i = 0; i < n; i++) {
        StringBuilder p = new StringBuilder();
        for (int k = r.nextInt(6); k > 0; k--) p.append("|-x".charAt(r.nextInt(3)));
        // a piece may not end in "|" or contain "||-" (it would hold the delimiter)
        String piece = p.toString().replace("||-", "x");
        while (piece.endsWith("||") || piece.endsWith("|")) piece = piece.substring(0, piece.length() - 1);
        if (piece.contains("||-")) continue;
        want.add(piece);
        sb.append(piece).append("||-");
      }
      List<String> got = pieces(trickle(utf8(sb.toString()), round), utf8("||-"), 1, false, 100);
      assertThat(got).as(sb.toString()).isEqualTo(hex(want.toArray(String[]::new)));
    }
  }

  @Test
  void aHexDelimiterSplitsBinary() throws Exception {
    byte[] b = {1, 2, 0x1e, 3, 0x1e, 0x1e, 4};
    List<String> got = pieces(trickle(b, 7), new byte[] {0x1e}, 1, false, 100);
    assertThat(got).containsExactly("0102", "03", "", "04");
  }

  @Test
  void utf16LineEndsAreMatchedOnWholeCharactersOnly() throws Exception {
    // U+0A0A is the bytes 0a 0a in UTF-16: a byte-wise split on LF would cut it, a unit-wise one not
    String text = "\u0a0a\u0a0a\nzw\u00f6\r\n";
    byte[] be = text.getBytes(StandardCharsets.UTF_16BE);
    List<String> got = pieces(trickle(be, 5), "\n".getBytes(StandardCharsets.UTF_16BE), 2, true, 100);
    assertThat(got)
        .containsExactly(
            HexFormat.of().formatHex("\u0a0a\u0a0a".getBytes(StandardCharsets.UTF_16BE)),
            HexFormat.of().formatHex("zw\u00f6".getBytes(StandardCharsets.UTF_16BE)));
    byte[] le = text.getBytes(StandardCharsets.UTF_16LE);
    got = pieces(trickle(le, 5), "\n".getBytes(StandardCharsets.UTF_16LE), 2, true, 100);
    assertThat(got).hasSize(2);
    assertThat(new String(HexFormat.of().parseHex(got.get(1)), StandardCharsets.UTF_16LE)).isEqualTo("zw\u00f6");
  }

  @Test
  void aPieceUpToTheLargestPassesAndOneByteMoreIsRefused() throws Exception {
    assertThat(pieces(trickle(utf8("12345\r\nab"), 1), utf8("\n"), 1, true, 5)).isEqualTo(hex("12345", "ab"));
    assertThat(pieces(trickle(utf8("12345"), 1), utf8("\n"), 1, true, 5)).isEqualTo(hex("12345"));
    PieceSplitter s = new PieceSplitter(trickle(utf8("ok\n123456\nlater"), 1), utf8("\n"), 1, true, 5);
    assertThat(s.next()).isTrue();
    assertThatThrownBy(s::next).isInstanceOf(PieceSplitter.TooLong.class);
    assertThat(s.start()).isEqualTo(3);
    PieceSplitter last = new PieceSplitter(trickle(utf8("123456"), 1), utf8("\n"), 1, true, 5);
    assertThatThrownBy(last::next).isInstanceOf(PieceSplitter.TooLong.class);
  }

  @Test
  void aStreamWithNoDelimiterIsRefusedOnceItPassesTheLargestHoldingNoMoreThanThat() throws Exception {
    // an endless stream of x: refused after the largest, not read to the end
    InputStream endless =
        new InputStream() {
          long n;

          @Override
          public int read() {
            n++;
            return 'x';
          }

          @Override
          public int read(byte[] b, int off, int len) {
            Arrays.fill(b, off, off + len, (byte) 'x');
            n += len;
            return len;
          }
        };
    PieceSplitter s = new PieceSplitter(endless, utf8("\n"), 1, true, 1 << 20);
    assertThatThrownBy(s::next).isInstanceOf(PieceSplitter.TooLong.class);
    assertThat(s.consumed()).isLessThan((1 << 20) + 128 * 1024);
  }
}
