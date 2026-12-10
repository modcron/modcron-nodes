// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class LargeTextTest {
  static final com.sun.management.ThreadMXBean THREADS =
      (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();

  static long allocated() {
    return THREADS.getCurrentThreadAllocatedBytes();
  }

  /** Lines with a character beyond Latin-1, and a surrogate pair across every piece's end. */
  static String wideText(int chars) {
    StringBuilder b = new StringBuilder(chars);
    for (int k = 0; b.length() < chars; k++) b.append("line ").append(k).append(" \u20ac \uD83D\uDE00 text\n");
    return b.toString();
  }

  @Test
  void writesWhatGetBytesGivesWithoutACopyOfTheText() throws Exception {
    for (String s : new String[] {"", "abc", "é", wideText(LargeText.PIECE * 3 + 7), "x".repeat(LargeText.PIECE - 1) + "\uD83D\uDE00"}) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      LargeText.write(s, StandardCharsets.UTF_8, false, out);
      assertThat(out.toByteArray()).isEqualTo(s.getBytes(StandardCharsets.UTF_8));
      assertThat(LargeText.encodedLength(s, StandardCharsets.UTF_8, false)).isEqualTo(out.size());
      assertThat(LargeText.encode(s, StandardCharsets.UTF_8, false, out.size())).isEqualTo(out.toByteArray());
    }
    String big = wideText(4 << 20);
    long before = allocated();
    long n = LargeText.encodedLength(big, StandardCharsets.UTF_8, false);
    // the pieces only: nothing near the text's size
    assertThat(allocated() - before).isLessThan(256 * 1024);
    assertThat(n).isEqualTo(big.getBytes(StandardCharsets.UTF_8).length);
  }

  @Test
  void aLoneHalfOfAPairIsReplacedAsGetBytesDoesOrRefusedWhenStrict() throws Exception {
    String s = "a\uD83Db";
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    LargeText.write(s, StandardCharsets.UTF_8, false, out);
    assertThat(out.toByteArray()).isEqualTo(s.getBytes(StandardCharsets.UTF_8));
    assertThatThrownBy(() -> LargeText.write(s, StandardCharsets.UTF_8, true, new ByteArrayOutputStream()))
        .isInstanceOf(CharacterCodingException.class);
    assertThatThrownBy(() -> LargeText.write("€", StandardCharsets.ISO_8859_1, true, new ByteArrayOutputStream()))
        .isInstanceOf(CharacterCodingException.class);
  }

  @Test
  void buildsAWideTextWithItsPiecesAndTheTextOnly() throws Exception {
    String s = wideText(4 << 20);
    byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
    LargeText.Measure m = LargeText.measure(new InputStreamReader(new java.io.ByteArrayInputStream(utf8), StandardCharsets.UTF_8));
    assertThat(m).isEqualTo(new LargeText.Measure(s.length(), true));
    long before = allocated();
    String built = LargeText.build(new InputStreamReader(new java.io.ByteArrayInputStream(utf8), StandardCharsets.UTF_8), m);
    long used = allocated() - before;
    assertThat(built).isEqualTo(s);
    // allocated: the pieces, the text, and each piece first tried at one byte a character (a small
    // array dropped at once, so not part of the peak)
    assertThat(used).isLessThanOrEqualTo(m.building() + LargeText.held(s.length(), false) + 256 * 1024);
    assertThat(used).isGreaterThan(m.building());
  }

  @Test
  void buildsALatin1TextAtOneByteACharacter() throws Exception {
    String s = "caf\u00e9 ".repeat(1 << 20);
    LargeText.Measure m = LargeText.measure(new StringReader(s));
    assertThat(m.wide()).isFalse();
    long before = allocated();
    String built = LargeText.build(new StringReader(s), m);
    long used = allocated() - before;
    assertThat(built).isEqualTo(s);
    assertThat(used).isLessThanOrEqualTo(m.building() + 256 * 1024);
    assertThat(m.building()).isLessThan(2 * LargeText.held(s.length(), true));
  }

  /** A reader that gives a few characters at a time still makes few pieces, and the same text. */
  @Test
  void aReaderThatGivesLittleAtATimeBuildsTheSameText() throws Exception {
    String s = wideText(LargeText.BUILD_PIECE * 3 + 5);
    java.io.Reader trickle =
        new java.io.FilterReader(new StringReader(s)) {
          @Override
          public int read(char[] b, int off, int len) throws java.io.IOException {
            return super.read(b, off, Math.min(len, 7));
          }
        };
    LargeText.Measure m = LargeText.measure(new StringReader(s));
    assertThat(LargeText.build(trickle, m)).isEqualTo(s);
    assertThat(LargeText.build(new StringReader(""), LargeText.measure(new StringReader("")))).isEmpty();
  }

  @Test
  void aSourceThatChangedSinceItWasMeasuredIsRefused() throws Exception {
    LargeText.Measure m = LargeText.measure(new StringReader("abc"));
    assertThatThrownBy(() -> LargeText.build(new StringReader("abcd"), m)).isInstanceOf(LargeText.Changed.class);
    assertThatThrownBy(() -> LargeText.build(new StringReader("ab"), m)).isInstanceOf(LargeText.Changed.class);
    // measured Latin-1, read wide at the same length: the builder would widen, so refused
    assertThatThrownBy(() -> LargeText.build(new StringReader("a\u20acc"), m)).isInstanceOf(LargeText.Changed.class);
  }
}
