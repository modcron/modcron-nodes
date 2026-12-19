// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryEstimate;
import com.modcron.node.Overloaded;
import java.util.Arrays;

/**
 * Text written as UTF-8 bytes into an array counted in working memory as it grows: a document
 * written out as an attachment is made in counted room, never as an uncounted string first. When
 * the array grows, the new one is counted beside the old while it is copied, and at the end a
 * shorter copy beside the array; what is counted is the most held at once. Written as an
 * attachment from the lease ({@code MemoryLease.attachment}), the bytes are not copied again. A
 * refused growth is {@code Overloaded} in the server's words and the budget's hint.
 */
final class CountedBytes implements Appendable, org.snakeyaml.engine.v2.api.StreamDataWriter {
  private static final int FIRST = 64 * 1024;

  private final WorkBudget budget;
  private byte[] buf = new byte[0];
  private int size;
  private char high; // a high surrogate waiting for its low half
  private long counted; // what the budget has been asked for: the most held at once so far

  CountedBytes(WorkBudget budget) {
    this.budget = budget;
  }

  /** The bytes written so far. */
  int length() {
    return size;
  }

  @Override
  public CountedBytes append(CharSequence s) {
    return append(s, 0, s.length());
  }

  @Override
  public CountedBytes append(CharSequence s, int start, int end) {
    for (int i = start; i < end; i++) append(s.charAt(i));
    return this;
  }

  @Override
  public CountedBytes append(char c) {
    if (high != 0) {
      char h = high;
      high = 0;
      if (Character.isLowSurrogate(c)) {
        int cp = Character.toCodePoint(h, c);
        room(4);
        buf[size++] = (byte) (0xF0 | (cp >> 18));
        buf[size++] = (byte) (0x80 | ((cp >> 12) & 0x3F));
        buf[size++] = (byte) (0x80 | ((cp >> 6) & 0x3F));
        buf[size++] = (byte) (0x80 | (cp & 0x3F));
        return this;
      }
      append('?'); // a lone high surrogate, as String.getBytes writes it
    }
    if (c < 0x80) {
      room(1);
      buf[size++] = (byte) c;
    } else if (c < 0x800) {
      room(2);
      buf[size++] = (byte) (0xC0 | (c >> 6));
      buf[size++] = (byte) (0x80 | (c & 0x3F));
    } else if (Character.isHighSurrogate(c)) {
      high = c;
    } else if (Character.isLowSurrogate(c)) {
      room(1);
      buf[size++] = '?'; // a lone low surrogate
    } else {
      room(3);
      buf[size++] = (byte) (0xE0 | (c >> 12));
      buf[size++] = (byte) (0x80 | ((c >> 6) & 0x3F));
      buf[size++] = (byte) (0x80 | (c & 0x3F));
    }
    return this;
  }

  @Override
  public void write(String s) {
    append(s);
  }

  @Override
  public void write(String s, int off, int len) {
    append(s, off, off + len);
  }

  /**
   * The bytes, exactly as long as what was written: the array itself when it is full, else a
   * shorter copy (counted).
   */
  byte[] bytes() {
    if (high != 0) {
      high = 0;
      append('?');
    }
    if (size == buf.length) return buf;
    hold(MemoryEstimate.bytes(buf.length) + MemoryEstimate.bytes(size));
    byte[] out = Arrays.copyOf(buf, size);
    buf = out;
    return out;
  }

  /**
   * Makes sure the budget covers {@code bytes} held at once (the array, and its copy while it is
   * made); an array let go is not counted again.
   */
  private void hold(long bytes) throws Overloaded {
    if (bytes > counted) {
      budget.add(bytes - counted);
      counted = bytes;
    }
  }

  private void room(int more) throws Overloaded {
    if (size + more <= buf.length) return;
    long want = Math.max((long) size + more, buf.length == 0 ? FIRST : 2L * buf.length);
    if (want > Integer.MAX_VALUE - 8) want = Integer.MAX_VALUE - 8;
    hold(MemoryEstimate.bytes(buf.length) + MemoryEstimate.bytes(want));
    buf = Arrays.copyOf(buf, (int) want);
  }
}
