// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.WaitCancelled;

/**
 * The text a regular expression is matched against, with a deadline. Java's {@code Pattern} cannot
 * be interrupted, and a pattern that backtracks without end would hold its thread for as long as
 * it likes; but it reads the text one character at a time through {@link #charAt}, so every so
 * many reads this checks the clock and throws {@link OutOfTime} when the deadline has passed. It
 * also throws {@link WaitCancelled} when the thread is interrupted (a stop, a reset or a deploy).
 */
final class DeadlineText implements CharSequence {
  /** Thrown from inside the match when the time limit has passed. No stack: it is expected. */
  static final class OutOfTime extends RuntimeException {
    OutOfTime() {
      super("out of time", null, false, false);
    }
  }

  /** The clock is read once in this many reads of a character (a power of two). */
  private static final int CHECK_EVERY = 1024;

  private final String text;
  private final long deadlineNanos;
  private int reads;

  /**
   * @param text the text to match
   * @param limitMillis how long the whole message may take, counted from now in running time (not
   *     the engine's clock, which a test may hold still: this limit is about real time)
   */
  DeadlineText(String text, long limitMillis) {
    this.text = text;
    this.deadlineNanos = System.nanoTime() + limitMillis * 1_000_000L;
  }

  @Override
  public char charAt(int index) {
    if ((++reads & (CHECK_EVERY - 1)) == 0) check();
    return text.charAt(index);
  }

  private void check() {
    if (Thread.currentThread().isInterrupted())
      throw new WaitCancelled("The node was stopped while a regular expression was being matched");
    if (System.nanoTime() - deadlineNanos > 0) throw new OutOfTime();
  }

  @Override
  public int length() {
    return text.length();
  }

  /** A plain copy: it is the result's own, and is never matched again. */
  @Override
  public CharSequence subSequence(int start, int end) {
    return text.substring(start, end);
  }

  @Override
  public String toString() {
    return text;
  }
}
