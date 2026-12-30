// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.lang.reflect.Constructor;
import java.time.Duration;

/**
 * Asking for a large amount of working memory by waiting for it. Two large pages arriving together
 * on a small server would both be refused by the immediate form; here one is given the memory and
 * the other waits until the first gives it back.
 *
 * <p>The engine ends the wait at the node's own time limit for a message; a reset ends it at once,
 * a stop or deploy at the latest when the stop wait ends ({@code WaitCancelled}, which propagates,
 * is not caught here). {@link #WAIT} is the longest a node asks for when its time limit is longer
 * (the default limit is ten minutes), so a message without memory is refused well before the limit.
 *
 * <p>Small reservations (a few KiB, such as the room for a result's own envelope, or none at all)
 * stay immediate: they are given whenever anything is, and waiting for them would only hide a
 * server that is truly full.
 */
final class WorkWait {
  /** For a node's help: what a large page, file or document may meet. */
  static final String PARAGRAPH =
      "A large page, file or document may wait for working memory while other nodes hold it, up"
          + " to 30 seconds or the node's time limit if that is shorter; then it goes to the error"
          + " output in words.";

  /** The same, to follow a sentence in a description that is one run of text. */
  static final String HELP = " " + PARAGRAPH;

  /** The longest wait asked for; the engine shortens it to the node's time limit. */
  static final Duration WAIT = Duration.ofSeconds(30); // keep in step with HELP

  /** What is asked for now; a test shortens it. */
  static volatile Duration asked = WAIT;

  /**
   * The refusal's constructor that takes the "never" flag (Node API 0.21 and later), looked up
   * once; null where this server has none, and a copy then says only what it can.
   */
  private static final Constructor<Overloaded> WITH_FLAG = withFlag();

  private static Constructor<Overloaded> withFlag() {
    try {
      return Overloaded.class.getConstructor(
          String.class, String.class, String.class, boolean.class);
    } catch (NoSuchMethodException | SecurityException e) {
      return null;
    }
  }

  private WorkWait() {}

  /**
   * A refusal with {@code words} that is "never" when {@code e} is, so a door that is told of it
   * still answers that the message can never be taken.
   */
  private static Overloaded copy(Overloaded e, String words) {
    if (WITH_FLAG != null) {
      try {
        return WITH_FLAG.newInstance(words, words, "", Refusal.says(e));
      } catch (ReflectiveOperationException | RuntimeException failed) {
        // as on a server without the flag
      }
    }
    return new Overloaded(words);
  }

  /**
   * Reserves, waiting for room.
   *
   * @param hint what the person can do about it, for the node's own setting ("A lower Largest HTML
   *     asks for less."); added after the server's words when the wait ran out
   * @throws Overloaded in the server's words, then how long it waited and the hint
   */
  static MemoryLease reserve(NodeMemory memory, long bytes, String hint) throws Overloaded {
    long began = System.nanoTime();
    try {
      return memory.reserve(bytes, asked);
    } catch (Overloaded e) {
      throw said(e, began, hint);
    }
  }

  /** Reserves without waiting, with the same words as {@link #reserve}. */
  static MemoryLease now(NodeMemory memory, long bytes, String hint) throws Overloaded {
    long began = System.nanoTime();
    try {
      return memory.reserve(bytes);
    } catch (Overloaded e) {
      throw said(e, began, hint);
    }
  }

  /** The server's words for a refusal with the hint after them (a lease that grows). */
  static Overloaded hinted(Overloaded e, String hint) {
    if (hint == null || hint.isBlank()) return e;
    String words = e.getMessage() == null ? "" : e.getMessage();
    return copy(e, words + ' ' + hint);
  }

  /** What is left of a wait that began then. */
  static Duration left(long began) {
    Duration left = asked.minusNanos(System.nanoTime() - began);
    return left.isNegative() ? Duration.ZERO : left;
  }

  /** The server's words for a refusal, then how long was waited since {@code began} and the hint. */
  static Overloaded said(Overloaded e, long began, String hint) {
    long seconds = Duration.ofNanos(System.nanoTime() - began).toSeconds();
    if (seconds < 1 && (hint == null || hint.isBlank())) return e; // nothing to add
    StringBuilder words = new StringBuilder(e.getMessage() == null ? "" : e.getMessage());
    if (seconds >= 1) {
      words
          .append(" It waited ")
          .append(seconds)
          .append(seconds == 1 ? " second" : " seconds")
          .append(" for room.");
    }
    if (hint != null && !hint.isBlank()) words.append(' ').append(hint);
    return copy(e, words.toString());
  }
}
