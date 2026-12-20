// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;

/**
 * A large block a script makes is asked of the node's working memory before it is made: one step of
 * an array's growth (the new block and the old one, both held while the copy runs) and the bytes of
 * an ArrayBuffer (and so of a typed array). Called by the two GraalJS classes this plugin carries
 * modified (see third-party/graaljs-patched): a single allocation the server cannot give would end
 * it with an OutOfMemoryError, which no check from outside the script can stop. A block the node's
 * working memory cannot give, even after one collection, ends the script with a RangeError in
 * words instead.
 *
 * <p>The bound is the node's working memory as the server gives it at that moment, so it follows
 * the server's memory: no fixed figure. Blocks below {@link #ASKED_FROM} are not asked for. A block
 * stays held in the node's working memory until the handler returns, whether the script keeps it or
 * not: what a script holds at once is what it may make, and a block it keeps is never uncounted. The
 * old copy of a growing array is given back as soon as the step is made.
 */
public final class LargeBlocks {
  private LargeBlocks() {}

  /** Blocks below this many bytes are not asked for. */
  public static final int ASKED_FROM = 1 << 20;

  /** The working memory of the script running on this thread; null outside a script's run. */
  static final ThreadLocal<NodeMemory> MEMORY = new ThreadLocal<>();

  /**
   * One step of an array's growth from {@code capacity} to {@code newCapacity} items of {@code
   * itemBytes} each: a lease to give back once the step is made, null when not asked, or the words
   * of a refusal.
   */
  public static Object askGrowth(int itemBytes, int capacity, long newCapacity) {
    long newBytes = newCapacity * itemBytes;
    if (newBytes < ASKED_FROM) {
      return null;
    }
    long need = newBytes + (long) capacity * itemBytes;
    return ask(
        newBytes,
        (long) capacity * itemBytes,
        "The array cannot grow to "
            + Sizes.count(newCapacity)
            + " items: that step needs "
            + Sizes.words(need)
            + " of working memory at once (the new copy and the old one)");
  }

  /** The bytes of an ArrayBuffer: a lease to give back once they are made, null, or the words of a refusal. */
  public static Object askBuffer(int length) {
    if (length < ASKED_FROM) {
      return null;
    }
    return ask(length, 0, "The script cannot make a typed array or ArrayBuffer of " + Sizes.words(length) + " at once");
  }

  /** What one ask holds: the block's lease, kept until the handler returns, and the old copy's. */
  record Held(MemoryLease block, MemoryLease copy) {}

  /** The leases of the blocks made in this thread's handler, given back when it returns. */
  static final ThreadLocal<java.util.List<MemoryLease>> HELD =
      ThreadLocal.withInitial(java.util.ArrayList::new);

  /**
   * The most one message's script may hold at once in big blocks (its node's {@code bigArraysMb}),
   * in bytes; unset outside a script's run.
   */
  static final ThreadLocal<Long> LIMIT = new ThreadLocal<>();

  /** What the blocks this thread's script holds take, in bytes. */
  static long held() {
    long n = 0;
    for (MemoryLease l : HELD.get()) {
      n += l.bytes();
    }
    return n;
  }

  private static Object ask(long block, long copy, String what) {
    NodeMemory memory = MEMORY.get();
    if (memory == null) {
      return null;
    }
    Long limit = LIMIT.get();
    if (limit != null) {
      long held = held();
      if (held + block > limit) {
        return what
            + ". This node's limit for big arrays and buffers is "
            + Sizes.words(limit)
            + (held > 0 ? ", and " + Sizes.words(held) + " of it is in use now" : "")
            + (held > 0 && pastWorkingMemory(memory, held + block)
                ? ". Raising '"
                    + JsFunction.BIG_ARRAYS_LABEL
                    + "' does not help here: the server's working memory ("
                    + Sizes.words(memory.share())
                    + ") is the limit now. "
                    + WHAT_TO_DO
                : ": raise '" + JsFunction.BIG_ARRAYS_LABEL + "' in the node if the script needs more.");
      }
    }
    try {
      return reserve(memory, block, copy);
    } catch (Overloaded first) {
      // one collection first: what the script let go of may make the room
      System.gc();
    }
    try {
      return reserve(memory, block, copy);
    } catch (Overloaded e) {
      String words = e.getMessage();
      return what
          + ", more than the server can give this script now. "
          + words
          + (words.endsWith(".") ? " " : ". ")
          + WHAT_TO_DO;
    }
  }

  /**
   * What the script's user can do once the server's working memory, not the node's limit, is what
   * refuses: blocks are held until the script returns, so raising the limit does not help past it.
   */
  static final String WHAT_TO_DO =
      "Big arrays and buffers are held until the script returns: make fewer or smaller ones in one"
          + " message, or give the server more memory.";

  /**
   * Whether holding this much at once would pass the server's working memory (0: not counted). With
   * something already held the server cannot give it (a block past the working memory alone is given
   * only when nothing else is held).
   */
  static boolean pastWorkingMemory(NodeMemory memory, long bytes) {
    long share = memory.share();
    return share > 0 && bytes > share;
  }

  private static Held reserve(NodeMemory memory, long block, long copy) throws Overloaded {
    MemoryLease b = memory.reserve(block);
    try {
      return new Held(b, copy > 0 ? memory.reserve(copy) : null);
    } catch (Overloaded e) {
      b.close();
      throw e;
    }
  }

  /**
   * Once the block is made: the old copy's lease is given back, the block's is held until the
   * handler returns ({@link #handlerReturned}).
   */
  public static void done(Object asked) {
    if (asked instanceof Held h) {
      if (h.copy() != null) {
        h.copy().close();
      }
      HELD.get().add(h.block());
    }
  }

  /** When the handler returns: gives back every block's lease it held. */
  static void handlerReturned() {
    java.util.List<MemoryLease> held = HELD.get();
    for (MemoryLease l : held) {
      l.close();
    }
    held.clear();
  }
}
