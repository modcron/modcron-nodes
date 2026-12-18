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
 * the server's memory: no fixed figure. Blocks below {@link #ASKED_FROM} are not asked for. What is
 * asked is given back as soon as the block is made: a script that keeps many blocks is left to the
 * memory check.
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
        need,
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
    return ask(length, "The script cannot make a typed array or ArrayBuffer of " + Sizes.words(length) + " at once");
  }

  private static Object ask(long need, String what) {
    NodeMemory memory = MEMORY.get();
    if (memory == null) {
      return null;
    }
    try {
      return memory.reserve(need);
    } catch (Overloaded first) {
      // one collection first: what the script let go of may make the room
      System.gc();
    }
    try {
      return memory.reserve(need);
    } catch (Overloaded e) {
      return what + ", more than the server can give this script now. " + e.getMessage();
    }
  }

  /** Gives back what {@link #askGrowth} or {@link #askBuffer} asked for. */
  public static void done(Object asked) {
    if (asked instanceof MemoryLease lease) {
      lease.close();
    }
  }
}
