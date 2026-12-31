// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import com.modcron.node.WaitCancelled;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * A large block a script makes is asked of the node's working memory before it is made: one step of
 * an array's growth (the new block and the old one, both held while the copy runs) and the bytes of
 * an ArrayBuffer (and so of a typed array, and of one made larger by transfer). Called from the
 * GraalJS classes this plugin carries modified (see third-party/graaljs-patched): a single
 * allocation the server cannot give would end it with an OutOfMemoryError, which no check from
 * outside the script can stop. The ask waits a
 * little for room ({@link #waitFor}): the server then reads the heap after a collection of its own
 * before it says no, so what another script has just let go of counts as free. A block the node's
 * working memory cannot give within that wait ends the script with a RangeError in words instead;
 * one the server can never give is refused at once, in words that say so.
 *
 * <p>The bound is the node's working memory as the server gives it at that moment, so it follows
 * the server's memory: no fixed figure. Blocks below {@link #ASKED_FROM} are not asked for. A block
 * stays held in the node's working memory until the handler returns, whether the script keeps it or
 * not: what a script holds at once is what it may make, and a block it keeps is never uncounted. The
 * old copy of a growing array stays counted too, until the handler returns ({@link #LEASE}). Each
 * block is asked for at what it takes of the heap ({@link G1Footprint}: whole regions for a large
 * one under G1).
 */
public final class LargeBlocks {
  private LargeBlocks() {}

  /**
   * Blocks below this many bytes are not asked for: 1 MB, or less under G1, where a block of half
   * a region or more (its header included) is humongous. A humongous block goes straight into regions
   * of its own, outside the young generation, so no young collection comes while a script makes many
   * of them, and the memory watch, which reads the heap after the latest collection, does not see the
   * heap fill: each one is asked for and counted against the node's limit. Smaller blocks are
   * made in the young generation, whose collections the watch sees. The region is read from this
   * JVM ({@link G1Footprint#REGION}); other collectors keep 1 MB.
   */
  public static final int ASKED_FROM = askedFrom(G1Footprint.REGION);

  /**
   * The size from which blocks are asked for: {@link #ASKED_FROM}; production never changes it. A
   * test seam, for a test that leaves blocks of under 1 MB to the memory watch alone; no test sets
   * it now.
   */
  static int askedFrom = ASKED_FROM;

  /** {@link #ASKED_FROM} with G1 regions of {@code region} bytes (0: not G1). */
  static int askedFrom(long region) {
    int mib = 1 << 20;
    if (region <= 0) {
      return mib;
    }
    return (int) Math.max(1, Math.min(mib, G1Footprint.humongousFrom(region)));
  }

  /** The working memory of the script running on this thread; null outside a script's run. */
  static final ThreadLocal<NodeMemory> MEMORY = new ThreadLocal<>();

  /**
   * One step of an array's growth from {@code capacity} to {@code newCapacity} items of {@code
   * itemBytes} each: a lease to give back once the step is made, null when not asked, or the words
   * of a refusal.
   */
  public static Object askGrowth(int itemBytes, int capacity, long newCapacity) {
    long newBytes = newCapacity * itemBytes;
    if (newBytes < askedFrom) {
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
    if (length < askedFrom) {
      return null;
    }
    return ask(length, 0, "The script cannot make a typed array or ArrayBuffer of " + Sizes.words(length) + " at once");
  }

  /** What one granted ask made: the block's bytes, counted against the node's limit once it is made. */
  record Held(long block) {}

  /**
   * An ask's wait ends this long before the script's time limit. A script ended inside a wait of
   * the server's (a call out of the script) leaves only when the wait returns, and its end waits
   * for that (on a thread of its own, so other scripts' time limits are not late). Ending the wait
   * first leaves the time limit a script that is running its own code again, so it ends on time.
   */
  static final long WAIT_MARGIN_NANOS = TimeUnit.MILLISECONDS.toNanos(50);

  /**
   * When the running script's time limit ends (System.nanoTime) if the server never holds it up in
   * line; unset outside a script's run.
   */
  static final ThreadLocal<Long> DEADLINE = new ThreadLocal<>();

  /**
   * The time the server holds the running script up in line ({@link TimeHeldUp}), which moves
   * {@link #DEADLINE} as it moves the time limit; unset outside a script's run or without the call.
   */
  static final ThreadLocal<java.util.function.Supplier<Duration>> HELD_UP = new ThreadLocal<>();

  /** The wait's cancel by the server (a stop, reset or deploy) during this thread's ask, else null. */
  static final ThreadLocal<WaitCancelled> CANCELLED = new ThreadLocal<>();

  /**
   * How long an ask made now may wait: as long as a node's ask for the working memory of a message
   * ({@link WorkWait#asked}), and never past {@link #WAIT_MARGIN_NANOS} before the script's time
   * limit; zero: it does not wait. {@code now} is read before the time held up, as the time limit
   * reads them.
   */
  static Duration waitFor(long now) {
    Duration most = WorkWait.asked;
    Long deadline = DEADLINE.get();
    if (deadline == null) {
      return most;
    }
    long left = deadline + JsFunction.heldUpNanos(HELD_UP.get()) - WAIT_MARGIN_NANOS - now;
    if (left <= 0) {
      return Duration.ZERO;
    }
    return left < most.toNanos() ? Duration.ofNanos(left) : most;
  }

  /**
   * The one lease of this thread's handler call: grown by every block and growth step (the old copy
   * too), given back when the handler returns. One lease, so the server judges what the script holds
   * as one reservation: past the working memory it is given alone when nothing else is held, and
   * the script's own blocks are never what makes it "not alone".
   */
  static final ThreadLocal<MemoryLease> LEASE = new ThreadLocal<>();

  /** The bytes of the blocks made in this thread's handler call (not the copies): the node's limit counts these. */
  static final ThreadLocal<long[]> BLOCKS = ThreadLocal.withInitial(() -> new long[1]);

  /**
   * The most one message's script may hold at once in big blocks (its node's {@code bigArraysMb}),
   * in bytes; unset outside a script's run.
   */
  static final ThreadLocal<Long> LIMIT = new ThreadLocal<>();

  /** What the blocks this thread's script holds take, in bytes. */
  static long held() {
    return BLOCKS.get()[0];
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
            + ": raise '"
            + JsFunction.BIG_ARRAYS_LABEL
            + "' in the node if the script needs more.";
      }
    }
    long bytes = G1Footprint.of(block) + G1Footprint.of(copy);
    try {
      take(memory, bytes, waitFor(System.nanoTime()));
      return new Held(block);
    } catch (WaitCancelled e) {
      // the node is being stopped or reset: not the script's to catch (JsFunction passes it on)
      CANCELLED.set(e);
      throw e;
    } catch (Overloaded e) {
      String words = e.getMessage();
      return what
          + (Refusal.never(e, bytes)
              ? ", more than the server can ever give this script. "
              : ", more than the server can give this script now. ")
          + words
          + (words.endsWith(".") ? " " : ". ")
          + WHAT_TO_DO;
    }
  }

  /**
   * Grows this handler call's lease by {@code bytes}, making it on the first ask; waits for room up
   * to {@code wait} (zero: not at all).
   */
  private static void take(NodeMemory memory, long bytes, Duration wait) throws Overloaded {
    MemoryLease lease = LEASE.get();
    boolean waits = !wait.isZero();
    if (lease == null) {
      LEASE.set(waits ? memory.reserve(bytes, wait) : memory.reserve(bytes));
    } else if (waits) {
      lease.grow(bytes, wait);
    } else {
      lease.grow(bytes);
    }
  }

  /** What the script's user can do when the server refuses: its blocks are held until it returns. */
  static final String WHAT_TO_DO =
      "Big arrays and buffers are held until the script returns: make fewer or smaller ones in one"
          + " message, or give the server more memory.";

  /**
   * Once the block is made: its bytes count against the node's limit; what it took stays in the
   * handler call's lease until the handler returns ({@link #handlerReturned}).
   */
  public static void done(Object asked) {
    if (asked instanceof Held h) {
      BLOCKS.get()[0] += h.block();
    }
  }

  /**
   * When the handler returns: gives back its lease, every block and copy at once. Only once nothing
   * the script did is still reachable (a failure of the script keeps its blocks; JsFunction drops
   * it first), else the server may give the room again while the blocks still take it.
   */
  static void handlerReturned() {
    MemoryLease lease = LEASE.get();
    if (lease != null) {
      lease.close();
      LEASE.remove();
    }
    BLOCKS.get()[0] = 0;
    CANCELLED.remove();
  }
}
