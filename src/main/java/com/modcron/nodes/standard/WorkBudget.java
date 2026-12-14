// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryLease;
import com.modcron.node.Overloaded;

/**
 * What building a large value takes of the server's working memory, counted as it is built: a
 * reservation is made first, and grows as the value turns out larger. A refusal by the server is
 * {@code Overloaded}, in the server's words; a budget made with a hint ends a refusal of a growth
 * with it, as the first reservation does.
 */
final class WorkBudget {
  /** Grows a reservation by at least this much at a time. */
  static final long STEP = Sizes.MIB;

  private final MemoryLease lease;
  private final String hint;
  private long used;
  private long reserved;

  WorkBudget(MemoryLease lease) {
    this(lease, null);
  }

  /** A budget whose refused growth says the server's words, then {@code hint} (what asks for less). */
  WorkBudget(MemoryLease lease, String hint) {
    this.lease = lease;
    this.hint = hint;
    this.reserved = lease.bytes();
  }

  /** Adds what more of the value is estimated to take. */
  void add(long bytes) throws Overloaded {
    used += bytes;
    if (used > reserved) {
      long more = Math.max(used - reserved, STEP);
      try {
        lease.grow(more);
      } catch (Overloaded refused) {
        throw WorkWait.hinted(refused, hint);
      }
      reserved += more;
    }
  }
}
