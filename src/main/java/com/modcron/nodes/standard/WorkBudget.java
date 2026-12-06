// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryLease;
import com.modcron.node.Overloaded;

/**
 * What building a large value takes of the server's working memory, counted as it is built: a
 * reservation is made first, and grows as the value turns out larger. A refusal by the server is
 * {@code Overloaded}, in the server's words.
 */
final class WorkBudget {
  /** Grows a reservation by at least this much at a time. */
  static final long STEP = Sizes.MIB;

  private final MemoryLease lease;
  private long used;
  private long reserved;

  WorkBudget(MemoryLease lease) {
    this.lease = lease;
    this.reserved = lease.bytes();
  }

  /** Adds what more of the value is estimated to take. */
  void add(long bytes) throws Overloaded {
    used += bytes;
    if (used > reserved) {
      long more = Math.max(used - reserved, STEP);
      lease.grow(more);
      reserved += more;
    }
  }
}
