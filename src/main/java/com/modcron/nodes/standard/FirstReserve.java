// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;

/**
 * A lease whose first {@code grow} is the reservation itself. The server gives a reservation larger
 * than its share only while nothing is held, so a node that first held a few bytes and then grew
 * would be refused for memory held by itself. Reserving the first real amount at once lets that
 * rule apply. It waits for room ({@link WorkWait}). It is left open for the engine to give back
 * after the result is sent.
 */
final class FirstReserve implements MemoryLease {
  private final NodeMemory memory;
  private final String hint;
  private MemoryLease lease;

  FirstReserve(NodeMemory memory, String hint) {
    this.memory = memory;
    this.hint = hint;
  }

  @Override
  public long bytes() {
    return lease == null ? 0 : lease.bytes();
  }

  @Override
  public void grow(long more) throws Overloaded {
    if (more <= 0) return;
    if (lease == null) lease = WorkWait.reserve(memory, more, hint);
    else {
      try {
        lease.grow(more);
      } catch (Overloaded refused) {
        throw WorkWait.hinted(refused, hint);
      }
    }
  }

  @Override
  public Attachment attachment(String name, String contentType, byte[] bytes) {
    if (lease == null) {
      // nothing was reserved (an empty result): the lease only makes the attachment
      try {
        lease = memory.reserve(0);
      } catch (Overloaded e) {
        throw new IllegalStateException(e);
      }
    }
    return lease.attachment(name, contentType, bytes);
  }

  @Override
  public void close() {
    if (lease != null) lease.close();
  }
}
