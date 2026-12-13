// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.Overloaded;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * An unpacked entry is counted again after its attachment is made, as long as the server's working
 * memory can hold it; an entry larger than that can only ever be given alone, so it is not asked
 * for again (it would only be refused, and counted as a refusal).
 */
class UnpackingCountTest {
  /** A lease that records what it is asked to grow by once an attachment has been made from it. */
  static final class Recording implements MemoryLease {
    final long share;
    final List<Long> grownAfterAttachment = new ArrayList<>();
    boolean attached;
    long held;

    Recording(long share) {
      this.share = share;
    }

    @Override
    public long bytes() {
      return held;
    }

    @Override
    public void grow(long more) throws Overloaded {
      if (held + more > share) throw new Overloaded("no room");
      if (attached) grownAfterAttachment.add(more);
      held += more;
    }

    @Override
    public Attachment attachment(String name, String contentType, byte[] bytes) {
      held -= Math.min(held, bytes.length);
      attached = true;
      return (Attachment)
          java.lang.reflect.Proxy.newProxyInstance(
              getClass().getClassLoader(),
              new Class<?>[] {Attachment.class},
              (proxy, method, args) -> {
                if (method.getName().equals("size")) return (long) bytes.length;
                if (method.getName().equals("name")) return name;
                if (method.getReturnType() == boolean.class) return true;
                return null;
              });
    }

    @Override
    public void close() {
      held = 0;
    }
  }

  /** Unpacks one entry of that size into a lease with room for everything, given this share. */
  static Recording unpack(long entryBytes, long share) throws Exception {
    Recording lease = new Recording(Long.MAX_VALUE);
    lease.grow(entryBytes); // the first, whole reservation (Zip's FirstReserve)
    Unpacking.unzip(
        ZipArchives.zip("big.bin", ZipArchives.plain(entryBytes)),
        null,
        Long.MAX_VALUE >> 1,
        lease,
        share,
        e -> {});
    return lease;
  }

  @Test
  void anEntryLargerThanTheShareIsNotAskedForAgainAfterItsAttachment() throws Exception {
    Recording lease = unpack(6 * Sizes.MIB, 4 * Sizes.MIB);
    assertThat(lease.attached).isTrue();
    assertThat(lease.grownAfterAttachment).isEmpty();
  }

  @Test
  void anEntryTheShareCanHoldIsCountedAgainAfterItsAttachment() throws Exception {
    Recording lease = unpack(Sizes.MIB, 16 * Sizes.MIB);
    assertThat(lease.grownAfterAttachment).containsExactly(Sizes.MIB);
  }

  @Test
  void withNoShareEveryEntryIsCounted() throws Exception {
    Recording lease = unpack(Sizes.MIB, 0);
    assertThat(lease.grownAfterAttachment).containsExactly(Sizes.MIB);
  }
}
