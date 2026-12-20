// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * What LargeBlocks holds of the node's working memory, step by step: a made block's lease is held
 * until the handler returns, a growing array's old copy is given back once the step is made, and
 * the handler's return gives back every block's lease.
 */
class LargeBlocksHeldTest {
  /** The bytes this working memory has given and not had back. */
  long open;

  final NodeMemory memory =
      new NodeMemory() {
        @Override
        public MemoryLease reserve(long n) {
          return reserve(n, Duration.ZERO);
        }

        @Override
        public MemoryLease reserve(long n, Duration wait) {
          open += n;
          return new MemoryLease() {
            long bytes = n;

            @Override
            public long bytes() {
              return bytes;
            }

            @Override
            public void grow(long more) throws Overloaded {
              bytes += more;
              open += more;
            }

            @Override
            public com.modcron.node.Attachment attachment(String name, String type, byte[] content) {
              throw new UnsupportedOperationException();
            }

            @Override
            public void close() {
              open -= bytes;
              bytes = 0;
            }
          };
        }
      };

  @AfterEach
  void clear() {
    LargeBlocks.handlerReturned();
    LargeBlocks.MEMORY.remove();
  }

  @Test
  void aMadeBlockIsHeldUntilTheHandlerReturns() {
    LargeBlocks.MEMORY.set(memory);
    LargeBlocks.done(LargeBlocks.askBuffer(3 << 20));
    assertThat(open).isEqualTo(3L << 20);
    assertThat(LargeBlocks.held()).isEqualTo(3L << 20);
    LargeBlocks.handlerReturned();
    assertThat(open).isZero();
    assertThat(LargeBlocks.held()).isZero();
  }

  @Test
  void aGrowthStepHoldsTheNewBlockAndGivesBackTheOldCopy() {
    LargeBlocks.MEMORY.set(memory);
    // 1 MB of doubles grows to 2 MB: 3 MB asked while it copies, 2 MB held after
    Object asked = LargeBlocks.askGrowth(8, 131072, 262144);
    assertThat(open).isEqualTo(3L << 20);
    LargeBlocks.done(asked);
    assertThat(open).isEqualTo(2L << 20);
    assertThat(LargeBlocks.held()).isEqualTo(2L << 20);
    LargeBlocks.handlerReturned();
    assertThat(open).isZero();
  }
}
