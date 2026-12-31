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
 * What LargeBlocks holds of the node's working memory, step by step: one lease for the whole
 * handler call, grown by each block and each growth step (the old copy too), held until the
 * handler returns, so the server judges what the script holds as one reservation: its own blocks
 * never make it "not alone".
 */
class LargeBlocksHeldTest {
  /** The bytes this working memory has given and not had back. */
  long open;

  /** How many leases it has made. */
  int leases;

  final NodeMemory memory =
      new NodeMemory() {
        @Override
        public MemoryLease reserve(long n) {
          return reserve(n, Duration.ZERO);
        }

        @Override
        public MemoryLease reserve(long n, Duration wait) {
          open += n;
          leases++;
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

  /**
   * Every block G1 makes humongous is asked for: from half a region less the header when that is
   * below 1 MB (regions of 1 MB: a heap below 4 GB), else from 1 MB, and from 1 MB without G1.
   */
  @Test
  void blocksAreAskedForFromHalfARegionUnderG1AndFrom1MibOtherwise() {
    long mib = 1L << 20;
    assertThat(LargeBlocks.askedFrom(0)).isEqualTo(mib);
    assertThat(LargeBlocks.askedFrom(mib)).isEqualTo(mib / 2 - G1Footprint.HEADER);
    assertThat(LargeBlocks.askedFrom(2 * mib)).isEqualTo(mib - G1Footprint.HEADER);
    assertThat(LargeBlocks.askedFrom(4 * mib)).isEqualTo(mib);
    assertThat(LargeBlocks.askedFrom(32 * mib)).isEqualTo(mib);
    assertThat(LargeBlocks.ASKED_FROM).isEqualTo(LargeBlocks.askedFrom(G1Footprint.REGION));
  }

  /** A buffer of {@link LargeBlocks#ASKED_FROM} bytes is asked for and counted; one byte less is not. */
  @Test
  void aBufferOfTheAskedSizeIsAskedForAndOneByteLessIsNot() {
    LargeBlocks.MEMORY.set(memory);
    assertThat(LargeBlocks.askBuffer(LargeBlocks.ASKED_FROM - 1)).isNull();
    assertThat(leases).isZero();
    LargeBlocks.done(LargeBlocks.askBuffer(LargeBlocks.ASKED_FROM));
    assertThat(open).isEqualTo(G1Footprint.of(LargeBlocks.ASKED_FROM));
    assertThat(LargeBlocks.held()).isEqualTo(LargeBlocks.ASKED_FROM);
  }

  /**
   * An array's growth step to a new block of exactly {@link LargeBlocks#ASKED_FROM} bytes is asked
   * for, the new block counted and the old copy in the lease; one byte less is not asked for, one
   * byte more is (items of one byte, so the step can sit on each byte).
   */
  @Test
  void aGrowthStepIsAskedForFromTheAskedSizeExactly() {
    LargeBlocks.MEMORY.set(memory);
    int at = LargeBlocks.ASKED_FROM;
    int old = at / 2;
    assertThat(LargeBlocks.askGrowth(1, old, at - 1)).as("one byte below").isNull();
    assertThat(leases).isZero();
    LargeBlocks.done(LargeBlocks.askGrowth(1, old, at));
    assertThat(leases).as("exactly at the asked size").isEqualTo(1);
    assertThat(open).isEqualTo(G1Footprint.of(at) + G1Footprint.of(old));
    assertThat(LargeBlocks.held()).isEqualTo(at);
    LargeBlocks.done(LargeBlocks.askGrowth(1, at, at + 1));
    assertThat(LargeBlocks.held()).as("one byte above").isEqualTo(2L * at + 1);
  }

  /** At the node's limit the blocks of half a region count as the larger ones do: past it, refused in words. */
  @Test
  void blocksOfTheAskedSizeCountAgainstTheNodesLimit() {
    LargeBlocks.MEMORY.set(memory);
    LargeBlocks.LIMIT.set(8L << 20);
    try {
      int block = LargeBlocks.ASKED_FROM;
      int fit = (int) ((8L << 20) / block);
      for (int i = 0; i < fit; i++) {
        Object asked = LargeBlocks.askBuffer(block);
        assertThat(asked).isNotNull().isNotInstanceOf(String.class);
        LargeBlocks.done(asked);
      }
      assertThat(LargeBlocks.askBuffer(block))
          .asString()
          .startsWith("The script cannot make a typed array or ArrayBuffer of ")
          .contains("This node's limit for big arrays and buffers is 8.0 MB");
    } finally {
      LargeBlocks.LIMIT.remove();
    }
  }

  @Test
  void aMadeBlockIsHeldUntilTheHandlerReturns() {
    LargeBlocks.MEMORY.set(memory);
    LargeBlocks.done(LargeBlocks.askBuffer(3 << 20));
    assertThat(open).isEqualTo(G1Footprint.of(3L << 20));
    assertThat(LargeBlocks.held()).isEqualTo(3L << 20);
    LargeBlocks.handlerReturned();
    assertThat(open).isZero();
    assertThat(LargeBlocks.held()).isZero();
  }

  @Test
  void aGrowthStepGrowsTheSameLeaseByTheNewBlockAndTheOldCopyUntilTheHandlerReturns() {
    LargeBlocks.MEMORY.set(memory);
    // 1 MB of doubles grows to 2 MB: 3 MB asked while it copies, and all of it held until return
    Object asked = LargeBlocks.askGrowth(8, 131072, 262144);
    assertThat(open).isEqualTo(G1Footprint.of(2L << 20) + G1Footprint.of(1L << 20));
    LargeBlocks.done(asked);
    assertThat(open).isEqualTo(G1Footprint.of(2L << 20) + G1Footprint.of(1L << 20));
    assertThat(LargeBlocks.held()).as("the node's limit counts the blocks, not the copies").isEqualTo(2L << 20);
    LargeBlocks.handlerReturned();
    assertThat(open).isZero();
  }

  @Test
  void everyBlockOfOneHandlerCallGrowsOneLease() {
    LargeBlocks.MEMORY.set(memory);
    for (int i = 0; i < 3; i++) {
      LargeBlocks.done(LargeBlocks.askBuffer(2 << 20));
    }
    LargeBlocks.done(LargeBlocks.askGrowth(8, 131072, 262144));
    assertThat(leases).isEqualTo(1);
    assertThat(open).isEqualTo(3 * G1Footprint.of(2L << 20) + G1Footprint.of(2L << 20) + G1Footprint.of(1L << 20));
    LargeBlocks.handlerReturned();
    assertThat(open).isZero();
    LargeBlocks.MEMORY.set(memory);
    LargeBlocks.done(LargeBlocks.askBuffer(2 << 20));
    assertThat(leases).as("the next handler call starts a lease of its own").isEqualTo(2);
  }

  /**
   * A server's working memory judged as the engine judges it: past the share a reservation is given
   * only alone, when no other lease holds anything (and the heap has room, here always).
   */
  static final class AloneRule implements NodeMemory {
    final long share;
    long held;

    AloneRule(long share) {
      this.share = share;
    }

    void take(long[] mine, long more) throws Overloaded {
      if (held + more > share && held - mine[0] > 64 * 1024) {
        throw new Overloaded("it is given only alone, when nothing else is held");
      }
      held += more;
      mine[0] += more;
    }

    @Override
    public MemoryLease reserve(long n) throws Overloaded {
      return reserve(n, Duration.ZERO);
    }

    @Override
    public MemoryLease reserve(long n, Duration wait) throws Overloaded {
      long[] mine = {0};
      take(mine, n);
      return new MemoryLease() {
        @Override
        public long bytes() {
          return mine[0];
        }

        @Override
        public void grow(long more) throws Overloaded {
          take(mine, more);
        }

        @Override
        public com.modcron.node.Attachment attachment(String name, String type, byte[] content) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
          held -= mine[0];
          mine[0] = 0;
        }
      };
    }

    @Override
    public long share() {
      return share;
    }
  }

  @Test
  void aScriptAloneOnTheServerIsNotStoppedByItsOwnBlocks() {
    AloneRule server = new AloneRule(64L << 20);
    LargeBlocks.MEMORY.set(server);
    for (int i = 0; i < 4; i++) {
      Object asked = LargeBlocks.askBuffer(100 << 20);
      assertThat(asked).as("block " + (i + 1)).isNotInstanceOf(String.class);
      LargeBlocks.done(asked);
    }
    assertThat(server.held).isEqualTo(4 * G1Footprint.of(100L << 20));
    LargeBlocks.handlerReturned();
    assertThat(server.held).isZero();
  }

  @Test
  void underG1ABlockIsAskedForAtTheRegionsItTakes() {
    long region = G1Footprint.REGION;
    org.junit.jupiter.api.Assumptions.assumeTrue(region > 0, "G1 only");
    LargeBlocks.MEMORY.set(memory);
    long block = region / 2 + region / 10; // humongous: takes two regions with its header
    LargeBlocks.done(LargeBlocks.askBuffer((int) block));
    assertThat(open).isEqualTo(G1Footprint.of(block, region));
    assertThat(LargeBlocks.held()).as("the node's limit counts the bytes the script asked for").isEqualTo(block);
  }

  /**
   * Past the margin before the time limit an ask does not wait; otherwise as long as a node's ask
   * for a message's working memory, and never past the margin.
   */
  @Test
  void theWaitEndsTheMarginBeforeTheTimeLimitAndIsAtMostTheWorkingMemorysWait() {
    long now = System.nanoTime();
    try {
      LargeBlocks.DEADLINE.set(now + LargeBlocks.WAIT_MARGIN_NANOS - 1);
      assertThat(LargeBlocks.waitFor(now)).isZero();
      LargeBlocks.DEADLINE.set(now + LargeBlocks.WAIT_MARGIN_NANOS + 1_000_000);
      assertThat(LargeBlocks.waitFor(now)).isEqualTo(Duration.ofMillis(1));
      LargeBlocks.DEADLINE.set(now + Duration.ofSeconds(10).toNanos());
      assertThat(LargeBlocks.waitFor(now)).isEqualTo(Duration.ofSeconds(10).minusNanos(LargeBlocks.WAIT_MARGIN_NANOS));
      LargeBlocks.DEADLINE.set(now + Duration.ofSeconds(60).toNanos());
      assertThat(LargeBlocks.waitFor(now)).isEqualTo(WorkWait.asked).isEqualTo(Duration.ofSeconds(30));
      LargeBlocks.DEADLINE.remove();
      assertThat(LargeBlocks.waitFor(now)).as("outside a script's run").isEqualTo(WorkWait.asked);
    } finally {
      LargeBlocks.DEADLINE.remove();
    }
  }

  /**
   * The time the server held the script up in line moves the end of the wait as it moves the time
   * limit: else a script held up for longer than its limit would get no wait for room at all.
   */
  @Test
  void theTimeHeldUpInLineMovesTheEndOfTheWaitForRoom() {
    long now = System.nanoTime();
    try {
      LargeBlocks.DEADLINE.set(now + LargeBlocks.WAIT_MARGIN_NANOS - 1);
      LargeBlocks.HELD_UP.set(() -> Duration.ofSeconds(10));
      assertThat(LargeBlocks.waitFor(now)).isEqualTo(Duration.ofSeconds(10).minusNanos(1));
      LargeBlocks.HELD_UP.set(() -> Duration.ZERO);
      assertThat(LargeBlocks.waitFor(now)).as("held up for no time").isZero();
      LargeBlocks.HELD_UP.remove();
      assertThat(LargeBlocks.waitFor(now)).as("on a server without the call").isZero();
    } finally {
      LargeBlocks.DEADLINE.remove();
      LargeBlocks.HELD_UP.remove();
    }
  }

  @Test
  void anotherScriptsBlocksStillStopIt() throws Overloaded {
    AloneRule server = new AloneRule(64L << 20);
    MemoryLease other = server.reserve(10L << 20);
    LargeBlocks.MEMORY.set(server);
    assertThat(LargeBlocks.askBuffer(100 << 20)).asString().contains("more than the server can give this script now");
    other.close();
  }
}
