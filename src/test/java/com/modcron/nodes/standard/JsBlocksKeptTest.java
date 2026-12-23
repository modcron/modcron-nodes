// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Message;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * A script's big blocks are held by its lease until nothing can reach them. A script's failure
 * keeps its frames, and so its blocks, reachable while the failure is kept; so the lease is given
 * back only once the node has let go of it, and the node's error carries no cause when the script
 * made big blocks. Otherwise the server could give the room again, to a reservation waiting for it,
 * while the blocks still take it, and the heap runs out (seen at 512 MB: four blocks of 100 MB still
 * live after a full collection when the lease was given back).
 */
class JsBlocksKeptTest {
  static final long MB = 1L << 20;

  /** The heap in use after a collection, in bytes. */
  static long usedAfterCollection() {
    for (int i = 0; i < 3; i++) System.gc();
    Runtime rt = Runtime.getRuntime();
    return rt.totalMemory() - rt.freeMemory();
  }

  /** A server with room for anything, which reads the heap the moment a lease is given back. */
  static final class Reads implements NodeMemory {
    volatile long atGiveBack = -1;

    @Override
    public MemoryLease reserve(long n) {
      boolean big = n >= LargeBlocks.ASKED_FROM;
      return new MemoryLease() {
        @Override
        public long bytes() {
          return n;
        }

        @Override
        public void grow(long more) {}

        @Override
        public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
          if (big) atGiveBack = usedAfterCollection();
        }
      };
    }

    @Override
    public MemoryLease reserve(long n, Duration wait) {
      return reserve(n);
    }
  }

  static TestHost<JsFunction.Config> host(String code, NodeMemory memory) {
    return new TestHost<>(new JsFunction.Config(code, null, null, JsTestLimits.GENEROUS_MILLIS, 0)) {
      @Override
      public NodeMemory memory() {
        return memory;
      }
    };
  }

  /**
   * A script that makes a block of 96 MB and then throws: when its lease is given back, the block
   * can no longer be reached (a collection then frees it), so the server may give the room again.
   */
  @Test
  void aFailedScriptsBlockIsNoLongerReachableWhenItsLeaseIsGivenBack() {
    Reads server = new Reads();
    var host =
        host(
            "const a = new Uint8Array(96 * 1048576); a[0] = 1; throw new Error('fails holding ' + a.length);",
            server);
    long before = usedAfterCollection();
    assertThatThrownBy(() -> new JsFunction().onMessage((Message) TestMessage.of("{}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessage("The script failed: fails holding 100663296");
    long after = usedAfterCollection();
    assertThat(server.atGiveBack).as("the lease was given back").isPositive();
    assertThat((server.atGiveBack - Math.max(before, after)) / MB)
        .as("MB still held when the lease was given back (before %d MB, after %d MB)", before / MB, after / MB)
        .isLessThan(48);
  }

  /** The node's error keeps no cause when the script made big blocks; without them it keeps it. */
  @Test
  void aFailedScriptThatMadeBigBlocksLeavesNoCauseToKeepThem() {
    for (boolean blocks : new boolean[] {true, false}) {
      String code =
          (blocks ? "const a = new Uint8Array(4 * 1048576); a[0] = 1;" : "const a = [1];")
              + " throw new RangeError('no ' + a.length);";
      assertThatThrownBy(() -> new JsFunction().onMessage((Message) TestMessage.of("{}"), host(code, new Reads())))
          .isInstanceOf(NodeError.class)
          .hasMessageStartingWith("The script failed: RangeError: no ")
          .satisfies(
              e -> {
                if (blocks) assertThat(e.getCause()).as("with a big block").isNull();
                else assertThat(e.getCause()).as("without one").isNotNull();
              });
    }
  }

  /**
   * A syntax error can come while the script runs (code it compiles itself, after it made a big
   * block): that error keeps no cause either. (A syntax error in the node's own code comes before
   * the script runs, when it holds no block.)
   */
  @Test
  void aSyntaxErrorWhileTheScriptRunsAfterABigBlockLeavesNoCause() {
    assertThatThrownBy(
            () ->
                new JsFunction()
                    .onMessage(
                        (Message) TestMessage.of("{}"),
                        host(
                            "const a = new Uint8Array(4 * 1048576); a[0] = 1; new Function('return (');"
                                + " return message;",
                            new Reads())))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("Syntax error in the script: ")
        .satisfies(e -> assertThat(e.getCause()).isNull());
  }

  /**
   * A failure that is not the script's own (here the server fails a context call the script makes
   * after a big block: a host failure, not the script's throw): "could not run", with no cause, and
   * the lease given back.
   */
  @Test
  void aFailureThatIsNotTheScriptsOwnAfterABigBlockLeavesNoCause() {
    Reads server = new Reads();
    var host =
        new TestHost<>(
            new JsFunction.Config(
                "const a = new Uint8Array(4 * 1048576); a[0] = 1; const v = context.node.get('k');"
                    + " return message;",
                null,
                null,
                JsTestLimits.GENEROUS_MILLIS,
                0)) {
          @Override
          public NodeMemory memory() {
            return server;
          }

          @Override
          public com.modcron.node.Context context(com.modcron.node.Context.Level level) {
            throw new IllegalStateException("boom");
          }
        };
    assertThatThrownBy(() -> new JsFunction().onMessage((Message) TestMessage.of("{}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("The script could not run: ")
        .satisfies(e -> assertThat(e.getCause()).isNull());
    assertThat(server.atGiveBack).as("the lease given back").isPositive();
  }
}
