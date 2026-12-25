// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Message;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import com.modcron.node.WaitCancelled;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/**
 * A big block's ask waits a little for room, as the server's waiting ask does: the server reads the
 * heap after a collection of its own before it says no, so what another script has just let go of
 * counts as free (an ask that does not wait is judged on the reading before that collection). The
 * wait is as long as a node's ask for a message's working memory ({@link WorkWait#asked}) and ends {@link LargeBlocks#WAIT_MARGIN_NANOS}
 * before the script's time limit, so a script refused after its wait gets the refusal's words, not
 * the time limit's; a stop during the wait ends the script with the server's cancel; a block the
 * server can never give is refused in words that say "ever", not "now".
 */
class JsBlocksWaitTest {
  /** Every wait a big block's ask passed to the server, in order. */
  final List<Duration> waits = new CopyOnWriteArrayList<>();

  /**
   * A server whose ask without a wait is refused ("not now"), and whose waiting ask is answered by
   * {@code waited} after it was asked with its wait: as the engine, which reads the heap after its
   * own collection only in a waiting ask.
   */
  NodeMemory server(Function<Duration, Overloaded> waited) {
    return new NodeMemory() {
      // what is not a big block (the message's own working memory) is given at once
      @Override
      public MemoryLease reserve(long n) throws Overloaded {
        if (n < BIG) return lease(n);
        throw new Overloaded("No room now: the heap's last reading is from before the collection.");
      }

      @Override
      public MemoryLease reserve(long n, Duration wait) throws Overloaded {
        if (n < BIG) return lease(n);
        answer(wait);
        return lease(n);
      }

      void answer(Duration wait) throws Overloaded {
        waits.add(wait);
        Overloaded no = waited.apply(wait);
        if (no != null) throw no;
      }

      MemoryLease lease(long n) {
        long[] mine = {n};
        return new MemoryLease() {
          @Override
          public long bytes() {
            return mine[0];
          }

          @Override
          public void grow(long more) throws Overloaded {
            throw new Overloaded("No room now: the heap's last reading is from before the collection.");
          }

          @Override
          public void grow(long more, Duration wait) throws Overloaded {
            answer(wait);
            mine[0] += more;
          }

          @Override
          public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
            throw new UnsupportedOperationException();
          }

          @Override
          public void close() {
            mine[0] = 0;
          }
        };
      }
    };
  }

  /**
   * Reserves from this size are the script's big blocks in this stand-in server (the scripts here make
   * blocks of 4 MB, asked for at any region size); smaller ones are the message's own working memory.
   */
  static final long BIG = 1 << 20;

  /** Room comes 100 ms into the wait: the server's own collection has been read. */
  static Overloaded roomAfterACollection(Duration wait) {
    sleep(Duration.ofMillis(100));
    return null;
  }

  static void sleep(Duration d) {
    try {
      Thread.sleep(d);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** What the script gives with this time limit on this server: its words, or its payload. */
  static String run(String code, int limitMillis, NodeMemory memory) {
    var host =
        new TestHost<>(new JsFunction.Config(code, null, null, limitMillis, 0)) {
          @Override
          public NodeMemory memory() {
            return memory;
          }
        };
    try {
      var out = new JsFunction().onMessage((Message) TestMessage.of("{}"), host);
      return "result " + out.emissions().getFirst().message().payload();
    } catch (NodeError e) {
      return "words " + e.getMessage();
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  static final String TWO_BLOCKS =
      "const a = new Uint8Array(4 * 1048576); const b = new Uint8Array(4 * 1048576);"
          + " message.payload = {n: a.length + b.length}; return message;";

  /**
   * The shape of two scripts one after the other: the first one's block is let go of, but the
   * server's last reading still counts it. Asked without a wait (and after the script's own
   * System.gc(), which the server reads on a thread of its own, later), the block is refused; asked
   * with a wait, the server's reading after its collection gives it.
   */
  @Test
  void aBlockTheServerGivesAfterItsOwnCollectionIsMade() {
    assertThat(run(TWO_BLOCKS, JsTestLimits.GENEROUS_MILLIS, server(JsBlocksWaitTest::roomAfterACollection)))
        .isEqualTo("result {\"n\":8388608}");
    assertThat(waits).as("each block asked with a wait").hasSize(2);
  }

  /** With a time limit far off, the wait is the working memory's own ({@link WorkWait#asked}). */
  @Test
  void theWaitIsTheWorkingMemorysOwnWait() {
    run(TWO_BLOCKS, 120_000, server(JsBlocksWaitTest::roomAfterACollection));
    assertThat(waits).isNotEmpty().allSatisfy(w -> assertThat(w).isEqualTo(WorkWait.asked));
  }

  /**
   * A time limit of 600 ms: the wait ends 50 ms before it, and the server's refusal after the whole
   * wait reaches the script in its words, not the time limit's.
   */
  @Test
  void theWaitEndsBeforeTheTimeLimitAndTheRefusalIsInItsOwnWords() {
    String said =
        run(
            "const a = new Uint8Array(4 * 1048576); return message;",
            600,
            server(
                wait -> {
                  sleep(wait);
                  return new Overloaded("No room within the wait: the server's working memory is held.");
                }));
    assertThat(said)
        .startsWith(
            "words The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of"
                + " 4.0 MB at once, more than the server can give this script now. No room within the wait")
        .doesNotContain("time limit");
    assertThat(waits).singleElement().satisfies(w -> {
      assertThat(w).isPositive();
      assertThat(w.toMillis()).isLessThanOrEqualTo(600 - 50);
    });
  }

  /**
   * The node is stopped while the script waits for room: the server ends the wait with its cancel,
   * which the node passes on (not the script's to catch, not "could not run"), within the server's
   * step of the wait (200 ms) and the margin.
   */
  @Test
  void aStopDuringTheWaitEndsTheScriptWithTheServersCancel() {
    long[] cancelledAt = {0};
    assertThatThrownBy(
            () ->
                run(
                    "try { const a = new Uint8Array(4 * 1048576); } catch (e) { message.payload = {caught: true}; }"
                        + " return message;",
                    JsTestLimits.GENEROUS_MILLIS,
                    server(
                        wait -> {
                          sleep(Duration.ofMillis(100));
                          cancelledAt[0] = System.nanoTime();
                          throw new WaitCancelled("The engine ended the wait: the node is being reset or stopped");
                        })))
        .isInstanceOf(WaitCancelled.class)
        .hasMessageContaining("reset or stopped");
    // from the server's cancel to the node's handler giving it back: no wait of its own
    assertThat(cancelledAt[0]).isPositive();
    assertThat((System.nanoTime() - cancelledAt[0]) / 1_000_000).isLessThan(200 + 50);
  }

  /**
   * A block the server can never give (its words say "can ever give one node") is refused at once,
   * without the wait, in words that say "ever", not "now".
   */
  @Test
  void aBlockTheServerCanNeverGiveIsRefusedInNeverWords() {
    String said =
        run(
            "const a = new Uint8Array(4 * 1048576); return message;",
            JsTestLimits.GENEROUS_MILLIS,
            server(
                wait ->
                    new Overloaded(
                        "'f' asked for 4.0 MB of working memory: more than this server "
                            + Refusal.EVER
                            + " (heap 512 MB).")));
    assertThat(said)
        .contains("at once, more than the server can ever give this script. 'f' asked for")
        .doesNotContain("give this script now")
        .endsWith(LargeBlocks.WHAT_TO_DO);
  }

  /**
   * The ask no longer collects of its own: the server's waiting ask reads the heap after a
   * collection of the server's own when it must. Two blocks given at once, with room and no other
   * script, make no collection asked for by the program (System.gc()) while the script runs. The
   * server here is the test's own: no engine, so no waiter and no room given back that could ask
   * for a collection of their own; the watch asks only past its bound, far off here.
   */
  @Test
  void aBlockGivenWithRoomAsksForNoCollection() throws Exception {
    List<String> asked = new CopyOnWriteArrayList<>();
    javax.management.NotificationListener heard =
        (n, handback) -> {
          if (com.sun.management.GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION
              .equals(n.getType())) {
            var info =
                com.sun.management.GarbageCollectionNotificationInfo.from(
                    (javax.management.openmbean.CompositeData) n.getUserData());
            if (info.getGcCause().equals("System.gc()")) {
              asked.add(info.getGcName() + " " + info.getGcAction());
            }
          }
        };
    var collectors = java.lang.management.ManagementFactory.getGarbageCollectorMXBeans();
    for (var c : collectors) {
      ((javax.management.NotificationEmitter) c).addNotificationListener(heard, null, null);
    }
    String said;
    try {
      said = run(TWO_BLOCKS, JsTestLimits.GENEROUS_MILLIS, server(wait -> null));
      // the JVM tells its listeners of a collection on a thread of its own, a little later
      Thread.sleep(200);
    } finally {
      for (var c : collectors) {
        ((javax.management.NotificationEmitter) c).removeNotificationListener(heard);
      }
    }
    assertThat(said).isEqualTo("result {\"n\":8388608}");
    assertThat(waits).hasSize(2);
    assertThat(asked).isEmpty();
  }

  /**
   * A waiting ask as the server's: it waits until its thread is interrupted, and then says the wait
   * was cancelled (the server's wait cannot tell an interrupt from its own cancel).
   */
  static Overloaded waitsUntilInterrupted(Duration wait) {
    try {
      Thread.sleep(Duration.ofSeconds(60));
    } catch (InterruptedException e) {
      throw new WaitCancelled("The engine ended the wait: the node is being reset or stopped");
    }
    return null;
  }

  /**
   * The time limit ends the script while its block waits for room: closing the realm interrupts the
   * wait, and the server's wait says it was cancelled. The script gets the time limit's words, not
   * the server's cancel (which the server would take for a cancel of its own that it never made).
   */
  @Test
  void theTimeLimitEndingAWaitingAskGivesTheTimeLimitsWords() {
    String said =
        run(
            "const a = new Uint8Array(4 * 1048576); return message;",
            2000,
            server(JsBlocksWaitTest::waitsUntilInterrupted));
    // (a limit long enough for the realm to start under load, so it ends in the wait)
    assertThat(said).isEqualTo("words The script ran longer than the time limit of 2000 ms");
  }

  /** The same when the memory watch ends the script during the wait: the watch's words. */
  @Test
  void theMemoryWatchEndingAWaitingAskGivesTheWatchsWords() {
    Runnable restore = JsFunctionMemoryWatchTest.heapPastTheBound();
    String said;
    try {
      said =
          run(
              "const a = new Uint8Array(4 * 1048576); return message;",
              JsTestLimits.GENEROUS_MILLIS,
              server(JsBlocksWaitTest::waitsUntilInterrupted));
    } finally {
      restore.run();
    }
    // with a bound of nothing the heap had no room for it from the start: the watch's words for that
    assertThat(said).isEqualTo("words " + JsFunction.memoryWords(0));
  }
}
