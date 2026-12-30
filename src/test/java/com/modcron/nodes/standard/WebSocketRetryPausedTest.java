// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * WebSocket In (connect): one try is planned at a time, whatever comes in between: a thread paused
 * while it plans, a second close, a stop.
 */
class WebSocketRetryPausedTest {

  /**
   * A timer whose first caller is paused after its try is planned and before it gets the try back:
   * until that try has run to its end, or for a second when the try has to wait for the caller.
   */
  static final class PausingTimer extends ScheduledThreadPoolExecutor {
    final AtomicInteger planned = new AtomicInteger();
    final CountDownLatch firstTryEnded = new CountDownLatch(1);

    PausingTimer() {
      super(1);
    }

    @Override
    public ScheduledFuture<?> schedule(Runnable task, long delay, TimeUnit unit) {
      boolean first = planned.incrementAndGet() == 1;
      // the first try runs at once; a later one is still waiting when the paused caller goes on
      ScheduledFuture<?> f = super.schedule(task, first ? 0 : 500, TimeUnit.MILLISECONDS);
      if (first) {
        try {
          firstTryEnded.await(1, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return f;
    }

    @Override
    protected void afterExecute(Runnable r, Throwable t) {
      super.afterExecute(r, t);
      firstTryEnded.countDown();
    }
  }

  static void await(java.util.function.BooleanSupplier done) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (!done.getAsBoolean() && System.nanoTime() < end) Thread.sleep(2);
  }

  static final class CutOffHost extends TestHost<WebSocketIn.Config> {
    volatile boolean cutOff;

    CutOffHost() {
      super(WebSocketRefusedTest.connect(true));
    }

    @Override
    public com.modcron.node.WebSocketSource webSocket() {
      if (cutOff) throw new IllegalStateException("no route");
      return super.webSocket();
    }
  }

  @Test
  void aThreadPausedWhileItPlansATryDoesNotCancelTheOneAfterIt() throws Exception {
    var h = new CutOffHost();
    var node = new WebSocketIn();
    node.start(h);
    var timer = new PausingTimer();
    node.timer = timer;
    try {
      h.cutOff = true;
      cut(h);
      await(() -> h.alarm != null);
      assertThat(h.alarm)
          .as("alarm at the third failure in a row, after %s planned tries", timer.planned)
          .isNotNull();
    } finally {
      node.stop(h);
      timer.shutdownNow();
    }
  }

  /** A timer of the test's own: it lives on after the node's stop, and drops a cancelled try. */
  static ScheduledThreadPoolExecutor ownTimer() {
    var timer = new ScheduledThreadPoolExecutor(1);
    timer.setRemoveOnCancelPolicy(true);
    return timer;
  }

  static void cut(TestHost<WebSocketIn.Config> h) {
    h.wsHandler.closed(
        TestHost.connection("c1", "wss://example.test/feed"), 1006, "the connection was cut");
  }

  @Test
  void aSecondCloseReplacesThePlannedTryAndStopCancelsIt() throws Exception {
    var h = new CutOffHost();
    var node = new WebSocketIn();
    node.waitUnitMillis = 1_000_000; // no wait ends in this test
    node.start(h);
    var timer = ownTimer();
    node.timer = timer;
    try {
      cut(h);
      Runnable first = timer.getQueue().peek();
      assertThat(first).as("a try is planned").isNotNull();
      cut(h);
      assertThat(timer.getQueue()).as("the second close's try alone").hasSize(1);
      assertThat(timer.getQueue().peek()).isNotSameAs(first);
      node.stop(h);
      assertThat(timer.getQueue()).as("tries after the stop").isEmpty();
    } finally {
      timer.shutdownNow();
    }
  }

  @Test
  void aTryPlannedWhileTheNodeStopsIsCancelled() throws Exception {
    var h = new CutOffHost();
    var node = new WebSocketIn();
    node.waitUnitMillis = 1_000_000;
    node.start(h);
    var planned = new AtomicInteger();
    var timer =
        new ScheduledThreadPoolExecutor(1) {
          @Override
          public ScheduledFuture<?> schedule(Runnable task, long delay, TimeUnit unit) {
            ScheduledFuture<?> f = super.schedule(task, delay, unit);
            planned.incrementAndGet();
            node.stop(h); // the node stops before it has kept the try
            return f;
          }
        };
    timer.setRemoveOnCancelPolicy(true);
    node.timer = timer;
    try {
      cut(h);
      assertThat(planned.get()).as("the try was planned").isEqualTo(1);
      assertThat(timer.getQueue()).as("tries after the stop").isEmpty();
    } finally {
      timer.shutdownNow();
    }
  }
}
