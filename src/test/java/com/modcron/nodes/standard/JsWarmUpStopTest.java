// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/**
 * The script engine's warm-up runs in a thread of its own from the plugin's load. A server that
 * stops (or replaces the plugin) soon after it starts drops the plugin's class loader, and a warm-up
 * still running in it failed on a class it could no longer load. A node's stop now ends the warm-up
 * and waits for its thread, so nothing of it is left running.
 */
class JsWarmUpStopTest {

  @Test
  void aStopRightAfterTheStartLeavesNoWarmUpRunningAndNoError() {
    var before = Thread.getDefaultUncaughtExceptionHandler();
    List<String> errors = new CopyOnWriteArrayList<>();
    Thread.setDefaultUncaughtExceptionHandler((t, e) -> errors.add(t.getName() + ": " + e));
    try {
      for (int i = 0; i < 20; i++) {
        JsFunction.restartWarmUp();
        Thread warm = JsFunction.warmUpThread();
        // stop while the warm-up is under way: waiting for its thread to have begun is a condition,
        // not a timer, and a stop before it began would prove nothing
        long until = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(30);
        while (!JsFunction.warmUpBegunOrEnded() && System.nanoTime() < until) Thread.onSpinWait();
        assertThat(JsFunction.warmUpBegunOrEnded()).as("the warm-up began, round %s", i).isTrue();
        var host =
            new TestHost<>(
                new JsFunction.Config(
                    "return message;", null, null, JsTestLimits.GENEROUS_MILLIS));
        var node = new JsFunction();
        node.start(host);
        node.stop(host);
        assertThat(warm.isAlive()).as("the warm-up thread after stop %s", i).isFalse();
        assertThat(host.logLines)
            .as("the node log after stop %s", i)
            .noneMatch(l -> l.startsWith("warn") || l.startsWith("error"));
      }
    } finally {
      Thread.setDefaultUncaughtExceptionHandler(before);
      JsFunction.closeIdleEngine();
    }
    assertThat(errors).as("errors of threads that ended with one").isEmpty();
  }

  /**
   * A warm-up stuck in the engine's build does not end when asked: the first stop waits for it (up
   * to its limit), the stops of other nodes after it do not wait again.
   */
  @Test
  void onlyTheFirstStopWaitsForAWarmUpThatDoesNotEnd() throws Exception {
    JsFunction.WarmUp warm = new JsFunction.WarmUp();
    Thread stuck =
        Thread.ofPlatform()
            .daemon()
            .unstarted(
                () -> {
                  try {
                    Thread.sleep(60_000);
                  } catch (InterruptedException e) {
                    // the test ends it
                  }
                });
    stuck.start();
    warm.thread = stuck;
    try {
      long began = System.nanoTime();
      for (int i = 0; i < 4; i++) warm.end(1_000);
      long millis = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
      assertThat(millis).as("four stops, one wait of 1000 ms").isBetween(900L, 2_500L);
    } finally {
      stuck.interrupt();
    }
  }
}
