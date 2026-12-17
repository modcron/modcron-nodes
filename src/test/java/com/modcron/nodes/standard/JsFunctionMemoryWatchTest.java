// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * JS Function's memory watch on the real engine: a script still running when the heap after a
 * collection is past the bound ends in words about memory, whatever its time limit, and the node
 * takes the next message; a script that allocates much and keeps little is never ended; the watch
 * looks only while scripts run (and a moment after). (A script that really fills a small heap: {@link
 * JsGrowingSmallHeapTest}.)
 */
class JsFunctionMemoryWatchTest {
  static final Duration SOON = Duration.ofSeconds(30);

  static final String SMALL =
      "if (!message.payload.grow) { message.payload.ok = true; return message; } ";

  static NodeHarness node(String code) {
    return NodeHarness.of(JsFunction.class)
        .config(Map.of("code", SMALL + code, "timeoutMillis", 60_000))
        .start();
  }

  static Message grow(NodeHarness h) {
    return h.message("{}").withPayload(Json.MAPPER.createObjectNode().put("grow", true));
  }

  /**
   * The heap after a collection counts as past the bound, and as grown by the script, from now
   * until the task is run.
   */
  static Runnable heapPastTheBound() {
    double before = JsFunction.memoryBound;
    double growth = JsFunction.memoryGrowth;
    System.gc(); // a figure after a collection to compare
    JsFunction.memoryBound = 0;
    JsFunction.memoryGrowth = 0;
    return () -> {
      JsFunction.memoryBound = before;
      JsFunction.memoryGrowth = growth;
    };
  }

  @Test
  void aScriptRunningWhenTheHeapIsFullEndsInWordsLongBeforeItsTimeLimit() {
    try (NodeHarness h = node("for (;;) {} return message;")) {
      h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode()));
      assertThat(h.next("out", SOON).payload().path("ok").asBoolean()).isTrue(); // a realm, warm
      long ended = JsFunction.memoryEnded();
      Runnable restore = heapPastTheBound();
      long t0 = System.nanoTime();
      Message err;
      try {
        h.send(grow(h));
        err = h.next("error", SOON);
      } finally {
        restore.run();
      }
      long millis = (System.nanoTime() - t0) / 1_000_000;
      // with a bound of nothing the heap had no room for it at all
      assertThat(err.error().what()).isEqualTo(JsFunction.memoryWords(0));
      assertThat(millis).as("ended by the watch, not the time limit of 60 s").isLessThan(20_000);
      assertThat(JsFunction.memoryEnded()).isEqualTo(ended + 1);
      // the node goes on with a new realm
      for (int i = 0; i < 5; i++) {
        h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode()));
        assertThat(h.next("out", SOON).payload().path("ok").asBoolean()).isTrue();
      }
    }
  }

  /**
   * The heap past the bound, but the script has not grown it (work beside it fills it): the script
   * is not stopped for memory, and ends at its own time limit.
   */
  @Test
  void aScriptThatDidNotGrowTheHeapIsNotEndedHoweverFullItIs() {
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", SMALL + "for (;;) {} return message;", "timeoutMillis", 2_000))
            .start()) {
      h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode()));
      assertThat(h.next("out", SOON).payload().path("ok").asBoolean()).isTrue(); // a realm, warm
      long ended = JsFunction.memoryEnded();
      double before = JsFunction.memoryBound;
      System.gc(); // a figure after a collection to compare
      JsFunction.memoryBound = 0;
      Message err;
      try {
        h.send(grow(h));
        err = h.next("error", SOON);
      } finally {
        JsFunction.memoryBound = before;
      }
      assertThat(err.error().what()).isEqualTo("The script ran longer than the time limit of 2000 ms");
      assertThat(JsFunction.memoryEnded()).isEqualTo(ended);
    }
  }

  /**
   * While the node has not yet let go of a script the watch stopped (its thread waits for a carrier
   * thread that scripts in a loop hold), a script that began after the stop is still stopped. (Had
   * the watch waited for the first to be let go of, the second would have filled the heap.)
   */
  @Test
  void aScriptBegunAfterAStopIsStoppedWhileTheStoppedOneIsNotYetLetGoOf() throws Exception {
    var hold = new java.util.concurrent.CountDownLatch(1);
    var holding = new java.util.concurrent.CountDownLatch(1);
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", SMALL + "for (;;) {} return message;", "timeoutMillis", 60_000))
            .workers(2)
            .start()) {
      for (int i = 0; i < 2; i++) {
        h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode()));
      }
      for (int i = 0; i < 2; i++) {
        assertThat(h.next("out", SOON).payload().path("ok").asBoolean()).isTrue(); // realms, warm
      }
      long ended = JsFunction.memoryEnded();
      var first = new java.util.concurrent.atomic.AtomicBoolean(true);
      JsFunction.memoryReleasing =
          () -> {
            if (!first.getAndSet(false)) {
              return; // only the first one is held back
            }
            holding.countDown();
            try {
              hold.await(60, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          };
      Runnable restore = heapPastTheBound();
      long t0 = System.nanoTime();
      Message second;
      try {
        h.send(grow(h));
        assertThat(holding.await(30, java.util.concurrent.TimeUnit.SECONDS)).as("the first stopped").isTrue();
        h.send(grow(h));
        second = h.next("error", SOON);
      } finally {
        restore.run();
        JsFunction.memoryReleasing = null;
        hold.countDown();
      }
      long millis = (System.nanoTime() - t0) / 1_000_000;
      assertThat(second.error().what()).startsWith("The script was stopped because the server");
      assertThat(millis).as("stopped by the watch, not the time limit of 60 s").isLessThan(30_000);
      // the first one's words come once it is let go of
      assertThat(h.next("error", SOON).error().what()).startsWith("The script was stopped because the server");
      assertThat(JsFunction.memoryEnded()).isEqualTo(ended + 2);
    }
  }

  /**
   * The ask for a collection of the whole heap: once per second, and sooner once the young figure
   * has grown by 5% of the largest heap since the last ask.
   */
  @Test
  void theWholeHeapIsAskedForSoonerWhenTheHeapFillsFast() {
    long max = 128L << 20;
    long second = JsFunction.memoryCheckNanos;
    long part = (long) Math.ceil(JsFunction.memoryCheckGrowth * max);
    assertThat(JsFunction.MemoryWatch.askNow(second, 0, max)).isTrue();
    assertThat(JsFunction.MemoryWatch.askNow(second / 10, 0, max)).isFalse();
    assertThat(JsFunction.MemoryWatch.askNow(second / 10, part - 1, max)).isFalse();
    assertThat(JsFunction.MemoryWatch.askNow(second / 10, part, max)).isTrue();
  }

  @Test
  void aScriptThatAllocatesMuchAndKeepsLittleIsNotEnded() {
    // about 100 MB allocated, a few hundred KB held at any time: a filter and a map over lists
    String code =
        "let n = 0; for (let k = 0; k < 100; k++) {"
            + " const a = Array.from({length: 10000}, (_, i) => ({i: i, v: 'x' + i}));"
            + " n += a.filter(x => x.i % 2).map(x => x.v.length).length; }"
            + " message.payload.n = n; return message;";
    try (NodeHarness h = node(code)) {
      long ended = JsFunction.memoryEnded();
      for (int i = 0; i < 3; i++) {
        h.send(grow(h));
        assertThat(h.next("out", SOON).payload().path("n").asInt()).isEqualTo(500_000);
      }
      assertThat(JsFunction.memoryEnded()).isEqualTo(ended);
    }
  }

  @Test
  void theWatchLooksOnlyWhileAScriptRuns() {
    try (NodeHarness h = node("return message;")) {
      for (int i = 0; i < 20; i++) {
        h.send(grow(h));
        h.next("out", SOON);
      }
      // the looks go on for a moment after the last script, so a node busy with message after
      // message keeps one going, then stop
      long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
      while (JsFunction.memoryLooking() && System.nanoTime() < end) Thread.onSpinWait();
      assertThat(JsFunction.memoryLooking()).isFalse();
      assertThat(JsFunction.watchdogQueued()).isZero();
    }
  }

  @Test
  void theWordsGiveTheRoomInMegabytes() {
    assertThat(JsFunction.memoryWords(94L << 20))
        .isEqualTo(
            "The script was stopped because the server ran short of memory while it ran (about 94"
                + " MB were free for it when it started). If the script builds a lot, build less at"
                + " once (work through the list in parts); or give the server more memory.");
    // no room when it started
    assertThat(JsFunction.memoryWords(100L << 10))
        .isEqualTo(
            "The script was stopped because the server was already short of memory when it"
                + " started. If the script builds a lot, build less at once (work through the list in"
                + " parts); or give the server more memory.");
  }
}
