// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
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

  static final long MAX = Runtime.getRuntime().maxMemory();

  /** The memory watch sees this figure after a collection from now on (until what {@link #keep} returns is run). */
  static void figure(double partOfMax, boolean whole, long count) {
    JsFunction.HeapAfterCollection.given =
        new JsFunction.HeapAfterCollection.Figure((long) (partOfMax * MAX), whole, count);
  }

  /** The collectors' own figures again, and the watch's settings as they were. */
  static Runnable keep() {
    double bound = JsFunction.memoryBound;
    double growth = JsFunction.memoryGrowth;
    long check = JsFunction.memoryCheckNanos;
    double checkGrowth = JsFunction.memoryCheckGrowth;
    long pending = JsFunction.memoryPendingNanos;
    return () -> {
      JsFunction.HeapAfterCollection.given = null;
      JsFunction.memoryCollect = null;
      JsFunction.memoryReleasing = null;
      JsFunction.memoryBound = bound;
      JsFunction.memoryGrowth = growth;
      JsFunction.memoryCheckNanos = check;
      JsFunction.memoryCheckGrowth = checkGrowth;
      JsFunction.memoryPendingNanos = pending;
    };
  }

  /** Waits until the watch watches {@code n} scripts. */
  static void watching(int n) {
    long end = System.nanoTime() + SOON.toNanos();
    while (JsFunction.memoryRunning() != n && System.nanoTime() < end) Thread.onSpinWait();
    assertThat(JsFunction.memoryRunning()).as("scripts watched").isEqualTo(n);
  }

  /** Waits until the watch has ended {@code n} scripts in all. */
  static void endedInAll(long n) {
    long end = System.nanoTime() + SOON.toNanos();
    while (JsFunction.memoryEnded() < n && System.nanoTime() < end) Thread.onSpinWait();
    assertThat(JsFunction.memoryEnded()).isEqualTo(n);
  }

  static final String LOOP = "if (!message.payload.loop) { message.payload.ok = true; return message; } for (;;) {} return message;";

  static Message loop(NodeHarness h) {
    return h.message("{}").withPayload(Json.MAPPER.createObjectNode().put("loop", true));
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
      Runnable restore = keep();
      // the heap held half its largest size when the script began, and still does: past the bound
      // (nothing), and far more than a fifth, but none of it grown by the script
      figure(0.5, true, 1);
      JsFunction.memoryBound = 0;
      Message err;
      try {
        h.send(grow(h));
        err = h.next("error", SOON);
      } finally {
        restore.run();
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

  /**
   * While a stopped script is not yet let go of, what it held still counts in the heap's figure, so
   * a script that was running before that stop is not stopped on its growth; one begun after it is.
   * (Figures given: A grows the heap by 12%, B begins at +5%; A is stopped and held back; C begins
   * and grows it by 11% more: B, at +18% since it began, is still not stopped.)
   */
  @Test
  void aScriptRunningBeforeAStopIsNotStoppedOnGrowthWhileTheStoppedOneIsNotYetLetGoOf() throws Exception {
    var hold = new java.util.concurrent.CountDownLatch(1);
    var holding = new java.util.concurrent.CountDownLatch(1);
    Runnable restore = keep();
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", LOOP, "timeoutMillis", 5_000))
            .workers(3)
            .start()) {
      for (int i = 0; i < 3; i++) h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode()));
      for (int i = 0; i < 3; i++) assertThat(h.next("out", SOON).payload().path("ok").asBoolean()).isTrue();
      long ended = JsFunction.memoryEnded();
      var first = new java.util.concurrent.atomic.AtomicBoolean(true);
      JsFunction.memoryReleasing =
          () -> {
            if (!first.getAndSet(false)) return;
            holding.countDown();
            try {
              hold.await(60, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          };
      JsFunction.memoryBound = 0;
      JsFunction.memoryGrowth = 0.10;
      JsFunction.memoryPendingNanos = Long.MAX_VALUE / 4; // A stays not let go of for the whole test
      figure(0.30, true, 1);
      h.send(loop(h)); // A
      watching(1);
      figure(0.35, true, 2);
      h.send(loop(h)); // B, begun at +5%
      watching(2);
      figure(0.42, true, 3); // A +12%: stopped; B +7%: not
      assertThat(holding.await(30, java.util.concurrent.TimeUnit.SECONDS)).as("A stopped").isTrue();
      endedInAll(ended + 1);
      h.send(loop(h)); // C, begun after the stop
      watching(2);
      figure(0.53, true, 4); // C +11%: stopped; B +18% since it began, but A is not let go of yet
      Message c = h.next("error", SOON);
      assertThat(c.error().what()).startsWith("The script was stopped because the server");
      Thread.sleep(300); // looks every 5 ms
      assertThat(JsFunction.memoryEnded()).as("A and C, not B").isEqualTo(ended + 2);
      restore.run(); // the real figures again, before A is let go of
      hold.countDown();
      // A's words, and B ends at its own time limit
      List<String> words = new java.util.ArrayList<>();
      for (int i = 0; i < 2; i++) words.add(h.next("error", SOON).error().what());
      assertThat(words)
          .anySatisfy(w -> assertThat(w).startsWith("The script was stopped because the server"))
          .contains("The script ran longer than the time limit of 5000 ms");
    } finally {
      restore.run();
      hold.countDown();
    }
  }

  /**
   * A stopped script that is not let go of within {@code memoryPendingNanos} (its close stuck behind
   * a full heap) no longer shields the scripts that were running before it: they are stopped on
   * their growth again. (Figures given, as above: A grows the heap by 12%, B begins at +5%; A is
   * stopped and held back; the heap grows by 8% more: B, at +15% since it began, is stopped.)
   */
  @Test
  void aStoppedScriptNotLetGoOfInTimeNoLongerShieldsTheScriptsRunningBeforeIt() throws Exception {
    var hold = new java.util.concurrent.CountDownLatch(1);
    var holding = new java.util.concurrent.CountDownLatch(1);
    Runnable restore = keep();
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", LOOP, "timeoutMillis", 10_000))
            .workers(2)
            .start()) {
      for (int i = 0; i < 2; i++) h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode()));
      for (int i = 0; i < 2; i++) assertThat(h.next("out", SOON).payload().path("ok").asBoolean()).isTrue();
      long ended = JsFunction.memoryEnded();
      var first = new java.util.concurrent.atomic.AtomicBoolean(true);
      JsFunction.memoryReleasing =
          () -> {
            if (!first.getAndSet(false)) return;
            holding.countDown();
            try {
              hold.await(60, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          };
      JsFunction.memoryBound = 0;
      JsFunction.memoryGrowth = 0.10;
      JsFunction.memoryPendingNanos = 0; // a stopped script shields the others no longer than this
      figure(0.30, true, 1);
      h.send(loop(h)); // A
      watching(1);
      figure(0.35, true, 2);
      h.send(loop(h)); // B, begun at +5%
      watching(2);
      figure(0.42, true, 3); // A +12%: stopped; B +7%: not
      assertThat(holding.await(30, java.util.concurrent.TimeUnit.SECONDS)).as("A stopped").isTrue();
      endedInAll(ended + 1);
      figure(0.50, true, 4); // B +15% since it began, A still not let go of
      Message b = h.next("error", SOON);
      assertThat(b.error().what()).startsWith("The script was stopped because the server");
      assertThat(JsFunction.memoryEnded()).as("A and B").isEqualTo(ended + 2);
      restore.run();
      hold.countDown();
      assertThat(h.next("error", SOON).error().what()).as("A's words")
          .startsWith("The script was stopped because the server");
    } finally {
      restore.run();
      hold.countDown();
    }
  }

  /**
   * After a collection of the young generation alone, the watch asks for one of the whole heap at
   * most once a second; sooner when the young figure has grown by part of the heap since the last
   * ask (figures given; a second made an hour here).
   */
  @Test
  void aYoungFigureThatGrewFastMakesTheWatchAskForTheWholeHeapSooner() throws Exception {
    // a watch of its own: one left lingering carries what earlier scripts made it remember
    JsFunction.closeIdleEngine();
    Runnable restore = keep();
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", LOOP, "timeoutMillis", 10_000))
            .start()) {
      h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode()));
      assertThat(h.next("out", SOON).payload().path("ok").asBoolean()).isTrue();
      var count = new java.util.concurrent.atomic.AtomicLong(1);
      var at = new java.util.concurrent.atomic.AtomicReference<Double>(0.30);
      // an ask gives a whole-heap figure of the same size
      JsFunction.memoryCollect = () -> figure(at.get(), true, count.incrementAndGet());
      JsFunction.memoryBound = 0;
      JsFunction.memoryGrowth = 1.0; // nothing is stopped
      // any ask before this one, whenever it was, does not hold back the first
      JsFunction.memoryCheckNanos = 0;
      JsFunction.memoryCheckGrowth = 0.05;
      long asked = JsFunction.memoryChecks();
      figure(0.30, false, count.incrementAndGet());
      h.send(loop(h));
      watching(1);
      long end = System.nanoTime() + SOON.toNanos();
      while (JsFunction.memoryChecks() < asked + 1 && System.nanoTime() < end) Thread.onSpinWait();
      assertThat(JsFunction.memoryChecks()).as("the first ask").isEqualTo(asked + 1);
      // the figure is now of the whole heap, so no more asks until a young one is given
      JsFunction.memoryCheckNanos = 3_600_000_000_000L;
      at.set(0.33);
      figure(0.33, false, count.incrementAndGet()); // +3%: within the hour, no ask
      Thread.sleep(300);
      assertThat(JsFunction.memoryChecks()).as("grown 3%").isEqualTo(asked + 1);
      at.set(0.36);
      figure(0.36, false, count.incrementAndGet()); // +6% since the last ask: ask now
      end = System.nanoTime() + SOON.toNanos();
      while (JsFunction.memoryChecks() < asked + 2 && System.nanoTime() < end) Thread.onSpinWait();
      assertThat(JsFunction.memoryChecks()).as("grown 6%").isEqualTo(asked + 2);
    } finally {
      restore.run();
    }
  }

  /** A script's growth counts from the least the heap held since it began, not from its start. */
  @Test
  void aScriptsGrowthCountsFromTheLeastTheHeapHeldSinceItBegan() throws Exception {
    // a watch of its own: one left lingering carries what earlier scripts made it remember
    JsFunction.closeIdleEngine();
    Runnable restore = keep();
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", LOOP, "timeoutMillis", 10_000))
            .start()) {
      h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode()));
      assertThat(h.next("out", SOON).payload().path("ok").asBoolean()).isTrue();
      var count = new java.util.concurrent.atomic.AtomicLong(1);
      JsFunction.memoryCollect = () -> figure(0.30, true, count.incrementAndGet());
      JsFunction.memoryBound = 0;
      JsFunction.memoryGrowth = 0.10;
      JsFunction.memoryCheckNanos = 0;
      figure(0.50, true, count.incrementAndGet());
      h.send(loop(h));
      watching(1);
      long asked = JsFunction.memoryChecks();
      // the watch asks for a whole-heap collection only after it has taken in this figure
      figure(0.30, false, count.incrementAndGet());
      long end = System.nanoTime() + SOON.toNanos();
      while (JsFunction.memoryChecks() == asked && System.nanoTime() < end) Thread.onSpinWait();
      assertThat(JsFunction.memoryChecks()).as("the figure was looked at").isGreaterThan(asked);
      // 15% over the least since it began, 5% under what there was at its start
      figure(0.45, true, count.incrementAndGet());
      assertThat(h.next("error", SOON).error().what())
          .startsWith("The script was stopped because the server");
    } finally {
      restore.run();
    }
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
