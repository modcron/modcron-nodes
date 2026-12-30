// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.FileChange;
import com.modcron.node.FileRef;
import com.modcron.node.FileWatchSource;
import com.modcron.node.Files;
import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import com.modcron.node.TriggerDisabled;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * File Watch's waiting changes, with a test host: the bound on how many wait, what is said when it
 * is passed, and what happens to waiting changes when the node stops or is disabled.
 */
class FileWatchWaitingTest {
  static final String REASON = "the inbox of g is closed for want of memory; try again later";

  /** A file reference that names a file and answers as an existing one. */
  static FileRef file(String path) {
    return (FileRef)
        Proxy.newProxyInstance(
            FileRef.class.getClassLoader(),
            new Class<?>[] {FileRef.class},
            (proxy, m, args) ->
                switch (m.getName()) {
                  case "area" -> "files";
                  case "path" -> path;
                  case "text" -> "files:" + path;
                  case "exists", "isDirectory" -> true;
                  case "size" -> 1L;
                  case "modified" -> Instant.parse("2026-12-16T08:00:00Z");
                  case "toString" -> "files:" + path;
                  case "hashCode" -> path.hashCode();
                  case "equals" -> proxy == args[0];
                  default -> throw new UnsupportedOperationException(m.getName());
                });
  }

  /** A test host with a folder watch the test drives: {@link #change} is what the engine calls. */
  static class Host extends TestHost<FileWatch.Config> {
    volatile Consumer<FileChange> on;

    Host() {
      super(new FileWatch.Config("files:in", true, true, true, false, null, 0.3, 1.0));
      clock = java.time.Clock.fixed(Instant.parse("2026-12-16T08:30:00Z"), java.time.ZoneOffset.UTC);
    }

    @Override
    public Files files() {
      return new Files() {
        @Override
        public java.util.List<String> areas() {
          return java.util.List.of("files");
        }

        @Override
        public FileRef file(String area, String path) {
          return FileWatchWaitingTest.file(path);
        }

        @Override
        public FileRef file(String text) {
          return FileWatchWaitingTest.file(text.substring(text.indexOf(':') + 1));
        }
      };
    }

    @Override
    public FileWatchSource fileWatch() {
      return (folder, options, consumer) -> {
        on = consumer;
        return () -> on = null;
      };
    }

    FileWatch node;

    /** When 0 or more: the flow takes that many more changes, then refuses the rest. */
    volatile int takesOnly = -1;

    /** Starts the node on this host; its sender then runs. */
    void start(FileWatch n) throws Exception {
      node = n;
      n.start(this);
      settle();
    }

    void change(String path) {
      on.accept(new FileChange(file(path), FileChange.Kind.CREATED, now()));
      settle();
    }

    /** The node's every-second look, then until its sender has handed on what it can. */
    void look() {
      tick.accept(null);
      settle();
    }

    /** Waits until the node's sender has nothing it could hand on now. */
    void settle() {
      long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (node != null && !node.idle()) {
        if (System.nanoTime() > end) throw new AssertionError("the sender did not settle");
        Thread.onSpinWait();
      }
    }

    /**
     * When set, an emit runs it first, on the sender's thread, as the engine's wait for room would
     * hold it; the message is taken when it returns.
     */
    volatile Runnable beforeEmit;

    @Override
    public void emit(String output, Message message) {
      Runnable b = beforeEmit;
      if (b != null) b.run();
      if (takesOnly == 0) throw new Overloaded(REASON);
      super.emit(output, message);
      if (takesOnly > 0) takesOnly--;
    }

    String pathOf(int i) {
      return ((Message) emitted.get(i)[1]).payload().get("path").asString();
    }
  }

  @Test
  void refusedChangesWaitAndGoOutInOrderOnceThereIsRoom() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    h.change("in/b.txt");
    assertThat(h.emitted).isEmpty();
    assertThat(h.alarm).isEqualTo("the flow has no room: 1 change waits since 08:30 UTC");
    h.look(); // still refused: nothing out, nothing lost
    assertThat(h.emitted).isEmpty();
    h.emitRefusal = null;
    h.look();
    assertThat(h.emitted).hasSize(2);
    assertThat(h.pathOf(0)).isEqualTo("in/a.txt");
    assertThat(h.pathOf(1)).isEqualTo("in/b.txt");
    assertThat(h.alarm).isNull();
    h.look();
    assertThat(h.emitted).as("never twice").hasSize(2);
    h.change("in/c.txt");
    assertThat(h.emitted).hasSize(3);
  }

  /**
   * A burst far past the bound while the flow takes every change (an unzip, a big copy): the watch
   * waits for the queue to make room, so nothing is dropped and all go out once, in order.
   */
  @Test
  void aBurstPastTheBoundIsNotDroppedWhileTheFlowTakesChanges() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    int n = 4 * FileWatch.MOST_WAITING;
    for (int i = 0; i < n; i++)
      h.on.accept(new FileChange(file("in/b-" + i + ".txt"), FileChange.Kind.CREATED, h.now()));
    h.settle();
    assertThat(h.emitted).hasSize(n);
    assertThat(h.pathOf(0)).isEqualTo("in/b-0.txt");
    assertThat(h.pathOf(n - 1)).isEqualTo("in/b-" + (n - 1) + ".txt");
    assertThat(h.logLines).noneMatch(l -> l.contains("was dropped"));
    assertThat(h.alarms).isEmpty();
  }

  @Test
  void pastTheBoundAChangeIsDroppedAndToldInWords() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 0; i < FileWatch.MOST_WAITING + 5; i++) h.change("in/f-" + i + ".txt");
    assertThat(h.logLines.stream().filter(l -> l.contains("was dropped")))
        .as("the first drop of a run is logged, the rest counted")
        .singleElement()
        .asString()
        .contains("in/f-" + FileWatch.MOST_WAITING + ".txt")
        .contains("10,000 changes already wait for the flow, which has no room.");
    h.advance(Duration.ofSeconds(11));
    h.look();
    assertThat(h.alarm)
        .isEqualTo("the flow has no room: 10,000 changes wait, 5 dropped since 08:30 UTC");
    h.emitRefusal = null;
    h.look();
    assertThat(h.emitted).hasSize(FileWatch.MOST_WAITING);
    assertThat(h.alarm).isNull();
    assertThat(h.logLines).anyMatch(l -> l.contains("5 were dropped meanwhile"));
  }

  @Test
  void oneIsSaidInTheSingular() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    node.stop(h);
    assertThat(h.logLines).anyMatch(l -> l.contains("1 change waits for the flow: it is kept, and offered again"));
    assertThat(FileWatch.busyAlarm(1, 1, java.time.Instant.parse("2026-12-16T08:30:00Z")))
        .isEqualTo("the flow has no room: 1 change waits, 1 dropped since 08:30 UTC");
  }

  @Test
  void changesStillWaitingWhenTheNodeStopsAreKeptAndSentOnceAfterTheNextStart() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    h.change("in/b.txt");
    node.stop(h);
    assertThat(h.emitted).isEmpty();
    assertThat(kept(h)).hasSize(2);
    assertThat(h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY).path("changes").isString())
        .as("one text value, not a tree")
        .isTrue();
    assertThat(h.logLines).anyMatch(l -> l.contains("2 changes wait for the flow: they are kept, and offered again"));
    // a new node (a deploy, a restart of the server) on the same context, with room now
    h.emitRefusal = null;
    var again = new FileWatch();
    h.start(again);
    assertThat(h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY)).isNull();
    h.change("in/c.txt"); // seen after the start: behind the kept ones
    assertThat(h.emitted).hasSize(3);
    assertThat(h.pathOf(0)).isEqualTo("in/a.txt");
    assertThat(h.pathOf(1)).isEqualTo("in/b.txt");
    assertThat(h.pathOf(2)).isEqualTo("in/c.txt");
    h.look();
    assertThat(h.emitted).as("never twice").hasSize(3);
    again.stop(h);
    assertThat(h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY)).isNull();
  }

  @Test
  void aDisableWhileChangesWaitKeepsThemForTheEnable() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    h.emitRefusal = new TriggerDisabled("disabled"); // being disabled: the next try is refused so
    h.look();
    node.stop(h);
    h.emitRefusal = null;
    var again = new FileWatch();
    h.start(again);
    h.look();
    assertThat(h.emitted).hasSize(1);
    assertThat(h.pathOf(0)).isEqualTo("in/a.txt");
  }

  @Test
  void aContextWithoutRoomKeepsTheOldestThatFitAndTheLogSaysHowManyWereNot() throws Exception {
    Host h =
        new Host() {
          @Override
          public Context context(Context.Level level) {
            Context real = super.context(level);
            return new Context() {
              public tools.jackson.databind.JsonNode get(String key) {
                return real.get(key);
              }

              public void set(String key, tools.jackson.databind.JsonNode value) {
                if (value.path("count").asInt() > 3) throw new ContextFull("no room");
                real.set(key, value);
              }

              public void delete(String key) {
                real.delete(key);
              }

              public tools.jackson.databind.JsonNode update(
                  String key,
                  java.util.function.UnaryOperator<tools.jackson.databind.JsonNode> change) {
                return real.update(key, change);
              }

              public java.util.Set<String> keys() {
                return real.keys();
              }
            };
          }
        };
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 0; i < 10; i++) h.change("in/f-" + i + ".txt");
    node.stop(h);
    var kept = kept(h);
    assertThat(kept).hasSize(2); // 10, 5, 2: halved until it fits
    assertThat(kept.get(0).path(0).asString()).isEqualTo("files:in/f-0.txt");
    assertThat(h.logLines)
        .anyMatch(
            l ->
                l.contains(
                    "8 waiting changes were not kept over the stop, so they are not sent: the"
                        + " node's context had no room."));
  }

  /** The kept changes' rows, read back from the one text value. */
  static tools.jackson.databind.JsonNode kept(Host h) {
    return Json.MAPPER.readTree(
        h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY).path("changes").asString());
  }

  @Test
  void atMostAThousandAreKeptAndTheLogSaysHowManyWereNot() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 0; i < FileWatch.MOST_KEPT + 1; i++) h.change("in/f-" + i + ".txt");
    node.stop(h);
    var kept = kept(h);
    assertThat(kept).hasSize(FileWatch.MOST_KEPT);
    assertThat(kept.get(0).path(0).asString()).as("the oldest are kept").isEqualTo("files:in/f-0.txt");
    assertThat(h.logLines).anyMatch(l -> l.contains("1,000 changes wait for the flow: they are kept"));
    assertThat(h.logLines)
        .anyMatch(
            l ->
                l.contains(
                    "1 waiting change was not kept over the stop, so it is not sent: more than this"
                        + " node keeps over a stop (at most 1,000 changes or 256 KB)."));
  }

  @Test
  void atMost256KbAreKeptWhicheverComesFirst() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    String longName = "n".repeat(400);
    for (int i = 0; i < FileWatch.MOST_KEPT; i++) h.change("in/" + longName + "-" + i + ".txt");
    node.stop(h);
    String text = h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY).path("changes").asString();
    assertThat(FileWatch.cost(text)).isLessThanOrEqualTo(FileWatch.MOST_KEPT_BYTES);
    var kept = kept(h);
    assertThat(kept.size()).isBetween(400, FileWatch.MOST_KEPT - 1);
    assertThat(kept.get(0).path(0).asString()).endsWith("-0.txt");
    int lost = FileWatch.MOST_KEPT - kept.size();
    assertThat(h.logLines)
        .anyMatch(l -> l.contains(lost + " waiting changes were not kept over the stop") && l.contains("256 KB"));
  }

  @Test
  void namesPastLatin1CountTwiceAndStillFit() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    String name = "\u65e5".repeat(200); // past Latin-1: two bytes a character
    for (int i = 0; i < FileWatch.MOST_KEPT; i++) h.change("in/" + name + "-" + i + ".txt");
    node.stop(h);
    String text = h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY).path("changes").asString();
    assertThat(FileWatch.cost(text)).isLessThanOrEqualTo(FileWatch.MOST_KEPT_BYTES);
    assertThat(kept(h).size()).isPositive();
  }

  @Test
  void changesKeptForAnotherFolderAreNotSent() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    node.stop(h);
    h.emitRefusal = null;
    var moved =
        new Host() {
          {
            contexts.putAll(h.contexts);
          }

          @Override
          public FileWatch.Config config() {
            return new FileWatch.Config("files:other", true, true, true, false, null, 0.3, 1.0);
          }
        };
    var again = new FileWatch();
    again.start(moved);
    moved.tick.accept(null);
    assertThat(moved.emitted).isEmpty();
    assertThat(moved.logLines).anyMatch(l -> l.contains("1 change kept from before was for another folder (files:in) and was not sent."));
  }

  /**
   * An emit refused because the trigger is disabled or stopping drops nothing: the change stays
   * waiting, the stop keeps it, and the next start sends it, once. No alarm: nothing is wrong.
   */
  @Test
  void aChangeWhoseEmitIsRefusedAsDisabledIsKeptForTheNextStart() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    h.emitRefusal = new TriggerDisabled("disabled");
    h.change("in/a.txt");
    assertThat(h.emitted).isEmpty();
    node.stop(h);
    assertThat(h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY))
        .as("the change is kept for the next start, not dropped")
        .isNotNull();
    assertThat(kept(h)).hasSize(1);
    assertThat(kept(h).get(0).path(0).asString()).isEqualTo("files:in/a.txt");
    assertThat(h.alarms).isEmpty();
    h.emitRefusal = null;
    var again = new FileWatch();
    h.start(again);
    h.look();
    assertThat(h.emitted).hasSize(1);
    assertThat(h.pathOf(0)).isEqualTo("in/a.txt");
    h.look();
    assertThat(h.emitted).as("never twice").hasSize(1);
    assertThat(h.alarms).isEmpty();
  }

  /** Sleeps for the time, going on through interrupts (an emit that does not end at a stop). */
  static void sleepThrough(Duration d) {
    long end = System.nanoTime() + d.toNanos();
    boolean interrupted = false;
    while (System.nanoTime() < end) {
      try {
        Thread.sleep(Math.max(1, (end - System.nanoTime()) / 1_000_000));
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) Thread.currentThread().interrupt();
  }

  /**
   * A stop whose emit does not end within its wait: the stop returns after that wait, the change
   * inside the emit is not kept (the flow may yet take it, and must not get it twice), the log
   * says so, and the sender, when its emit returns, hands on nothing more: what waits behind is
   * kept and sent by the next start, once.
   */
  @Test
  void aStopWhoseEmitDoesNotEndKeepsTheRestButNotTheChangeInside() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    var inside = new java.util.concurrent.CountDownLatch(1);
    h.beforeEmit =
        () -> {
          inside.countDown();
          sleepThrough(FileWatch.STOP_WAIT.multipliedBy(2));
        };
    h.on.accept(new FileChange(file("in/a.txt"), FileChange.Kind.CREATED, h.now()));
    h.on.accept(new FileChange(file("in/b.txt"), FileChange.Kind.CREATED, h.now()));
    assertThat(inside.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    long t0 = System.nanoTime();
    node.stop(h);
    long ms = (System.nanoTime() - t0) / 1_000_000;
    assertThat(ms).as("the stop waits STOP_WAIT, no more").isBetween(1_900L, 3_000L);
    assertThat(h.logLines)
        .anyMatch(
            l ->
                l.equals(
                    "warn: A change to files:in/a.txt was still being handed to the flow when the"
                        + " node stopped: it is not kept, and may not arrive."));
    var kept = kept(h);
    assertThat(kept).hasSize(1);
    assertThat(kept.get(0).path(0).asString()).isEqualTo("files:in/b.txt");
    h.beforeEmit = null;
    Thread.sleep(FileWatch.STOP_WAIT.toMillis() + 500); // the old emit returns: taken
    assertThat(h.emitted).as("the old sender hands on nothing after its emit").hasSize(1);
    assertThat(h.pathOf(0)).isEqualTo("in/a.txt");
    var again = new FileWatch();
    h.start(again);
    h.look();
    assertThat(h.emitted).hasSize(2);
    assertThat(h.pathOf(1)).isEqualTo("in/b.txt");
    again.stop(h);
  }

  /**
   * A stop ends the watch's wait for room in the queue (the queue at its bound, the flow slow but
   * taking changes) at once: the watch's call returns while the stop still waits for the emit,
   * and nothing is left waiting.
   */
  @Test
  void aStopEndsTheWatchsWaitForRoomInTheQueue() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    // slow (under ALARM_AFTER, so never out of room), and going on through the stop's interrupt
    h.beforeEmit = () -> sleepThrough(Duration.ofMillis(1_500));
    var calls = new java.util.concurrent.atomic.AtomicInteger();
    Thread watch =
        Thread.ofPlatform()
            .daemon()
            .start(
                () -> {
                  for (int i = 0; i < FileWatch.MOST_WAITING + 5; i++) {
                    var on = h.on;
                    if (on == null) return;
                    on.accept(new FileChange(file("in/s-" + i + ".txt"), FileChange.Kind.CREATED, h.now()));
                    calls.incrementAndGet();
                  }
                });
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (calls.get() < FileWatch.MOST_WAITING && System.nanoTime() < end) Thread.sleep(10);
    Thread.sleep(300);
    assertThat(watch.isAlive()).as("the watch waits for room").isTrue();
    Thread stop = Thread.ofPlatform().daemon().start(() -> node.stop(h));
    watch.join(Duration.ofMillis(500));
    assertThat(watch.isAlive())
        .as("the stop ended the watch's wait at once, not after its own wait for the emit")
        .isFalse();
    stop.join(Duration.ofSeconds(5));
    assertThat(stop.isAlive()).isFalse();
  }

  /**
   * A flow that keeps an emit waiting for room (a held node at its inbox limit) is busy: a
   * change past the bound is dropped and told, and the watch's call returns; it does not wait.
   */
  @Test
  void pastTheBoundBehindAHeldEmitAChangeIsDroppedNotWaitedFor() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    h.start(node);
    var release = new java.util.concurrent.CountDownLatch(1);
    h.beforeEmit =
        () -> {
          try {
            release.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    for (int i = 0; i < FileWatch.MOST_WAITING; i++)
      h.on.accept(new FileChange(file("in/h-" + i + ".txt"), FileChange.Kind.CREATED, h.now()));
    Thread.sleep(FileWatch.ALARM_AFTER.toMillis() + 300); // the emit held past ALARM_AFTER
    Thread past =
        Thread.ofPlatform()
            .daemon()
            .start(() -> h.on.accept(new FileChange(file("in/past.txt"), FileChange.Kind.CREATED, h.now())));
    past.join(Duration.ofSeconds(2));
    assertThat(past.isAlive()).as("the watch's call returned").isFalse();
    assertThat(h.logLines)
        .anyMatch(
            l ->
                l.startsWith("warn: A change to files:in/past.txt was dropped: 10,000 changes already wait"));
    release.countDown();
    node.stop(h);
  }
}
