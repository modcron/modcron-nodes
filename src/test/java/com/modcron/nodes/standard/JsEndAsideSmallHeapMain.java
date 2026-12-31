// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.management.ObjectName;

/**
 * Run in a JVM of its own, with native memory tracking on, by {@link JsEndAsideSmallHeapTest}: one
 * JS Function with {@code <workers>} workers on the shares a server of this heap has, each script
 * on a thread of its own, each ended by its time limit while it stands in a store call that no
 * interrupt ends (a disk that hangs). Every one of those closes then waits on a thread of its own. It prints:
 *
 * <ul>
 *   <li>{@code before: <threads> threads, <committed> KB} of the JVM's thread memory;
 *   <li>{@code stood: <threads> threads, <committed> KB, closes aside then: <n>} once every script
 *       stands (the scripts' own threads included); n is the closes already begun then, on a host
 *       slow to start the scripts, which the figures below leave out;
 *   <li>{@code standing: <n>, closes aside: <n>, closer threads: <n>} once all stand ended;
 *   <li>{@code during: <threads> threads, <committed> KB, <KB> KB a closer, over <64 − n> closes}
 *       (from {@code stood});
 *   <li>{@code ended in words: <n> of <workers>} once the calls are let go;
 *   <li>{@code after: <threads> threads, <committed> KB, closes aside <n>, closer threads <n>}.
 * </ul>
 */
public final class JsEndAsideSmallHeapMain {
  private JsEndAsideSmallHeapMain() {}

  /**
   * Long enough for every script to reach the stand-in before the first is ended on a host that is
   * slow to start 64 threads, so the threads the scripts stand on are normally counted apart from
   * the closes'. Closes that begin before all stand are counted and left out of the figures.
   */
  static final int LIMIT_MILLIS = 5_000;

  record Threads(int count, long committedKb) {}

  private static final Pattern THREAD =
      Pattern.compile("Thread \\(reserved=\\d+KB, committed=(\\d+)KB\\)\\s*\\n\\s*\\(threads #(\\d+)\\)");

  /** The JVM's own count of its threads and their committed memory (stacks included). */
  static Threads threads() throws Exception {
    String summary =
        (String)
            ManagementFactory.getPlatformMBeanServer()
                .invoke(
                    new ObjectName("com.sun.management:type=DiagnosticCommand"),
                    "vmNativeMemory",
                    new Object[] {new String[] {"summary"}},
                    new String[] {String[].class.getName()});
    Matcher m = THREAD.matcher(summary);
    if (!m.find()) throw new IllegalStateException("no thread line in: " + summary);
    return new Threads(Integer.parseInt(m.group(2)), Long.parseLong(m.group(1)));
  }

  static long closerThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().equals(JsFunction.CLOSER) && t.isAlive())
        .count();
  }

  static void await(String what, BooleanSupplier b) throws InterruptedException {
    long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
    while (!b.getAsBoolean()) {
      if (System.nanoTime() > end) throw new IllegalStateException("not within 60 s: " + what);
      Thread.sleep(10);
    }
  }

  public static void main(String[] args) throws Exception {
    int workers = Integer.parseInt(args[0]);
    AtomicInteger standing = new AtomicInteger();
    CountDownLatch go = new CountDownLatch(1);
    ScriptStores.calling =
        () -> {
          standing.incrementAndGet();
          boolean interrupted = false;
          while (true) {
            try {
              go.await();
              break;
            } catch (InterruptedException e) {
              interrupted = true;
            }
          }
          if (interrupted) Thread.currentThread().interrupt();
        };
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(
                Map.of(
                    "code", "store('s').put('k', 1); return message;",
                    "stores", List.of("s"),
                    "timeoutMillis", LIMIT_MILLIS))
            // each script on a thread of its own: the stand-in wait above holds the script's thread,
            // and on shared threads that take turns a script standing there keeps its turn, so the
            // others would wait in line and never reach it; this row is about the closes' threads.
            // The engine gives out at most 64 threads of their own by default (its own-threads
            // setting), the workers asked for here: a script beyond that would take a turn again.
            // Workers and own thread in one setting: the harness's workers() rebuilds the settings
            // without the own thread, and engineSettings() replaces a workers() given before it.
            .engineSettings(
                new com.modcron.engine.configuration.EngineSettings(
                    null, null, null, null, null, workers, null, null, null,
                    com.modcron.engine.configuration.EngineSettings.OWN_THREAD_ALWAYS))
            .serverMemory()
            .start()) {
      Threads before = threads();
      System.out.println("before: " + before.count() + " threads, " + before.committedKb() + " KB");
      for (int i = 0; i < workers; i++) h.send(h.message("{}"));
      await("every script stands", () -> standing.get() == workers);
      Threads stood = threads();
      int asideThen = JsFunction.closesAside.get();
      System.out.println(
          "stood: " + stood.count() + " threads, " + stood.committedKb() + " KB, closes aside then: " + asideThen);
      await("every script stands, ended", () -> JsFunction.closesAside.get() == workers);
      System.out.println(
          "standing: " + standing.get() + ", closes aside: " + JsFunction.closesAside.get() + ", closer threads: " + closerThreads());
      Threads during = threads();
      int measured = workers - asideThen; // the closes that began after the look at "stood"
      System.out.println(
          "during: " + during.count() + " threads, " + during.committedKb() + " KB, "
              + (measured > 0 ? (during.committedKb() - stood.committedKb()) / measured : 0)
              + " KB a closer, over " + measured + " closes");
      go.countDown();
      int words = 0;
      for (int i = 0; i < workers; i++) {
        Message err = h.next("error", Duration.ofSeconds(60));
        if (err.error().what().startsWith("The script ran longer than the time limit of " + LIMIT_MILLIS + " ms")) words++;
      }
      System.out.println("ended in words: " + words + " of " + workers);
      await("no close left", () -> JsFunction.closesAside.get() == 0 && closerThreads() == 0);
      Threads after = threads();
      System.out.println(
          "after: " + after.count() + " threads, " + after.committedKb() + " KB, closes aside "
              + JsFunction.closesAside.get() + ", closer threads " + closerThreads());
    } finally {
      ScriptStores.calling = null;
      go.countDown();
    }
  }
}
