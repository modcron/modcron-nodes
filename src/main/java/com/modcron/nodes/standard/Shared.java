// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * A resource that nodes of one type share (an executor, a script engine, a client) and that lives
 * only while somebody uses it. The first {@link #acquire} creates it, the last {@link #release}
 * closes it and drops the reference, and the next {@code acquire} makes a new one.
 *
 * <p>Why: when the server replaces this plugin it stops every node of the old plugin and then drops
 * the plugin's class loader. A thread or client kept in a static field would keep that loader
 * (about 3,000 classes, 18 MB of metaspace) alive for ever. With a {@code
 * Shared}, nothing is left behind once the last node has stopped.
 *
 * <p>Thread-safe: acquire and release are serialised, so a start and a stop on different threads
 * cannot close a resource another node has just acquired.
 */
final class Shared<T> {
  private final Supplier<T> create;
  private final Consumer<T> close;
  private final long lingerMillis;
  private T value;
  private int users;
  private Thread lingering;

  Shared(Supplier<T> create, Consumer<T> close) {
    this(create, close, 0);
  }

  /**
   * With a linger, the last release does not close at once but after the resource has been unused
   * for {@code lingerMillis}; a new acquire in between keeps it. For a resource that is costly to
   * make and is asked for in short bursts (a script engine for each draft check). The waiting
   * thread ends with the linger, so it keeps nothing for longer.
   */
  Shared(Supplier<T> create, Consumer<T> close, long lingerMillis) {
    this.create = create;
    this.close = close;
    this.lingerMillis = lingerMillis;
  }

  /** Takes a hold on the resource, creating it if nobody else holds it. Pair with release. */
  synchronized T acquire() {
    if (lingering != null) {
      lingering.interrupt();
      lingering = null;
    }
    if (users == 0 && value == null) {
      value = create.get();
    }
    users++;
    return value;
  }

  /** Gives a hold back; the last one closes the resource (after the linger, if there is one). */
  synchronized void release() {
    release(true);
  }

  /**
   * Gives a hold back. With {@code mayLinger} false the last one closes the resource at once, and
   * ends a linger that is running: a node that stops (a reset, a deploy, a plugin replacement)
   * leaves nothing behind, so the plugin's class loader can be freed. Only a
   * use that has no node to stop (a draft check, a simulated run) may linger.
   */
  synchronized void release(boolean mayLinger) {
    if (users == 0) {
      return;
    }
    if (--users == 0) {
      if (lingering != null && !mayLinger) {
        lingering.interrupt();
        lingering = null;
      }
      if (lingerMillis > 0 && mayLinger) {
        lingering = Thread.ofVirtual().unstarted(this::lingerThenClose);
        lingering.start();
      } else {
        closeNow();
      }
    }
  }

  private void lingerThenClose() {
    try {
      Thread.sleep(lingerMillis);
    } catch (InterruptedException e) {
      return; // acquired again
    }
    synchronized (this) {
      if (users == 0 && lingering == Thread.currentThread()) {
        lingering = null;
        closeNow();
      }
    }
  }

  /** Closes the resource now if nobody holds it (also ends a linger). For tests and shutdown. */
  synchronized void closeIdle() {
    if (users == 0) {
      if (lingering != null) {
        lingering.interrupt();
        lingering = null;
      }
      closeNow();
    }
  }

  private void closeNow() {
    T v = value;
    value = null;
    if (v == null) {
      return;
    }
    try {
      close.accept(v);
    } catch (RuntimeException ignored) {
      // Already closed or failing to close: nothing more to do, the reference is dropped.
    }
  }

  /** The resource if somebody holds it now, else null (for tests). */
  synchronized T current() {
    return value;
  }

  /**
   * A single-thread timer, shut down with its last user; the tasks still waiting are dropped.
   * Cancelled tasks leave the queue at once.
   */
  static Shared<java.util.concurrent.ScheduledThreadPoolExecutor> timer(String threadName) {
    return new Shared<>(
        () -> {
          var e =
              new java.util.concurrent.ScheduledThreadPoolExecutor(
                  1,
                  r -> {
                    Thread t = new Thread(r, threadName);
                    t.setDaemon(true);
                    return t;
                  });
          e.setRemoveOnCancelPolicy(true);
          return e;
        },
        java.util.concurrent.ScheduledThreadPoolExecutor::shutdownNow);
  }

  /** A single node's hold: take it at start, give it back at stop, each at most once. */
  static final class Hold<T> {
    private final Shared<T> shared;
    private T held;

    Hold(Shared<T> shared) {
      this.shared = shared;
    }

    /** Takes the hold if not held yet and returns the resource. */
    synchronized T take() {
      if (held == null) {
        held = shared.acquire();
      }
      return held;
    }

    synchronized void drop() {
      if (held != null) {
        held = null;
        shared.release(false);
      }
    }
  }
}
