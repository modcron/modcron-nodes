// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SharedTest {

  @Test
  void theLastReleaseClosesAndTheNextAcquireMakesANewOne() {
    var made = new AtomicInteger();
    var closed = new AtomicInteger();
    var shared =
        new Shared<Object>(() -> "r" + made.incrementAndGet(), v -> closed.incrementAndGet());
    assertThat(shared.current()).isNull();
    assertThat(shared.acquire()).isEqualTo("r1");
    assertThat(shared.acquire()).isEqualTo("r1");
    shared.release();
    assertThat(closed.get()).isZero();
    shared.release();
    assertThat(closed.get()).isEqualTo(1);
    assertThat(shared.current()).isNull();
    shared.release(); // an extra release changes nothing
    assertThat(closed.get()).isEqualTo(1);
    assertThat(shared.acquire()).isEqualTo("r2");
  }

  @Test
  void aNodesHoldIsTakenAndDroppedOnce() {
    var closed = new AtomicInteger();
    var shared = new Shared<Object>(Object::new, v -> closed.incrementAndGet());
    var hold = new Shared.Hold<>(shared);
    var same = hold.take();
    assertThat(hold.take()).isSameAs(same);
    hold.drop();
    hold.drop();
    assertThat(closed.get()).isEqualTo(1);
  }

  @Test
  void concurrentStartsAndStopsNeverUseAClosedResource() throws Exception {
    var live = new AtomicInteger();
    var bad = new AtomicInteger();
    var shared =
        new Shared<AtomicInteger>(
            () -> {
              live.incrementAndGet();
              return new AtomicInteger(1);
            },
            v -> {
              v.set(0);
              live.decrementAndGet();
            });
    var pool = java.util.concurrent.Executors.newFixedThreadPool(8);
    var futures = new java.util.ArrayList<java.util.concurrent.Future<?>>();
    for (int t = 0; t < 8; t++) {
      futures.add(
          pool.submit(() -> {
            for (int i = 0; i < 20_000; i++) {
              var r = shared.acquire();
              if (r.get() != 1) {
                bad.incrementAndGet();
              }
              shared.release();
            }
          }));
    }
    for (var f : futures) {
      f.get();
    }
    pool.shutdown();
    assertThat(bad.get()).isZero();
    assertThat(live.get()).isZero();
    assertThat(shared.current()).isNull();
  }

  @Test
  void aTimerEndsItsThreadWithItsLastUser() throws Exception {
    var timer = Shared.timer("modcron-test-timer");
    var e = timer.acquire();
    e.schedule(() -> {}, 60, java.util.concurrent.TimeUnit.SECONDS).cancel(false);
    assertThat(e.getQueue()).isEmpty();
    e.submit(() -> {}).get();
    timer.release();
    assertThat(e.isShutdown()).isTrue();
    assertThat(e.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void aLingeringResourceSurvivesABurstAndClosesWhenIdleForTheLinger() throws Exception {
    var made = new AtomicInteger();
    var closed = new AtomicInteger();
    var shared =
        new Shared<Object>(() -> "r" + made.incrementAndGet(), v -> closed.incrementAndGet(), 300);
    for (int i = 0; i < 5; i++) {
      shared.acquire();
      shared.release();
    }
    assertThat(made.get()).isEqualTo(1);
    assertThat(closed.get()).isZero();
    long end = System.currentTimeMillis() + 5000;
    while (closed.get() == 0 && System.currentTimeMillis() < end) {
      Thread.sleep(25);
    }
    assertThat(closed.get()).isEqualTo(1);
    assertThat(shared.current()).isNull();
    shared.acquire();
    assertThat(made.get()).isEqualTo(2);

    // A hold taken during the linger cancels the close.
    shared.release();
    shared.acquire();
    Thread.sleep(600);
    assertThat(closed.get()).isEqualTo(1);
    shared.release();
    shared.closeIdle();
    assertThat(closed.get()).isEqualTo(2);
  }
}
