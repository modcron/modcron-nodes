// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The time limit with the server's own {@code NodeHost.timeHeldUp()}, found by name, and the test
 * harness holding the call up ({@code NodeHarness.holdUp}): the time the server says it held the
 * script up in line is left out, and nothing else. Skipped on a server without them, unless {@link
 * TimeHeldUpServer#REQUIRED} is set.
 */
class JsFunctionTimeHeldUpOnServerTest {
  static final Duration SOON = Duration.ofSeconds(20);
  static final int LIMIT = JsTestLimits.RUNAWAY_MILLIS;

  final AtomicReference<NodeHarness> harness = new AtomicReference<>();

  @BeforeEach
  void server() {
    TimeHeldUpServer.required();
  }

  @AfterEach
  void close() {
    ScriptStores.calling = null;
    NodeHarness h = harness.get();
    if (h != null) h.close();
  }

  NodeHarness start(String code) throws Exception {
    NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", code, "stores", List.of("s"), "timeoutMillis", LIMIT))
            .start();
    harness.set(h);
    return h;
  }

  /** As the store call begins: the server says it held the script up {@code inLine}, which really passes. */
  void heldUpAtTheStore(NodeHarness h, long inLine, boolean passes) {
    ScriptStores.calling =
        () -> {
          TimeHeldUpServer.holdUp(h, Duration.ofMillis(inLine));
          if (!passes) return;
          try {
            Thread.sleep(inLine);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
  }

  @Test
  void aScriptHeldUpLongerThanItsLimitEndsWell() throws Exception {
    NodeHarness h = start("store('s').get('k'); return message;");
    heldUpAtTheStore(h, 3L * LIMIT, true);
    h.send("{}");
    assertThat(h.next("out", SOON).payload().toString()).isEqualTo("{}");
  }

  @Test
  void anEndlessLoopNothingHoldsUpIsEndedAtItsLimitWithOneLook() throws Exception {
    NodeHarness h = start("for (;;) {} return message;");
    long looks = JsFunction.timeLimitLooks.get();
    long sent = System.nanoTime();
    h.send("{}");
    assertThat(h.nextError().error().what())
        .isEqualTo("The script ran longer than the time limit of " + LIMIT + " ms");
    assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sent)).isGreaterThanOrEqualTo(LIMIT);
    assertThat(JsFunction.timeLimitLooks.get() - looks).as("looks").isEqualTo(1);
  }

  @Test
  void anEndlessLoopHeldUpRunsItsWholeLimitBesideTheTimeHeldUp() throws Exception {
    NodeHarness h = start("store('s').get('k'); for (;;) {} return message;");
    long inLine = 2L * LIMIT;
    heldUpAtTheStore(h, inLine, false);
    long sent = System.nanoTime();
    h.send("{}");
    assertThat(h.nextError().error().what())
        .isEqualTo("The script ran longer than the time limit of " + LIMIT + " ms");
    assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sent))
        .as("its limit and the time it was held up")
        .isGreaterThanOrEqualTo(LIMIT + inLine);
  }
}
