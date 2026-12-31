// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.testing.NodeHarness;
import java.lang.reflect.Method;
import java.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;

/**
 * Whether the server these tests run on has {@code NodeHost.timeHeldUp()} and the test harness its
 * {@code holdUp}: the plugin's tests are built for an older Node API, so both are reached by name.
 * Where either is missing a test that needs it is skipped, saying so; with the system property
 * {@code modcron.time-held-up.required=true} it fails instead, so a run on a server that should
 * have them cannot pass by skipping (a renamed call would otherwise go unseen).
 */
final class TimeHeldUpServer {
  private TimeHeldUpServer() {}

  static final String REQUIRED = "modcron.time-held-up.required";

  private static final Method HOLD_UP = holdUp();

  private static Method holdUp() {
    try {
      return NodeHarness.class.getMethod("holdUp", Duration.class);
    } catch (NoSuchMethodException e) {
      return null;
    }
  }

  /** Skips the calling test, or fails it under {@link #REQUIRED}, unless the server has both. */
  static void required() {
    String missing =
        !TimeHeldUp.present()
            ? "this run's Node API has no NodeHost." + TimeHeldUp.NAME + "()"
            : HOLD_UP == null ? "this run's test harness has no NodeHarness.holdUp(Duration)" : null;
    if (missing == null) return;
    if (Boolean.getBoolean(REQUIRED)) {
      Assertions.fail(missing + ", and " + REQUIRED + " is set");
    }
    Assumptions.abort(missing);
  }

  /** Every handler call under way in {@code h} is held up by {@code by} more. */
  static void holdUp(NodeHarness h, Duration by) {
    try {
      HOLD_UP.invoke(h, by);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }
}
