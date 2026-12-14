// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

/**
 * Whether this test run is a full one ({@code -Dfull}, as before a release) or the default, quick
 * run: a test that repeats to catch a rare race runs all its rounds in a full run and a quarter of
 * them in the quick run (README, Build).
 */
final class FullRun {
  /** {@code -Dfull} given (Maven passes its properties to the test JVMs). */
  static final boolean FULL = Boolean.getBoolean("full");

  private FullRun() {}

  /** All {@code rounds} in a full run, a quarter of them (at least one) in the quick run. */
  static int rounds(int rounds) {
    return FULL ? rounds : Math.max(1, rounds / 4);
  }
}
