// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

/**
 * The time limits JS Function tests set explicitly. The product default (1000 ms) is for
 * production; a test that is not about the time limit must not depend on it, because the first
 * script on a loaded build host also pays for the engine warming up.
 */
final class JsTestLimits {
  private JsTestLimits() {}

  /** For every test that does not test the time limit: far beyond any load, never reached. */
  static final int GENEROUS_MILLIS = 30_000;

  /**
   * For a test that stops a script which never ends ({@code while(true){}}): short, so the test is
   * quick. Load cannot change the result, only how long the script runs before it is stopped.
   */
  static final int RUNAWAY_MILLIS = 300;

  /**
   * For a test of a runaway script that must first get to do some work (for example to print more
   * than its budget): long enough for that on a loaded host, the script still never ends.
   */
  static final int RUNAWAY_WITH_WORK_MILLIS = 2_000;
}
