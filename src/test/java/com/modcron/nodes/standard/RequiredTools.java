// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Tests that need a tool on the PATH (age, ssh-keygen) skip without it, saying so; with the
 * environment variable {@code MODCRON_TEST_REQUIRE_SERVERS=1} they fail instead, naming the tool (a
 * nightly that must not pass without them).
 */
final class RequiredTools {
  private RequiredTools() {}

  /** The failure's words when the tools are required and one is missing; else null. */
  static String missing(String tools, boolean present, String requireServers) {
    if (present || !"1".equals(requireServers)) return null;
    return tools + " not on the PATH (MODCRON_TEST_REQUIRE_SERVERS=1)";
  }

  /** Skips the running test, saying why, when the tools are not there; fails instead when they are required. */
  static void need(String tools, boolean present, String skipped) {
    String m = missing(tools, present, System.getenv("MODCRON_TEST_REQUIRE_SERVERS"));
    if (m != null) throw new AssertionError(m);
    assumeTrue(present, skipped);
  }
}
