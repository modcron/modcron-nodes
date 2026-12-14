// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.time.Duration;

/**
 * The wait for working memory in a JVM forked to check a node on the smallest heap. These checks
 * accept a result or a refusal in words, so the node's full wait ({@link WorkWait#WAIT}, 30 s) only
 * makes a refusal come later: a case that is refused waited 30 s for nothing, each time. Five
 * seconds still lets a second large message wait for the first to give its memory back.
 */
final class ForkedWait {
  /** What a forked check's nodes ask for. */
  static final Duration ASKED = Duration.ofSeconds(5);

  private ForkedWait() {}

  /** Called first in the forked JVM's {@code main}. */
  static void shorten() {
    WorkWait.asked = ASKED;
  }
}
