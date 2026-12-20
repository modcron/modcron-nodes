// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * TCP Request with its answer as bytes, at the smallest heap a server is supported with (128 MB):
 * a device's answer of the largest frame a setting allows (16 MB), two nodes at once, becomes the
 * attachment in counted working memory without a copy, or is refused in words; never an exit. Each
 * runs in a JVM of its own with the heap, collector and options of the server image ({@link
 * SmallHeapMain} checks them with {@code ServerJvm.requireImageCollector()}).
 */
class TcpRequestSmallHeapTest {
  @Test
  void twoAnswersOfTheLargestFrameAtOnceAt128MbAreAttachedOrRefusedInWords() throws Exception {
    assertThat(SmallHeapTest.run("tcp-request", 16L << 20))
        .allMatch(l -> l.equals("read") || l.startsWith("refused: "));
  }

  @Test
  void oneAnswerOfFourMbAt128MbIsAttached() throws Exception {
    assertThat(SmallHeapTest.run("tcp-request-alone", 4L << 20)).containsExactly("read");
  }
}
