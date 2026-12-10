// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * HTTP Request reading a JSON answer on the smallest server (a JVM of 128 MB with the image's
 * collector, the smallest server's shares): a local server answers a GET with a list of small
 * records ({@code [{"i":1,"v":"ab"},…]}) of the size given in MB. Each ends in a result or words,
 * never an exit; words say the request was received. Run by {@link TransformSmallHeapMain}.
 */
class HttpRequestSmallHeapTest {
  static void receivedInWords(List<String> lines) {
    for (String l : lines)
      if (!l.startsWith("result: "))
        assertThat(l).contains("The server answered 200").contains("request was received");
  }

  @Test
  void aLargeJsonAnswerIsAResultOrWords() throws Exception {
    receivedInWords(TransformSmallHeapTest.run("http-json", "3"));
    receivedInWords(TransformSmallHeapTest.run("http-json", "5"));
    receivedInWords(TransformSmallHeapTest.run("http-json", "9.9"));
    receivedInWords(TransformSmallHeapTest.run("http-json", "3", "2"));
  }

  @Test
  void aJsonAnswerOfOneMbStillGivesAValueTwiceAtOnce() throws Exception {
    TransformSmallHeapTest.allResults(TransformSmallHeapTest.run("http-json", "1", "2"));
  }
}
