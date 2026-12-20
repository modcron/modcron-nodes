// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * HTTP Request reading a JSON answer on the smallest server (a JVM of 128 MB with the image's
 * collector, the smallest server's shares): a local server answers a GET with a list of small
 * records ({@code [{"i":1,"v":"ab"},…]}) of the size given in MB. The value's memory is counted
 * from the answer once it is in: with no room, or over the Largest JSON answer setting, the answer
 * is kept as text by the error output; the request has been carried out, so it is never refused.
 * Never an exit. Run by {@link TransformSmallHeapMain}.
 */
class HttpRequestSmallHeapTest {
  /** The calls of the last run that reached the local server. */
  static int received() {
    return TransformSmallHeapTest.lastOut
        .lines()
        .filter(l -> l.startsWith("requests received: "))
        .mapToInt(l -> Integer.parseInt(l.substring("requests received: ".length()).strip()))
        .findFirst()
        .orElseThrow();
  }

  @Test
  void aJsonAnswerOfThreeQuartersOfAMbGivesAValueEvenTwiceAtOnceByDefault() throws Exception {
    // 0.75 MB twice at once, with the default: a value each, as the help states for the smallest
    // server once it has run a while
    TransformSmallHeapTest.allResults(TransformSmallHeapTest.run("http-json", "0.75", "2"));
    assertThat(received()).isEqualTo(2);
  }

  @Test
  void aJsonAnswerOverTheSettingIsKeptAsTextOnTheErrorOutput() throws Exception {
    List<String> lines = TransformSmallHeapTest.run("http-json", "1", "1", "0.5");
    assertThat(lines)
        .singleElement(org.assertj.core.api.InstanceOfAssertFactories.STRING)
        .contains("more than Largest JSON answer")
        .contains("request was carried out");
    assertThat(received()).isEqualTo(1);
  }

  @Test
  void largeJsonAnswersEndInAResultOrWordsNeverAnExit() throws Exception {
    // an answer over what a value can have here is text on the error output, never refused
    // the default too: there the server's room alone decides
    for (String[] c :
        new String[][] {
          // 1 MB alone and twice at once: values before the help followed a server that has run
          // a while; kept as text there
          {"1", "1"}, {"1", "2"}, {"3", "1", "10"}, {"9.9", "1"}, {"5", "2"}, {"3", "2", "3"}
        }) {
      String[] args = new String[c.length + 1];
      args[0] = "http-json";
      System.arraycopy(c, 0, args, 1, c.length);
      List<String> lines = TransformSmallHeapTest.run(args);
      for (String l : lines)
        if (!l.startsWith("result: "))
          assertThat(l).contains("kept as text at body").contains("request was carried out");
    }
  }

  /**
   * An answer of lists of lists takes about three times what small records of its size take:
   * counted from its text once it is in; when the server has no room for that, the answer is kept
   * as text on the error output, never refused after the request has gone.
   */
  @Test
  void aNestedAnswerTheServerHasNoRoomForIsKeptAsText() throws Exception {
    List<String> lines = TransformSmallHeapTest.run("http-json-nested", "0.9");
    assertThat(lines)
        .singleElement(org.assertj.core.api.InstanceOfAssertFactories.STRING)
        .contains("as a value needs")
        .contains("kept as text at body")
        .contains("request was carried out");
    assertThat(received()).isEqualTo(1);
    TransformSmallHeapTest.allResults(TransformSmallHeapTest.run("http-json-nested", "0.2"));
    TransformSmallHeapTest.run("http-json-nested", "0.4", "2");
  }
}
