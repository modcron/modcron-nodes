// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The alarm that says a drop and the connection: at most 200 characters, cut in the drop's words. */
class MqttInWithLinkTest {

  static final String LINK = "not connected to the broker since 01:46 UTC";

  @Test
  void aShortDropKeepsAllItsWordsAndTheClosingOnce() {
    assertThat(MqttIn.withLink("1 message on t/# dropped since 01:47 UTC (see the node log)", LINK))
        .isEqualTo(
            "1 message on t/# dropped since 01:47 UTC; not connected to the broker since 01:46 UTC"
                + " (see the node log)");
  }

  @Test
  void aLongDropIsCutAtAWordAndTheLinkPartAndTheClosingStayWhole() {
    String drop = "word ".repeat(60).strip() + " (see the node log)";
    String text = MqttIn.withLink(drop, LINK);
    assertThat(text)
        .hasSizeLessThanOrEqualTo(200)
        .endsWith("\u2026; " + LINK + " (see the node log)")
        .startsWith("word word");
    String kept = text.substring(0, text.indexOf('\u2026'));
    assertThat(kept).as("cut at a word").endsWith("word");
  }

  @Test
  void aDropCutBeforeIsCutAgainAtAWord() {
    String drop = "1 message on t/# lost when the broker connection dropped: read, not yet tak\u2026";
    assertThat(MqttIn.withLink(drop, LINK))
        .startsWith("1 message on t/# lost when the broker connection dropped: read, not yet\u2026; ")
        .endsWith(LINK + " (see the node log)");
  }
}
