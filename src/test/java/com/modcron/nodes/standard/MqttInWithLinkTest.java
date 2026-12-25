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

  /** A drop and the link of exactly 200 characters together is said whole, not cut. */
  @Test
  void aDropThatFitsToTheLastCharacterIsNotCut() {
    String tail = "; " + LINK + " (see the node log)";
    String d = "x".repeat(200 - tail.length());
    assertThat(MqttIn.withLink(d + " (see the node log)", LINK)).isEqualTo(d + tail).hasSize(200);
  }

  /**
   * The cut leaves one character for the ellipsis: with a space exactly where the room ends, the
   * text is still at most 200 characters.
   */
  @Test
  void aCutWhereTheRoomEndsStillLeavesRoomForTheEllipsis() {
    String tail = "; " + LINK + " (see the node log)";
    int room = 200 - tail.length();
    String drop = "x".repeat(room) + " " + "y".repeat(40) + " (see the node log)";
    String text = MqttIn.withLink(drop, LINK);
    assertThat(text).hasSize(200).endsWith("\u2026" + tail);
  }

  /** A server that refused the connection is said as such, not as a broker not reached. */
  @Test
  void theLinkPartOfAServerWithoutRoomForTheConnectionSaysSo() {
    var refused =
        new MqttShared.Retry(0, 1000, "refused", 3, java.time.Instant.parse("2026-12-05T12:30:00Z"), true);
    assertThat(MqttIn.linkPart(refused)).isEqualTo("this server has no room for the connection");
    var notReached =
        new MqttShared.Retry(0, 1000, "no answer", 3, java.time.Instant.parse("2026-12-05T12:30:00Z"));
    assertThat(MqttIn.linkPart(notReached)).isEqualTo("not connected to the broker since 12:30 UTC");
    var flapping = new MqttShared.Retry(2, 1000, "dropped", 0, null);
    assertThat(MqttIn.linkPart(flapping)).isEqualTo("the broker drops the connection again and again");
  }
}
