// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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

  /** What to do comes first and stays whole: only the end of the text is cut, however long the topic. */
  @Test
  void whatToDoAboutAMessageTooLargeComesFirstAndIsNeverCut() {
    java.time.Instant since = java.time.Instant.parse("2026-01-01T12:34:00Z");
    String topic = "plant/" + "x".repeat(300);
    assertThat(MqttIn.neverAlarm(1, topic, since))
        .startsWith("See the node log for what to change: 1 message on plant/x")
        .hasSize(200);
    assertThat(MqttIn.withLink(MqttIn.neverAlarm(1, topic, since), LINK))
        .startsWith("See the node log for what to change: 1 message on")
        .endsWith("\u2026; " + LINK)
        .hasSizeLessThanOrEqualTo(200);
    String notRead =
        MqttReadGate.notRead(
                30 << 20, topic, "no room (30 MB; the setting modcron.connections.memory)",
                MqttReadGate.Room0.NOW_OTHERS)
            .words;
    assertThat(MqttIn.notReadAlarm(notRead))
        .startsWith(
            "If this lasts, raise the connections memory (modcron.connections.memory):"
                + " a message of 30 MB on plant/x")
        .hasSize(200);
  }

  /** Where more connections memory would not help, the alarm does not ask for it. */
  @Test
  void aMessageNotReadForAnotherReasonDoesNotAskForConnectionsMemory() {
    String words =
        MqttReadGate.notRead(300_000, "plant/e", "this connection was ending", MqttReadGate.Room0.ENDING)
            .words;
    assertThat(MqttIn.notReadAlarm(words))
        .startsWith("A message of ")
        .endsWith(" on plant/e was not read: this connection was ending (see the node log)");
  }

  /** Two drops in one alarm send the reader to the node log once. */
  @Test
  void twoDropsInOneAlarmNameTheNodeLogOnce() {
    assertThat(MqttIn.withLink("See the node log for what to change: 1 message on t/# dropped", LINK))
        .isEqualTo("See the node log for what to change: 1 message on t/# dropped; " + LINK);
  }

  /** It is this server that keeps the node from connecting, but not for want of room. */
  @ParameterizedTest
  @ValueSource(
      strings = {MqttShared.STORE_HELD, MqttShared.STORE_NOT_SET_ASIDE + "No space left on device"})
  void whileItWaitsForTheMessagesOnDiskTheShortFormSaysNotConnected(String why) {
    var waits = new MqttShared.Retry(0, 1000, why, 0, null, true);

    assertThat(MqttIn.linkPart(waits)).isEqualTo("not connected to the broker");
  }
}
