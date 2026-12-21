// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * A message that is more than all the inboxes may hold, sent to HTTP In, HTTP Stream In (a whole
 * body) or WebSocket In on a server of 512 MB (the engine on the server's own shares): the sender
 * is told it can never be taken (HTTP 413 without {@code Retry-After}, the close in WebSocket In
 * with the words of {@link Refusal#CLOSE_REASON}), not to try again, whatever the shape: small
 * JSON records, one long JSON text, one plain text. The engine's words are in the node log, not in
 * the answer. A message that is taken is taken. Inputs: {@link TriggerJsonSmallHeapMain}.
 */
class DoorNeverEmitTest {
  /** More than all the inboxes may hold at 512 MB, less than the parse reserve refuses. */
  static final long THREE_MB = 3 << 10;

  /** All the inboxes may hold 2 MB (a server's setting): a 3 MB message can never be taken. */
  static final String INBOXES = "inboxes:" + (2 << 20);

  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({
    "http-in, records",
    "http-in, text",
    "http-in, plain-text",
    "http-stream-in, records",
    "http-stream-in, text",
    "http-stream-in, plain-text"
  })
  void anHttpDoorAnswers413ForAMessageThatCanNeverBeTaken(String node, String shape)
      throws Exception {
    List<String> said = TriggerJsonSmallHeapTest.run(node, shape, THREE_MB, "log", INBOXES);
    assertThat(said).hasSize(3);
    assertThat(said.get(0))
        .startsWith("answered 413 ")
        .contains("can-never-fit")
        .doesNotContain("try again", "inbox", "in memory", "larger than", "send a smaller one");
    assertThat(said.get(1)).isEqualTo("out 0");
    assertThat(said.get(2)).as("the engine's words are in the node log").isEqualTo("log never 1");
  }

  @ParameterizedTest(name = "ws-in {0}")
  @CsvSource({"records", "text", "plain-text"})
  void webSocketInClosesForAMessageThatCanNeverBeTaken(String shape) throws Exception {
    List<String> said = TriggerJsonSmallHeapTest.run("ws-in", shape, THREE_MB, "log", INBOXES);
    assertThat(said).containsExactly("closed 1013", "out 0", "log never 1");
  }

  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({
    "http-in, plain-text",
    "http-in, records",
    "http-stream-in, plain-text",
    "http-stream-in, records",
    "ws-in, plain-text",
    "ws-in, records"
  })
  void aSmallMessageIsTaken(String node, String shape) throws Exception {
    List<String> said = TriggerJsonSmallHeapTest.run(node, shape, 20, "log", INBOXES);
    assertThat(said).last().isEqualTo("log never 0");
    assertThat(said).contains("out 1");
  }
}
