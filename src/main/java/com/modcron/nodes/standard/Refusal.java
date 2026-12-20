// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.HttpReply;
import com.modcron.node.Logger;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Tells a refusal that is "never" (more than this server can ever give one node: asking again
 * with the same value is refused for ever) from one that is "not now" (other nodes hold the
 * working memory), and says "never" to the sender of a JSON body: HTTP 413.
 *
 * <p>The Node API this module is built on does not tell them apart, so it is told by the engine's
 * own words ({@link #EVER}), pinned to the real engine by {@code RefusalPhraseTest}. When the
 * module moves to a Node API that does ({@code Overloaded.never()}), {@link #never} is the one
 * place to change.
 */
final class Refusal {

  /** The engine's words for an ask larger than it can ever give one node. */
  static final String EVER = "can ever give one node";

  /** The code of the error body a sender of a body that can never fit is answered with. */
  static final String CODE = "can-never-fit";

  private Refusal() {}

  /**
   * Whether the server can never give this much to one node: it says so in its words (the engine's
   * own split between "not now" and "never"), or the value is larger than the whole heap.
   *
   * @param needs what the value asked for, in bytes
   */
  static boolean never(Overloaded e, long needs) {
    String said = e.getMessage();
    return (said != null && said.contains(EVER)) || needs > Runtime.getRuntime().maxMemory();
  }

  /** {@link #never} for a refusal of the working memory a JSON text's value needs ({@link Json#treeNeed}). */
  static boolean neverFor(Overloaded e, String text) {
    return never(e, Json.treeNeed(text));
  }

  /** What a sender is told whose body can never fit. */
  static final String BODY_WORDS =
      "This body can never fit this server: it needs more working memory than the server can ever"
          + " give one node. Send a smaller body.";

  /**
   * What a client is told when its message can never fit, in the close reason (at most 123 bytes).
   * The code stays 1013: the Node API this module is built on allows no 1009 (message too big);
   * when it does, the close in WebSocket In is the one line to change.
   */
  static final String CLOSE_REASON = "This message can never fit this server: send a smaller message";

  /** The answer to a body that can never fit: 413 with the words, no {@code Retry-After}. */
  static HttpReply neverFits() {
    String body =
        "{\"error\":{\"code\":\"" + CODE + "\",\"message\":\"" + BODY_WORDS + "\"}}";
    return new HttpReply(
        413,
        Map.of("Content-Type", "application/json"),
        body.getBytes(StandardCharsets.UTF_8));
  }

  /**
   * The answer to a JSON body the server has no room to read: 413 when it can never fit, else the
   * busy answer (503 with {@code Retry-After}). The node log gets the full reason either way.
   *
   * @param text the body, whose need is counted again only here, on a refusal
   */
  static HttpReply forBody(FlowBusy busy, Logger log, Overloaded e, String text) {
    HttpReply answer = busy.answer(log, e);
    return neverFor(e, text) ? neverFits() : answer;
  }
}
