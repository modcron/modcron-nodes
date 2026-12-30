// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.HttpReply;
import com.modcron.node.Logger;
import com.modcron.node.Overloaded;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Tells a refusal that is "never" (more than this server can ever give one node: asking again
 * with the same value is refused for ever) from one that is "not now" (other nodes hold the
 * working memory), and says "never" to the sender of a JSON body: HTTP 413.
 *
 * <p>A server whose Node API has {@code Overloaded.never()} (0.21 and later) says it itself: it is
 * read through a call that is looked up once and is absent on an older server. Where it is absent,
 * the engine's own words ({@link #EVER}) and the size of the heap tell it; those words are pinned to
 * the real engine by {@code RefusalPhraseTest}. This module is built on Node API 0.19, which has
 * no {@code never()}, so it is not called directly.
 */
final class Refusal {

  /** The engine's words for an ask larger than it can ever give one node. */
  static final String EVER = "can ever give one node";

  /** The code of the error body a sender of a body that can never fit is answered with. */
  static final String CODE = "can-never-fit";

  /** The reader for each class of refusal, looked up once per class. */
  private static final ClassValue<Predicate<Overloaded>> READERS =
      new ClassValue<>() {
        @Override
        protected Predicate<Overloaded> computeValue(Class<?> type) {
          return reader(type);
        }
      };

  /** Reads {@code Overloaded.never()} where this server has it; says "not known" where it has not. */
  private static final Predicate<Overloaded> ENGINE = e -> READERS.get(e.getClass()).test(e);

  private Refusal() {}

  /**
   * A reader of the {@code never()} of {@code api}, looked up once. Where {@code api} has no such
   * public method, or it fails, the reader says false (not known). A parameter so that a test can
   * stand in for a server with and without the method.
   */
  static Predicate<Overloaded> reader(Class<?> api) {
    final Method method;
    try {
      Method found = api.getMethod("never");
      method = found.getReturnType() == boolean.class ? found : null;
    } catch (NoSuchMethodException | SecurityException e) {
      return refusal -> false;
    }
    if (method == null) {
      return refusal -> false;
    }
    return refusal -> {
      try {
        return api.isInstance(refusal) && Boolean.TRUE.equals(method.invoke(refusal));
      } catch (ReflectiveOperationException | RuntimeException e) {
        return false;
      }
    };
  }

  /**
   * Whether the server can never give this much to one node: it says so in its words (the engine's
   * own split between "not now" and "never"), or the value is larger than the whole heap.
   *
   * @param needs what the value asked for, in bytes
   */
  static boolean never(Overloaded e, long needs) {
    return never(e, needs, ENGINE);
  }

  /** Whether the server itself says this refusal is never (false where it has no way to say). */
  static boolean says(Overloaded e) {
    return ENGINE.test(e);
  }

  /** Whether it is the server's never for working memory, by its words, and not the inboxes'. */
  static boolean ofWorkingMemory(Overloaded e) {
    String said = e.getMessage();
    return said != null && said.contains(EVER);
  }

  /** {@link #never(Overloaded, long)} with the engine's own word read by {@code engine}. */
  static boolean never(Overloaded e, long needs, Predicate<Overloaded> engine) {
    if (engine.test(e)) {
      return true;
    }
    return ofWorkingMemory(e) || needs > Runtime.getRuntime().maxMemory();
  }

  /** {@link #never} for a refusal of the working memory a JSON text's value needs ({@link Json#treeNeed}). */
  static boolean neverFor(Overloaded e, String text) {
    return never(e, Json.treeNeed(text));
  }

  /**
   * What a sender is told whose body can never fit. It names no limit: it may be the working memory
   * or the inboxes, and the sender can change neither; the node log says which.
   */
  static final String BODY_WORDS =
      "This body can never fit this server. Send a smaller body.";

  /** What a client is told when its message can never fit, in the close reason (at most 123 bytes). */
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
   * The answer to a message the flow refused at the emit: 413 when the message alone is more than
   * the server's inboxes can ever hold (the engine says so), else the busy answer. The node log
   * gets the engine's words either way, in the never line or the busy line.
   */
  static HttpReply forEmit(FlowBusy busy, Logger log, Overloaded e) {
    if (never(e, 0)) {
      busy.noteNever(log, e);
      return neverFits();
    }
    return busy.answer(log, e);
  }

  /**
   * The answer to a JSON body the server has no room to read: 413 when it can never fit, else the
   * busy answer (503 with {@code Retry-After}). The node log gets the full reason either way, in
   * the never line or the busy line.
   *
   * @param text the body, whose need is counted again only here, on a refusal
   */
  static HttpReply forBody(FlowBusy busy, Logger log, Overloaded e, String text) {
    if (neverFor(e, text)) {
      busy.noteNever(log, e);
      return neverFits();
    }
    return busy.answer(log, e);
  }

  /**
   * Writes the node log line of a refusal whose answer is the caller's own to give: the never line
   * when the message can never fit (the server says so, or {@code needs} is more than the heap),
   * else the busy line. Decided here, before anything is written.
   */
  static void note(FlowBusy busy, Logger log, Overloaded e, long needs) {
    if (never(e, needs)) {
      busy.noteNever(log, e);
    } else {
      busy.note(log, e);
    }
  }
}
