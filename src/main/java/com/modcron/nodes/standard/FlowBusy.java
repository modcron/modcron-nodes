// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.HttpReply;
import com.modcron.node.Logger;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * What an inbound trigger answers its caller when the engine refuses an emit because the flow is
 * backed up ({@link Overloaded}): 503 with {@code Retry-After} and the code {@code flow-busy}, so a
 * caller can tell it from a stopped or disabled trigger ("Unavailable."). The body never says which
 * node is backed up (the endpoints are public); the node log does, at most once in ten seconds per
 * node, with a count of the refusals in between.
 */
final class FlowBusy {

  static final String CODE = "flow-busy";
  static final String RETRY_AFTER_SECONDS = "5";
  private static final String BODY =
      "{\"error\":{\"code\":\""
          + CODE
          + "\",\"message\":\"The flow is not taking messages now; try again later.\"}}";
  static final long LOG_EVERY_NANOS = TimeUnit.SECONDS.toNanos(10);

  /**
   * The start of the node log's line for a message that can never fit this server; the engine's
   * words follow it unchanged (they carry {@link Refusal#EVER}). Readers: none in released code;
   * tests only ({@code FlowBusyNeverTest} pins it). The wording is agreed with the glossary: a
   * change needs the same care as the busy line's.
   */
  static final String NEVER_LINE = "A message can never fit this server and was not taken: ";

  /** The end of a never line that stands for others since the last one ({@code %d}: how many). */
  static final String NEVER_MORE = " (%d more like it since the last line)";

  private static final String BUSY_LINE = "A message was refused, the flow is backed up: ";

  private final LongSupplier nanos;
  private final Limit busy = new Limit();
  private final Limit never = new Limit();

  /** One line in ten seconds, and a count of those left out in between. */
  private static final class Limit {
    long lastLogged;
    boolean logged;
    int unlogged;
  }

  FlowBusy() {
    this(System::nanoTime);
  }

  FlowBusy(LongSupplier nanos) {
    this.nanos = nanos;
  }

  /** The same error as a WebSocket text frame (WebSocket In, 'reply'). */
  static String text() {
    return BODY;
  }

  /** The answer: 503, {@code Retry-After: 5}, the {@code flow-busy} JSON error. */
  static HttpReply reply() {
    return new HttpReply(
        503,
        Map.of("Content-Type", "application/json", "Retry-After", RETRY_AFTER_SECONDS),
        BODY.getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Writes the full reason of a refusal that is "not now" as one warn line, unless one was written
   * in the last ten seconds. A message that can never fit is {@link #noteNever}: the caller decides
   * which (see {@link Refusal#note}).
   */
  void note(Logger log, Overloaded e) {
    line(log, busy, BUSY_LINE, " (%d more refused since the last line)", e);
  }

  /**
   * Writes the full reason of a message that can never fit as one warn line, on its own limit of
   * one in ten seconds (a busy line does not hide it, nor it a busy line).
   */
  void noteNever(Logger log, Overloaded e) {
    line(log, never, NEVER_LINE, NEVER_MORE, e);
  }

  private void line(Logger log, Limit limit, String start, String more, Overloaded e) {
    String line;
    synchronized (this) {
      long now = nanos.getAsLong();
      if (limit.logged && now - limit.lastLogged < LOG_EVERY_NANOS) {
        limit.unlogged++;
        return;
      }
      line =
          start
              + e.getMessage()
              + (limit.unlogged == 0 ? "" : more.formatted(limit.unlogged));
      limit.logged = true;
      limit.lastLogged = now;
      limit.unlogged = 0;
    }
    log.warn(line);
  }

  /** Notes it and returns the answer. */
  HttpReply answer(Logger log, Overloaded e) {
    note(log, e);
    return reply();
  }
}
