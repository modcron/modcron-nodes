// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Logger;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.Outputs;
import com.modcron.node.StreamInfo;
import com.modcron.node.StreamWriter;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import tools.jackson.databind.JsonNode;

/**
 * The Stream node's Collect mode: many messages into one stream. The first message of a group
 * opens the stream (it is the stream's origin); each later message of the group hands its content
 * to the stream's writer through a small bounded {@link HandOver}, waiting while it is full, so the
 * flow before it waits as the stream's readers do. The stream is closed cleanly by the first of
 * the ticked rules: the end tag on a message, no message for a time, or a count of messages.
 *
 * <p>One instance handles every message of the node (the node runs one worker), and keeps the
 * open groups. The writers run on the streams' own threads and share only their hand-overs.
 */
final class StreamCollect {
  /** What a hand-over holds at most between the message handler and the writer (one piece always fits). */
  static final int HAND_OVER_BYTES = 64 * 1024;

  /**
   * How long the next message of a group waits for the writer of the stream its first message
   * opened to start. The engine starts the writer right after the opening result is accepted; one
   * that has not started by then was never started (no room for another stream, or the output
   * goes nowhere). Not final: tests shorten it.
   */
  static Duration writerStartWait = Duration.ofSeconds(10);

  /** The longest single wait of the handler between looks at a full hand-over. */
  private static final Duration LOOK_AGAIN = Duration.ofMillis(2);

  /** The rules of this node's config, read once. */
  record Rules(
      boolean onTag,
      String tag,
      long idleNanos,
      long count,
      String keepApartBy,
      String keepApartValue,
      byte[] between) {}

  private final Map<String, HandOver> open = new HashMap<>();

  /**
   * A refused group whose messages stop coming is forgotten after this long without one, when no
   * idle rule says sooner: the stream's own idle time unless the engine setting says otherwise, at
   * which an open stream would have failed too.
   */
  static final long REFUSED_FORGOTTEN_NANOS = TimeUnit.SECONDS.toNanos(120);

  /** How often the groups that have ended are looked for. */
  private static final long SWEEP_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

  private long lastSweep = System.nanoTime();

  /** The newest instance, for tests that look at its open streams. */
  static volatile StreamCollect newest;

  StreamCollect() {
    newest = this;
  }

  /** Groups whose opening message was refused: their later messages are refused too, until the group ends. */
  private final Map<String, Refused> refused = new HashMap<>();

  private record Refused(long lastNanos, long messages) {}

  /** How a message's content is read. */
  interface Content {
    /** The message's bytes; null for a message with no content (emptied on the way). */
    byte[] of(Message in, boolean closing) throws NodeError;
  }

  /**
   * Handles one message in Collect mode.
   *
   * @param info what the stream carries, for a message that opens one
   */
  Outputs collect(
      Message in, NodeHost<?> host, Rules r, Content content, StreamInfo info) throws NodeError {
    sweep(r);
    String key = key(in, r);
    boolean tagged = r.onTag() && in.tags().contains(r.tag());
    byte[] piece = content.of(in, tagged);
    // the source ended with its delimiter (Stream Buffer says so): the separator goes after the last too
    boolean trailing = tagged && in.tags().contains(StreamBuffer.DELIMITER_AT_END_TAG);
    HandOver h = open.get(key);
    if (h != null && !h.awaitStarted(host)) {
      // the writer never started: its opening message was refused, and left by the error output
      open.remove(key);
      h.giveUp();
      refused.put(key, new Refused(System.nanoTime(), h.messages()));
      h = null;
    }
    Refused no = refused.get(key);
    if (no != null) {
      if (r.idleNanos() > 0 && System.nanoTime() - no.lastNanos() >= r.idleNanos()) {
        refused.remove(key); // the refused group has ended by the idle rule: this message opens anew
      } else {
        long n = no.messages() + 1;
        boolean ends = tagged || (r.count() > 0 && n >= r.count());
        if (ends) refused.remove(key);
        else refused.put(key, new Refused(System.nanoTime(), n));
        throw new NodeError(
            "This message belongs to a stream that could not be opened: its first message was"
                + " refused (see that message's error; most often there was no room for another"
                + " stream), or the server was too busy to start the stream within 10 seconds. It was not written, so that no file is made with a part missing."
                + (ends
                    ? " It ends that group: the next message opens a new stream."
                    : " The messages of that group go to the error output until it ends."));
      }
    }
    if (h != null) {
      boolean closing = tagged || (r.count() > 0 && h.messages() + 1 >= r.count());
      HandOver.Put put;
      while ((put = h.put(piece, closing, trailing, by(tagged, r)))
          == HandOver.Put.FULL) host.sleep(LOOK_AGAIN);
      if (put == HandOver.Put.TAKEN) {
        if (closing) open.remove(key);
        return Outputs.none();
      }
      open.remove(key); // closed meanwhile (by the idle rule or a failure): this message opens a new one
    }
    if (piece == null && tagged) {
      host.log()
          .info(
              "A message with the "
                  + r.tag()
                  + " tag and no content came with no stream open for it: there was nothing to"
                  + " close, and no stream was opened.");
      return Outputs.none();
    }
    if (host.simulating()) return Outputs.none().andStream("stream", in, info, out -> {});
    HandOver fresh = new HandOver(r.between(), r.idleNanos());
    boolean closing = tagged || r.count() == 1;
    fresh.put(piece, closing, trailing, by(tagged, r));
    if (!closing) open.put(key, fresh);
    return Outputs.none().andStream("stream", in, info, fresh.writer(host.log(), describe(in, r)));
  }

  private static String by(boolean tagged, Rules r) {
    return tagged ? "the " + r.tag() + " tag" : "the message count";
  }

  /** Ends every open stream when the node stops: none can be finished by another instance. */
  void stop() {
    for (HandOver h : open.values())
      h.abandon(
          "The node was stopped, reset or changed before the stream's end: the stream fails, so"
              + " no file is left with a part missing.");
    open.clear();
    refused.clear();
  }

  /**
   * Forgets the groups that have ended without a message of their own closing them: a stream
   * closed by the idle rule or failed, and a refused group quiet for its idle time. With Keep apart
   * by run their keys never come again, so they must not be kept for the node's life.
   */
  private void sweep(Rules r) {
    long now = System.nanoTime();
    if (now - lastSweep < SWEEP_NANOS) return;
    lastSweep = now;
    open.values().removeIf(HandOver::ended);
    long quiet = r.idleNanos() > 0 ? r.idleNanos() : REFUSED_FORGOTTEN_NANOS;
    refused.values().removeIf(g -> now - g.lastNanos() >= quiet);
  }

  /** The number of groups kept now: streams open, and refused groups not yet ended. */
  int openStreams() {
    return open.size() + refused.size();
  }

  private static String key(Message in, Rules r) throws NodeError {
    return switch (r.keepApartBy() == null ? "run" : r.keepApartBy()) {
      case "nothing" -> "";
      case "value" -> {
        try {
          yield "v:" + com.modcron.node.Path.render(r.keepApartValue(), in);
        } catch (IllegalArgumentException e) {
          throw new NodeError("Keep apart by value: " + e.getMessage(), e);
        }
      }
      default -> "t:" + in.traceId();
    };
  }

  private static String describe(Message in, Rules r) {
    return switch (r.keepApartBy() == null ? "run" : r.keepApartBy()) {
      case "nothing" -> "The stream";
      case "value" -> {
        try {
          // words: a secret as ‹secret name›, never read
          yield "The stream for " + com.modcron.node.Path.renderShown(r.keepApartValue(), in);
        } catch (IllegalArgumentException e) {
          yield "The stream"; // a template that cannot be rendered: key() has said why
        }
      }
      default -> "The stream of run " + in.traceId();
    };
  }

  /** Whether a value at the text path is no content: missing or null (an emptied message). */
  static boolean emptied(JsonNode v) {
    return v == null || v.isMissingNode() || v.isNull();
  }

  /**
   * The pieces of one collected stream, from the message handler to the stream's writer: at most
   * {@link #HAND_OVER_BYTES} (and always one piece), the end asked for, and how it ended.
   */
  static final class HandOver {
    enum Put {
      TAKEN,
      FULL,
      CLOSED
    }

    private static final byte[] END = new byte[0];

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final ArrayDeque<byte[]> pieces = new ArrayDeque<>();
    private final byte[] between;
    private final long idleNanos;
    private long held;
    private long messages;
    private boolean ending;
    private boolean trailing; // the separator after the last piece too
    private String closedBy;
    private boolean closed; // takes no more pieces
    private boolean started;
    private boolean gaveUp; // the handler stopped waiting for the writer to start
    private String abandoned;

    HandOver(byte[] between, long idleNanos) {
      this.between = between;
      this.idleNanos = idleNanos;
    }

    /** The messages handed over so far. */
    long messages() {
      lock.lock();
      try {
        return messages;
      } finally {
        lock.unlock();
      }
    }

    /**
     * Hands a piece over (null: a closing message with no content), and with {@code closing} asks
     * for the stream's end after it ({@code trailing}: with the separator after it).
     */
    Put put(byte[] piece, boolean closing, boolean trailing, String by) {
      lock.lock();
      try {
        if (closed || ending) return Put.CLOSED;
        long size = piece == null ? 0 : piece.length;
        if (held > 0 && held + size > HAND_OVER_BYTES) return Put.FULL;
        if (piece != null) {
          pieces.add(piece);
          held += size;
        }
        messages++;
        if (closing) {
          ending = true;
          closedBy = by;
          this.trailing = trailing;
          pieces.add(END);
        }
        changed.signalAll();
        return Put.TAKEN;
      } finally {
        lock.unlock();
      }
    }

    /** Whether the stream has ended (closed by idle, failed, given up or abandoned): it takes no more pieces. */
    boolean ended() {
      lock.lock();
      try {
        return closed;
      } finally {
        lock.unlock();
      }
    }

    /** Waits for the writer to start; false if it did not within {@link #writerStartWait}. */
    boolean awaitStarted(NodeHost<?> host) {
      long end = System.nanoTime() + writerStartWait.toNanos();
      while (true) {
        lock.lock();
        try {
          if (started) return true;
        } finally {
          lock.unlock();
        }
        if (System.nanoTime() >= end) return false;
        host.sleep(LOOK_AGAIN);
      }
    }

    /** The handler stopped waiting for the writer: one that starts after all fails its stream. */
    void giveUp() {
      lock.lock();
      try {
        gaveUp = true;
        closed = true;
        pieces.clear();
        held = 0;
        changed.signalAll();
      } finally {
        lock.unlock();
      }
    }

    void abandon(String why) {
      lock.lock();
      try {
        abandoned = why;
        closed = true;
        changed.signalAll();
      } finally {
        lock.unlock();
      }
    }

    /** The writer of the stream: writes the pieces as they come, the separator between them. */
    StreamWriter writer(Logger log, String what) {
      return out -> {
        lock.lock();
        try {
          started = true;
          if (gaveUp)
            throw new NodeError(
                "The stream started too late: the messages after its first were no longer waiting"
                    + " for it. Nothing was written.");
        } finally {
          lock.unlock();
        }
        long bytes = 0;
        boolean first = true;
        try {
          while (true) {
            byte[] piece = take();
            if (piece == null) { // closed by the idle rule
              log.info(
                  what
                      + " was closed by the idle rule (no message for "
                      + Sizes.count(TimeUnit.NANOSECONDS.toSeconds(idleNanos))
                      + " s) after "
                      + count(messages())
                      + ", "
                      + Sizes.words(bytes)
                      + ".");
              return;
            }
            if (piece == END) {
              if (trailing() && between.length > 0) {
                out.write(between);
                bytes += between.length;
              }
              log.info(what + " was closed by " + closedBy() + " after " + count(messages()) + ", " + Sizes.words(bytes) + ".");
              return;
            }
            if (!first && between.length > 0) {
              out.write(between);
              bytes += between.length;
            }
            out.write(piece);
            bytes += piece.length;
            first = false;
          }
        } catch (Throwable t) {
          close();
          throw t;
        }
      };
    }

    private boolean trailing() {
      lock.lock();
      try {
        return trailing;
      } finally {
        lock.unlock();
      }
    }

    private String closedBy() {
      lock.lock();
      try {
        return closedBy;
      } finally {
        lock.unlock();
      }
    }

    private void close() {
      lock.lock();
      try {
        closed = true;
        pieces.clear();
        held = 0;
        changed.signalAll();
      } finally {
        lock.unlock();
      }
    }

    /**
     * The next piece, waiting for it; {@link #END} at the end asked for; null when the idle rule
     * closes the stream (nothing came for its time, and nothing is waiting).
     *
     * @throws NodeError when the node stopped meanwhile
     */
    private byte[] take() throws NodeError, InterruptedException {
      lock.lock();
      try {
        long deadline = idleNanos > 0 ? System.nanoTime() + idleNanos : 0;
        while (pieces.isEmpty()) {
          if (abandoned != null) throw new NodeError(abandoned);
          if (idleNanos > 0) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
              closed = true; // under the lock: a message arriving now opens a new stream
              return null;
            }
            changed.awaitNanos(left);
          } else {
            changed.await();
          }
        }
        if (abandoned != null) throw new NodeError(abandoned);
        byte[] p = pieces.poll();
        if (p != END) held -= p.length;
        changed.signalAll();
        return p;
      } finally {
        lock.unlock();
      }
    }
  }

  private static String count(long messages) {
    return messages == 1 ? "1 message" : Sizes.count(messages) + " messages";
  }
}
