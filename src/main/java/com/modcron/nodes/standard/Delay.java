// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Hop;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.WaitingMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "delay",
    name = "Delay",
    category = "flow-control",
    icon = "clock-pause",
    oneWorker = true,
    simulateSafe = true,
    description =
        """
        Delays each message, then passes it on unchanged by 'out'. The time is fixed, or read \
        from a path in the message (a number of seconds, fractions allowed; the path must be \
        under payload). It is counted from when the message arrived at this node, so time spent \
        waiting behind earlier messages counts.

        ## Output

        With a fixed delay the node waits for each message in turn, so they keep their order.

        With a delay from a path, messages leave in the order they fall due: a message with a \
        short delay overtakes an earlier one with a long delay, and messages that are not due \
        stay in the inbox (counted in the inbox depth, and safe over a stop or deploy).

        ## Errors

        A message whose path holds no number, a negative number, or more than the longest delay \
        goes to the error output unchanged.

        A message the node is handling at the moment of a reset goes to the error output \
        ('the node was reset while handling this message'); wire the error output if that \
        matters.

        ## Good to know

        When many messages fall due together, they are sent on a few at a time, as the nodes after it have room. The rest waits for as long as the nodes after it keep handling messages. If they handle none for the \
        result wait (the setting `modcron.inboxes.result-wait`, 30 seconds by default), the rest is not sent \
        and the message leaves by the error output, saying how many of how many were sent. If this node is \
        stopped or reset, or a deploy changes it, the wait ends at once and the rest is not sent in the \
        same way.

        When simulated nothing waits. It is safe to simulate.

        Runs one worker only.""")
public class Delay implements ProcessNode<Delay.Config> {

  public record Config(
      @Field(
              label = "Delay from",
              kind = FieldKind.SELECT,
              options = {"fixed", "path"},
              defaultValue = "\"fixed\"",
              help = "fixed: the same time for every message. path: the time is in the message.")
          String mode,
      @Field(
              label = "Seconds",
              kind = FieldKind.NUMBER,
              defaultValue = "1",
              showWhen = "mode=fixed",
              help = "How long to delay each message, in seconds. Fractions are allowed.")
          Double seconds,
      @Field(
              label = "Delay path",
              kind = FieldKind.PATH,
              showWhen = "mode=path",
              help =
                  "Where the delay in seconds is, for example payload.wait. Must be under payload."
                      + " Fractions are allowed.")
          String delayPath,
      @Field(
              label = "Longest delay (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "3600",
              help =
                  "A delay read from a path may not be longer than this; a message that asks for"
                      + " more goes to the error output. It keeps one message from stalling the"
                      + " node for ever.")
          Double maxSeconds) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    double max = c.maxSeconds() == null ? 3600 : c.maxSeconds();
    double seconds;
    Path delayPath = null;
    if ("path".equals(c.mode())) {
      if (c.delayPath() == null || c.delayPath().isBlank()) {
        throw new NodeError("There is no delay path");
      }
      JsonNode v;
      try {
        delayPath = Path.parse(c.delayPath());
        v = delayPath.read(in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Bad delay path: " + e.getMessage(), e);
      }
      if (v == null || v.isNull()) {
        throw new NodeError("There is no value at " + c.delayPath());
      }
      if (!v.isNumber()) {
        throw new NodeError("The value at " + c.delayPath() + " is not a number of seconds");
      }
      seconds = v.asDouble();
    } else {
      seconds = c.seconds() == null ? 1 : c.seconds();
    }
    if (Double.isNaN(seconds) || seconds < 0) {
      throw new NodeError("A delay cannot be negative: " + seconds);
    }
    if (seconds > max) {
      throw new NodeError(
          "The delay of " + seconds + " seconds is over the longest delay of " + max);
    }
    Instant arrived = arrival(in, host.now());
    Instant until = arrived.plus(Duration.ofNanos((long) (seconds * 1_000_000_000L)));
    if ("path".equals(c.mode())) {
      return byDueTime(in, until, delayPath, c, host, max);
    }
    Duration wait = Duration.between(host.now(), until);
    if (!wait.isNegative() && !wait.isZero()) {
      host.sleep(wait);
    }
    return Outputs.to("out", in);
  }

  /**
   * With a delay from a path: on every call, send every waiting message that is due now (and the
   * offered one if it is due), by (due, arrivedAt, arrivalSeq). An offered message that is not due
   * is handed back with its own due time as the recall, so each message carries its own deadline
   * and nothing relies on being offered again because something arrived. The inbox is read once and
   * the path is parsed once. Nothing stays processing between calls.
   */
  private static Outputs byDueTime(
      Message first, Instant firstDue, Path path, Config c, NodeHost<Config> host, double max) {
    Instant now = host.now();
    // null: a path that is not under payload reads no waiting message
    Path delayPath = path.root().equals("payload") ? path : null;
    List<Due> due = new ArrayList<>();
    if (!firstDue.isAfter(now)) {
      due.add(new Due(first, firstDue, arrival(first, now), first.arrivalSeq()));
    }
    Map<String, Due> waitingDue = new HashMap<>();
    if (delayPath != null) {
      for (WaitingMessage w : host.inbox()) {
        Instant d = dueOf(w, delayPath, max, now);
        if (d != null && !d.isAfter(now) && !w.id().equals(first.id())) {
          waitingDue.put(
              w.id(),
              new Due(null, d, w.arrivedAt() == null ? now : w.arrivedAt(), w.arrivalSeq()));
        }
      }
    }
    if (!waitingDue.isEmpty()) {
      for (Message m : host.take(new ArrayList<>(waitingDue.keySet()))) {
        Due d = waitingDue.get(m.id());
        if (d != null) {
          due.add(new Due(m, d.due, d.arrived, d.seq));
        }
      }
    }
    due.sort(
        Comparator.comparing((Due d) -> d.due)
            .thenComparing(d -> d.arrived)
            .thenComparingLong(d -> d.seq));
    Outputs out =
        due.isEmpty()
            ? Outputs.none()
            : Outputs.toAllAsRoomAllows("out", due.stream().map(Due::message).toList());
    if (firstDue.isAfter(now)) {
      // its own due time, rounded up
      out = out.andNotYet(first, Duration.between(now, firstDue).plusMillis(1));
    }
    return out;
  }

  /** A message that is due, with what orders it among others that are. */
  private record Due(Message message, Instant due, Instant arrived, long seq) {}

  /** When a waiting message falls due, or null if its delay cannot be read. */
  private static Instant dueOf(WaitingMessage w, Path path, double max, Instant now) {
    try {
      JsonNode v = Path.navigate(w.payload(), path.segments());
      if (v == null || !v.isNumber() || v.asDouble() < 0 || v.asDouble() > max) {
        return null;
      }
      Instant arrived = w.arrivedAt() == null ? now : w.arrivedAt();
      return arrived.plus(Duration.ofNanos((long) (v.asDouble() * 1_000_000_000L)));
    } catch (IllegalArgumentException | NullPointerException e) {
      return null;
    }
  }

  /**
   * When the message entered this node's inbox, the same clock as {@code WaitingMessage.arrivedAt};
   * for a message that has no such time (a trigger's new message) the time it left the node before,
   * or {@code now} ({@code host.now()}) if it has no history.
   */
  static Instant arrival(Message in, Instant now) {
    if (in.arrivedAt() != null) {
      return in.arrivedAt();
    }
    Hop previous = in.previous(1);
    return previous != null && previous.at() != null ? previous.at() : now;
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.mode() != null && !List.of("fixed", "path").contains(c.mode())) {
      problems.add(Problem.error("mode", "Choose fixed or path."));
    }
    if ("path".equals(c.mode())) {
      Paths.checkPath("delayPath", c.delayPath(), problems);
      if (c.delayPath() != null
          && Path.isValid(c.delayPath())
          && !Path.parse(c.delayPath()).root().equals("payload")) {
        problems.add(Problem.error("delayPath", "The delay path must be under payload."));
      }
    } else if (c.seconds() != null && (c.seconds().isNaN() || c.seconds() < 0)) {
      problems.add(Problem.error("seconds", "The delay is 0 or more seconds."));
    }
    if (c.maxSeconds() != null && (c.maxSeconds().isNaN() || c.maxSeconds() <= 0)) {
      problems.add(Problem.error("maxSeconds", "The longest delay is more than 0 seconds."));
    }
    if (!"path".equals(c.mode())
        && c.seconds() != null
        && c.maxSeconds() != null
        && c.seconds() > c.maxSeconds()) {
      problems.add(
          Problem.warning(
              "seconds", "The delay is over the longest delay: every message will fail."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.holdsBack());
  }
}
