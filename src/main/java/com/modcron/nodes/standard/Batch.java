// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;

@NodeType(
    id = "batch",
    name = "Batch",
    category = "flow-control",
    icon = "stack-2",
    oneWorker = true,
    simulateSafe = true,
    description =
        
        """
        Groups messages and sends each group on as one message whose payload is the array of the \
        payloads (or of the values at 'Value path'), in the order the messages were taken. A group\
         ends when it has the set number of messages, when the interval is over, or whichever \
        comes first, as the mode says. The interval starts when the group's first message is \
        taken, so a group is never empty.

        ## Output

        The new message is the first message of the group with the array as payload:

        - its tags are the tags of all of them;
        - it lists all of them as its sources;
        - it keeps the first message's priority and attachments;
        - a message that has no value at the value path puts null in its place.

        Nothing leaves while a group is open; its messages are shown as processing.

        ## Settings

        With a key path there is a batch for each key, and the messages of a key wait in the inbox\
         (counted in its depth, nothing processing between messages) until their batch is full or \
        its oldest message has waited the interval.

        ## Errors

        Nothing goes to the error output unless a path is not valid. A message the node is \
        handling at the moment of a reset goes to the error output ('the node was reset while \
        handling this message'); wire the error output if that matters.

        ## Good to know

        - If the server is stopped or the flow is deployed meanwhile, the messages of an open \
        group go back to the inbox and a new group starts.
        - If the node is paused the group waits.
        - When simulated a message is its own batch. It is safe to simulate.
        - Runs one worker only.""")
public class Batch implements ProcessNode<Batch.Config> {

  public record Config(
      @Field(
              label = "Group by",
              kind = FieldKind.SELECT,
              options = {"count", "time", "either"},
              defaultValue = "\"count\"",
              help =
                  """
                  - count: a group ends at the set number of messages.
                  - time: it ends when the interval is over.
                  - either: whichever comes first.""")
          String mode,
      @Field(
              label = "Number of messages",
              kind = FieldKind.NUMBER,
              defaultValue = "10",
              showWhen = "mode=count|either",
              help = "How many messages make a group. Used by count and either.")
          Integer size,
      @Field(
              label = "Interval (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "10",
              showWhen = "mode=time|either",
              help =
                  "How long a group stays open, counted from its first message. Used by time and"
                      + " either. Fractions are allowed.")
          Double intervalSeconds,
      @Field(
              intoMessage = true,
              label = "Value path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = "What to collect from each message. The whole payload by default.")
          String valuePath,
      @Field(
              label = "Key path",
              kind = FieldKind.PATH,
              help =
                  """
                  Optional. Batch separately for each different value here, for example \
                  payload.topic.

                  Must be under payload. The interval then counts from when the oldest message of \
                  that key arrived. Leave empty for one batch.""")
          String keyPath) {

    /** Without a key path (one batch). */
    Config(String mode, Integer size, Double intervalSeconds, String valuePath) {
      this(mode, size, intervalSeconds, valuePath, null);
    }
  }

  @Override
  public Outputs onMessage(Message first, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String mode = c.mode() == null || c.mode().isBlank() ? "count" : c.mode();
    int size = c.size() == null ? 10 : Math.max(1, c.size());
    double interval = c.intervalSeconds() == null ? 10 : c.intervalSeconds();
    boolean byCount = !mode.equals("time");
    boolean byTime = !mode.equals("count");
    Path path;
    try {
      path =
          Path.parse(c.valuePath() == null || c.valuePath().isBlank() ? "payload" : c.valuePath());
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad value path: " + e.getMessage(), e);
    }

    if (c.keyPath() != null && !c.keyPath().isBlank()) {
      return keyed(first, host, c, path, byCount, byTime, size, interval);
    }
    List<Message> group = new ArrayList<>();
    group.add(first);
    // awaitNext waits in real time, so this deadline is real time too, not host.now()
    Instant end = Instant.now().plus(Duration.ofNanos((long) (interval * 1_000_000_000L)));
    while (!(byCount && group.size() >= size)) {
      Message next;
      if (byTime) {
        Duration left = Duration.between(Instant.now(), end); // real time, as above
        if (left.isNegative() || left.isZero()) {
          break;
        }
        next = host.awaitNext(left);
      } else {
        next = host.awaitNext();
      }
      if (next == null) {
        break;
      }
      group.add(next);
    }

    return Outputs.to("out", build(first, group, path));
  }

  private static Message build(Message first, List<Message> group, Path path) {
    ArrayNode items = JsonNodeFactory.instance.arrayNode();
    Set<String> tags = new LinkedHashSet<>();
    for (Message m : group) {
      JsonNode v = path.read(m);
      items.add(v == null ? JsonNodeFactory.instance.nullNode() : v);
      tags.addAll(m.tags());
    }
    return first.withPayload(items).withTags(tags).withSources(group);
  }

  /**
   * A batch per key, processing nothing between calls: the messages of the key wait in the inbox
   * until there are enough or the oldest has waited long enough.
   */
  private static Outputs keyed(
      Message first,
      NodeHost<Config> host,
      Config c,
      Path path,
      boolean byCount,
      boolean byTime,
      int size,
      double interval)
      throws NodeError {
    Path keyPath;
    try {
      keyPath = Path.parse(c.keyPath());
      if (!keyPath.root().equals("payload")) {
        throw new NodeError("The key path must be under payload: " + c.keyPath());
      }
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad key path: " + e.getMessage(), e);
    }
    String key = keyText(Path.navigate(first.payload(), keyPath.segments()));
    List<String> ids = new ArrayList<>();
    Instant now = host.now();
    Instant oldest = Delay.arrival(first, now);
    for (WaitingMessage w : host.inbox()) {
      if (key.equals(keyText(Path.navigate(w.payload(), keyPath.segments())))) {
        ids.add(w.id());
        if (w.arrivedAt() != null && w.arrivedAt().isBefore(oldest)) {
          oldest = w.arrivedAt();
        }
      }
    }
    Instant due = oldest.plus(Duration.ofNanos((long) (interval * 1_000_000_000L)));
    boolean full = byCount && 1 + ids.size() >= size;
    boolean timeUp = byTime && !now.isBefore(due);
    if (!full && !timeUp) {
      return byTime
          ? Outputs.notYet(first, Duration.between(now, due).plusMillis(1))
          : Outputs.notYet(first, null);
    }
    List<String> chosen = full ? ids.subList(0, Math.min(ids.size(), size - 1)) : ids;
    List<Message> group = new ArrayList<>(List.of(first));
    group.addAll(host.take(chosen));
    Join.sortByArrival(group); // arrival order, not offered first; the earliest is the base
    return Outputs.to("out", build(group.getFirst(), group, path));
  }

  private static String keyText(JsonNode v) {
    return v == null || v.isNull() ? "\u0000none" : v.isString() ? v.asString() : v.toString();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String mode = c.mode() == null ? "count" : c.mode();
    if (!List.of("count", "time", "either").contains(mode)) {
      problems.add(Problem.error("mode", "Choose count, time or either."));
    }
    if (!mode.equals("time") && c.size() != null && c.size() < 1) {
      problems.add(Problem.error("size", "A group has at least 1 message."));
    }
    if (!mode.equals("count")
        && (c.intervalSeconds() == null
            || c.intervalSeconds().isNaN()
            || c.intervalSeconds() <= 0)) {
      problems.add(Problem.error("intervalSeconds", "The interval is more than 0 seconds."));
    }
    if (c.valuePath() != null && !c.valuePath().isBlank()) {
      Paths.checkPath("valuePath", c.valuePath(), problems);
    }
    if (c.keyPath() != null && !c.keyPath().isBlank()) {
      Paths.checkPath("keyPath", c.keyPath(), problems);
      if (Path.isValid(c.keyPath()) && !Path.parse(c.keyPath()).root().equals("payload")) {
        problems.add(Problem.error("keyPath", "The key path must be under payload."));
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.needsOrder(), com.modcron.node.Fact.holdsBack());
  }
}
