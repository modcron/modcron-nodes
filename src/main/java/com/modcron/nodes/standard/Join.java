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
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "join",
    name = "Join",
    category = "flow-control",
    icon = "arrows-join-2",
    oneWorker = true,
    simulateSafe = true,
    description =
        """
        Puts several messages back together as one, in one of three modes: 'split' reverses a \
        Split node, 'count' joins every n messages, and 'key' joins the messages that have the \
        same value at a key path. The joined message is the first of the parts, with the result \
        written at the result path.

        ## What it does

        - 'split' mode reverses a Split node: it reads the marks Split left on each part (tags \
        beginning `split:`), finds the other parts of the same split waiting in the inbox, and \
        joins them by index into an array, a text (with the delimiter the Split used) or an \
        object (with the keys the Split read), as the Split made them.
        - 'count' mode joins every n messages, in the order they wait (the order they arrived \
        in, also when the message the engine offers is a later one).
        - 'key' mode joins the messages that have the same value at a key path (under payload), \
        n at a time.

        ## Output

        The joined message is the first of the parts (in split mode the one with the lowest \
        index, in count and key modes the one that arrived first) with the result written at \
        the result path, its tags are the tags of all the parts (without the split marks of the \
        level just joined), and it lists all the parts as its sources.

        A message that is not a part of a split (in split mode) passes on unchanged by 'out'.

        ## Groups that wait

        A group that is not complete yet is left waiting in the inbox (it counts in the inbox \
        depth); other groups that are complete leave at once.

        The group wait time limit is counted from when the oldest message of a group arrived. When it is \
        up, as 'When time runs out' says, the group is joined from the parts that came (tagged \
        `join-incomplete`; missing parts are left out), or its parts go to the error output \
        unchanged, and only that group's.

        ## Errors

        A part that cannot be read goes to the error output with its group: a part path with no \
        value is joined as null, but an object part with no key, or a key mode message with no \
        key, cannot be read.

        A message the node is handling at the moment of a reset goes to the error output \
        ('the node was reset while handling this message'); wire the error output if that \
        matters.

        ## Good to know

        Nothing stays processing between messages, so a stop or deploy loses nothing.

        When simulated each message is joined alone. It is safe to simulate.

        Runs one worker only.""")
public class Join implements ProcessNode<Join.Config> {

  public record Config(
      @Field(
              label = "Mode",
              kind = FieldKind.SELECT,
              options = {"split", "count", "key"},
              defaultValue = "\"split\"",
              help =
                  "Which messages are put together.\n\n- split: put back the parts of a Split.\n"
                      + "- count: join every n messages.\n"
                      + "- key: join messages with the same key, n at a time.")
          String mode,
      @Field(
              label = "Count",
              kind = FieldKind.NUMBER,
              defaultValue = "2",
              showWhen = "mode=count|key",
              help =
                  "How many messages make one joined message (count and key modes). In key mode 0"
                      + " means the group is only closed by the group wait time limit.")
          Integer count,
      @Field(
              label = "Key path",
              kind = FieldKind.PATH,
              showWhen = "mode=key",
              help =
                  "Messages with the same value here belong together, for example"
                      + " payload.orderId. Must be under payload.")
          String keyPath,
      @Field(
              label = "Join as",
              kind = FieldKind.SELECT,
              options = {"array", "string", "object"},
              defaultValue = "\"array\"",
              showWhen = "mode=count|key",
              help =
                  "count and key modes: array of the values, one text with the values separated by"
                      + " the delimiter, or an object with a key for each value. In split mode the"
                      + " Split decides.")
          String joinAs,
      @Field(
              label = "Delimiter",
              kind = FieldKind.TEXT,
              showWhen = "mode=count|key",
              help =
                  "Text between the values when joining as a string, in count and key modes."
                      + " Empty is no delimiter.")
          String delimiter,
      @Field(
              intoMessage = true,
              label = "Object key path",
              kind = FieldKind.PATH,
              showWhen = "mode=count|key",
              help =
                  "When joining as an object in count and key modes: where each message holds its"
                      + " key (as text).")
          String objectKeyPath,
      @Field(
              intoMessage = true,
              label = "Part path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where each message's value is. In split mode use the Split's 'Part path'. The"
                      + " whole payload by default.")
          String partPath,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the joined value is written in the first message. 'payload' replaces the"
                      + " payload. Must be under payload.")
          String resultPath,
      @Field(
              label = "Group wait time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help =
                  "How long a group may wait for its other messages, counted from when its oldest"
                      + " message arrived. 0 waits for ever: the messages stay in the inbox.")
          Integer timeoutSeconds,
      @Field(
              label = "When time runs out",
              kind = FieldKind.SELECT,
              options = {"emit", "error"},
              defaultValue = "\"emit\"",
              help =
                  "emit: join the parts that came and tag the result join-incomplete. error: send"
                      + " the parts of an incomplete group to the error output unchanged.")
          String onTimeout) {}

  /** The parts of one group, in the order they are to be joined. */
  private static final class Group {
    final List<Message> parts;
    final SplitParts.Part mark; // split mode: of the first part; null otherwise

    Group(List<Message> parts, SplitParts.Part mark) {
      this.parts = parts;
      this.mark = mark;
    }
  }

  @Override
  public Outputs onMessage(Message first, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String mode = c.mode() == null || c.mode().isBlank() ? "split" : c.mode();
    long timeoutMillis =
        1000L * (c.timeoutSeconds() == null ? 30 : Math.max(0, c.timeoutSeconds()));
    List<WaitingMessage> waiting = host.inbox();

    // Which waiting messages belong with this one, and how many make a whole group.
    List<WaitingMessage> mates = new ArrayList<>();
    int expected;
    SplitParts.Part mark = null;
    switch (mode) {
      case "split" -> {
        mark = SplitParts.find(first);
        if (mark == null) {
          return Outputs.to("out", first);
        }
        expected = mark.count();
        Set<Integer> seen = new java.util.HashSet<>(List.of(mark.index()));
        for (WaitingMessage w : waiting) {
          SplitParts.Part p = SplitParts.find(w.tags());
          if (p != null
              && p.depth() == mark.depth()
              && p.group().equals(mark.group())
              && seen.add(p.index())) {
            mates.add(w);
          }
        }
      }
      case "count" -> {
        expected = Math.max(1, c.count() == null ? 2 : c.count());
        for (WaitingMessage w : waiting) {
          if (mates.size() < expected - 1) {
            mates.add(w);
          }
        }
      }
      case "key" -> {
        expected = c.count() == null ? 2 : c.count();
        Path keyPath = keyPathOf(c.keyPath()); // parsed once per call
        String key = keyOf(first.payload(), keyPath, c.keyPath(), true);
        for (WaitingMessage w : waiting) {
          String k = keyOf(w.payload(), keyPath, c.keyPath(), false);
          if (key.equals(k) && (expected <= 0 || mates.size() < expected - 1)) {
            mates.add(w);
          }
        }
      }
      default -> throw new NodeError("Unknown mode: " + mode);
    }

    List<String> ids = mates.stream().map(WaitingMessage::id).toList();
    if (1 + mates.size() >= expected && expected > 0) {
      return Outputs.to("out", join(first, host.take(ids), mark, c, mode, false));
    }

    // Not complete: wait, or give up when the oldest part has waited long enough.
    Instant now = host.now();
    Instant oldest = arrival(first, now);
    for (WaitingMessage w : mates) {
      if (w.arrivedAt() != null && w.arrivedAt().isBefore(oldest)) {
        oldest = w.arrivedAt();
      }
    }
    if (timeoutMillis == 0) {
      return Outputs.notYet(first, null);
    }
    Instant deadline = oldest.plusMillis(timeoutMillis);
    if (now.isBefore(deadline)) {
      return Outputs.notYet(first, Duration.between(now, deadline).plusMillis(1));
    }
    List<Message> taken = host.take(ids);
    if ("error".equals(c.onTimeout())) {
      String what =
          "The group did not complete in "
              + Sizes.seconds(timeoutMillis / 1000)
              + " ("
              + (1 + taken.size())
              + (expected > 0 ? " of " + expected : "")
              + " messages came)";
      Outputs out = Outputs.none().andError(first, what);
      for (Message m : taken) {
        out = out.andError(m, what);
      }
      return out;
    }
    return Outputs.to("out", join(first, taken, mark, c, mode, true));
  }

  /** When a message entered this inbox; failing that, when it left the node before, or now. */
  private static Instant arrival(Message m, Instant now) {
    if (m.arrivedAt() != null) {
      return m.arrivedAt();
    }
    var previous = m.previous(1);
    return previous != null && previous.at() != null ? previous.at() : now;
  }

  /** The key path, parsed; it must be under payload. */
  private static Path keyPathOf(String keyPath) throws NodeError {
    try {
      Path path = Path.parse(keyPath);
      if (!path.root().equals("payload")) {
        throw new NodeError("The key path must be under payload: " + keyPath);
      }
      return path;
    } catch (IllegalArgumentException | NullPointerException e) {
      throw new NodeError("Bad key path: " + keyPath, e);
    }
  }

  /** The key of a message as text, from the parsed path; "\u0000none" if there is none. */
  private static String keyOf(JsonNode payload, Path path, String keyPath, boolean mustHave)
      throws NodeError {
    JsonNode v;
    try {
      v = Path.navigate(payload, path.segments());
    } catch (IllegalArgumentException | NullPointerException e) {
      throw new NodeError("Bad key path: " + keyPath, e);
    }
    if (v == null || v.isNull()) {
      if (mustHave) {
        throw new NodeError("There is no key at " + keyPath);
      }
      return "\u0000none";
    }
    return v.isString() ? v.asString() : v.toString();
  }

  private static Message join(
      Message first,
      List<Message> taken,
      SplitParts.Part mark,
      Config c,
      String mode,
      boolean incomplete)
      throws NodeError {
    List<Message> parts = new ArrayList<>(List.of(first));
    parts.addAll(taken);
    if (mark == null) {
      sortByArrival(parts);
    } else {
      parts.sort(
          java.util.Comparator.comparingInt(m -> {
            SplitParts.Part p = SplitParts.find(m);
            return p == null ? 0 : p.index();
          }));
    }
    try {
      return assemble(new Group(parts, mark), c, mode, incomplete);
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage(), e);
    }
  }

  /**
   * Count and key modes: the parts in the order they arrived, by (arrivedAt, arrivalSeq), so the
   * message the engine offers does not come first just because it was offered. If any part has no
   * arrivedAt the order is left as it is: the offered message, then the taken ones in inbox order.
   */
  static void sortByArrival(List<Message> parts) {
    for (Message m : parts) {
      if (m.arrivedAt() == null) {
        return;
      }
    }
    parts.sort(
        java.util.Comparator.comparing(Message::arrivedAt).thenComparingLong(Message::arrivalSeq));
  }

  private static Message assemble(Group g, Config c, String mode, boolean incomplete)
      throws NodeError {
    String partPath = blank(c.partPath()) ? "payload" : c.partPath();
    String resultPath = blank(c.resultPath()) ? "payload" : c.resultPath();
    List<Message> parts = g.parts;
    String kind;
    String info = null;
    if (g.mark != null) {
      kind = g.mark.kind();
      info = g.mark.info();
    } else {
      kind = c.joinAs() == null || c.joinAs().isBlank() ? "array" : c.joinAs();
      info = c.delimiter() == null ? "" : c.delimiter();
    }

    JsonNode result;
    JsonNodeFactory f = JsonNodeFactory.instance;
    switch (kind) {
      case "array" -> {
        var array = f.arrayNode();
        for (Message m : parts) {
          JsonNode v = Path.parse(partPath).read(m);
          array.add(v == null ? f.nullNode() : v);
        }
        result = array;
      }
      case "string" -> {
        StringBuilder text = new StringBuilder();
        String delimiter = info == null ? "" : info;
        for (int i = 0; i < parts.size(); i++) {
          JsonNode v = Path.parse(partPath).read(parts.get(i));
          if (i > 0) {
            text.append(delimiter);
          }
          if (v != null && !v.isNull()) {
            text.append(v.isString() ? v.asString() : v.toString());
          }
        }
        result = f.stringNode(text.toString());
      }
      case "object" -> {
        ObjectNode object = f.objectNode();
        for (Message m : parts) {
          String key;
          if (g.mark != null) {
            SplitParts.Part p = SplitParts.find(m);
            key = p == null ? null : p.info();
          } else {
            JsonNode k = blank(c.objectKeyPath()) ? null : Path.parse(c.objectKeyPath()).read(m);
            key = k == null || k.isNull() ? null : (k.isString() ? k.asString() : k.toString());
          }
          if (key == null) {
            throw new NodeError("A message has no key to join it into an object");
          }
          JsonNode v = Path.parse(partPath).read(m);
          object.set(key, v == null ? f.nullNode() : v);
        }
        result = object;
      }
      default -> throw new NodeError("Unknown kind to join as: " + kind);
    }

    Message base = parts.getFirst();
    Set<String> tags = new LinkedHashSet<>();
    for (Message m : parts) {
      SplitParts.Part p = g.mark != null ? SplitParts.find(m) : null;
      tags.addAll((p == null ? m : SplitParts.unmark(m, p)).tags());
    }
    if (incomplete) {
      tags.add("join-incomplete");
    }
    Message joined = Path.parse(resultPath).write(base, result);
    return joined.withTags(tags).withSources(parts);
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String mode = c.mode() == null ? "split" : c.mode();
    if (!List.of("split", "count", "key").contains(mode)) {
      problems.add(Problem.error("mode", "Choose split, count or key."));
    }
    int timeout = c.timeoutSeconds() == null ? 30 : c.timeoutSeconds();
    if (timeout < 0) {
      problems.add(Problem.error("timeoutSeconds", "The group wait time limit is 0 or more seconds."));
    }
    if (!mode.equals("split") && c.count() != null && c.count() < (mode.equals("key") ? 0 : 1)) {
      problems.add(Problem.error("count", "The count is at least 1."));
    }
    if (mode.equals("key")) {
      Paths.checkPath("keyPath", c.keyPath(), problems);
      if (c.keyPath() != null
          && Path.isValid(c.keyPath())
          && !Path.parse(c.keyPath()).root().equals("payload")) {
        problems.add(Problem.error("keyPath", "The key path must be under payload."));
      }
    }
    if (c.joinAs() != null && !List.of("array", "string", "object").contains(c.joinAs())) {
      problems.add(Problem.error("joinAs", "Choose array, string or object."));
    }
    if (!mode.equals("split") && "object".equals(c.joinAs())) {
      Paths.checkPath("objectKeyPath", c.objectKeyPath(), problems);
    }
    if (c.onTimeout() != null && !List.of("emit", "error").contains(c.onTimeout())) {
      problems.add(Problem.error("onTimeout", "Choose emit or error."));
    }
    if (!blank(c.partPath())) {
      Paths.checkPath("partPath", c.partPath(), problems);
    }
    if (!blank(c.resultPath())) {
      if (!Path.isValid(c.resultPath())) {
        problems.add(Problem.error("resultPath", "Not a valid path."));
      } else if (!Path.parse(c.resultPath()).root().equals("payload")) {
        problems.add(Problem.error("resultPath", "The result can only be written under payload."));
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.holdsBack());
  }
}
