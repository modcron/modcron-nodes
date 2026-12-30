// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.ControlAction;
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
import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "filter",
    name = "Filter",
    category = "basics",
    icon = "filter",
    oneWorker = true,
    simulateSafe = false,
    description =
        """
        Passes a message only when the value at a path has changed, in the manner of \
        Node-RED's filter node. The last value is kept in the node context, optionally one \
        per key (a value at a key path, such as a sensor id).

        ## What it does

        Modes:

        - 'changes' blocks a message whose value equals the last one.
        - 'changes-ignore-first' does the same and also blocks the first value of each key.
        - 'more-than' passes only a number that differs from the last passed number by more \
        than an amount or a percentage.

        The first value of a key passes, except in 'changes-ignore-first'.

        ## Output

        A blocked message is dropped, it is not an error.

        ## Errors

        These leave by the error output:

        - there is no value at the value path;
        - in 'more-than' mode, the new or the last value is not a number, or the new one is too \
        large or too small a number to compare;
        - the node's context is full, so the value cannot be kept (the message is then \
        neither passed nor blocked, and goes unchanged with the words 'Context is full').

        ## Good to know

        The node context is written, so this node is not safe to simulate. Runs one worker \
        only.""")
public class Filter implements ProcessNode<Filter.Config> {

  public record Config(
      @Field(
              label = "Mode",
              kind = FieldKind.SELECT,
              required = true,
              options = {"changes", "changes-ignore-first", "more-than"},
              defaultValue = "\"changes\"",
              help =
                  "Which changes pass.\n\n"
                      + "- changes: block unless the value changes.\n"
                      + "- changes-ignore-first: block until the value changes, so the first value"
                      + " of each key is only remembered.\n"
                      + "- more-than: block unless the number changes by more than the amount;"
                      + " the change is measured from the last number that passed.")
          String mode,
      @Field(
              intoContext = true,
              label = "Value path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the value to watch is, for example payload.temperature or, for a message"
                      + " that came by an error output, error.what. A message with no value there"
                      + " is an error.")
          String valuePath,
      @Field(
              label = "Amount",
              kind = FieldKind.NUMBER,
              defaultValue = "0",
              showWhen = "mode=more-than",
              help =
                  "How much the number must change to pass, in the unit below. A change of exactly"
                      + " this amount is blocked.")
          Double amount,
      @Field(
              label = "Unit",
              kind = FieldKind.SELECT,
              options = {"absolute", "percent"},
              defaultValue = "\"absolute\"",
              showWhen = "mode=more-than",
              help =
                  "absolute: the amount is in the unit of the value. percent: the amount is a"
                      + " percentage of the last passed number (when that is 0, any change"
                      + " passes).")
          String unit,
      @Field(
              intoContext = true,
              label = "Key path",
              kind = FieldKind.PATH,
              help =
                  "Optional. Keep a separate last value for each different value at this path, for"
                      + " example payload.sensorId. Leave empty for one last value.\n\n"
                      + "A message with no value there uses the empty key. Every key is kept in the"
                      + " node context until you use the control action 'forget'.")
          String keyPath) {}

  static final String PREFIX = "last:";

  private volatile NodeHost<Config> host;

  @Override
  public void start(NodeHost<Config> host) {
    this.host = host;
  }

  @Override
  public void stop(NodeHost<Config> host) {
    this.host = null;
  }

  /** Forgets every last value, so the next message of each key counts as the first. */
  @ControlAction(
      value = "forget",
      description = "Forget every remembered last value; the next message of each key is a first.")
  public void forget() {
    NodeHost<Config> h = host;
    if (h == null) {
      return;
    }
    Context context = h.context(Context.Level.NODE);
    for (String key : context.keys()) {
      if (key.startsWith(PREFIX)) {
        context.delete(key);
      }
    }
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String mode = c.mode() == null || c.mode().isBlank() ? "changes" : c.mode();
    String valuePath = c.valuePath() == null || c.valuePath().isBlank() ? "payload" : c.valuePath();
    JsonNode value;
    String key = "";
    try {
      value = Path.parse(valuePath).read(in);
      if (c.keyPath() != null && !c.keyPath().isBlank()) {
        JsonNode k = Path.parse(c.keyPath()).read(in);
        if (k != null && !k.isNull()) {
          key = k.isString() ? k.asString() : k.toString();
        }
      }
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad path: " + e.getMessage(), e);
    }
    if (value == null || value.isNull()) {
      throw new NodeError("There is no value at " + valuePath);
    }
    Context context = host.context(Context.Level.NODE);
    String contextKey = PREFIX + key;
    JsonNode last = context.get(contextKey);

    switch (mode) {
      case "changes" -> {
        keep(context, contextKey, value);
        return last != null && sameValue(last, value) ? blocked(host) : Outputs.to("out", in);
      }
      case "changes-ignore-first" -> {
        keep(context, contextKey, value);
        return last == null || sameValue(last, value) ? blocked(host) : Outputs.to("out", in);
      }
      case "more-than" -> {
        if (!value.isNumber()) {
          throw new NodeError("The value at " + valuePath + " is not a number");
        }
        if (NumberText.forArithmetic(value) == null) {
          throw new NodeError(
              "The value at "
                  + valuePath
                  + " is a number too large or too small to compare by an amount");
        }
        if (last == null) {
          keep(context, contextKey, value);
          return Outputs.to("out", in);
        }
        if (!last.isNumber()) {
          throw new NodeError("The last value kept for this key is not a number");
        }
        // a value kept by an earlier version may have no usable decimal: it is replaced
        if (NumberText.forArithmetic(last) == null || changedByMoreThan(last, value, c)) {
          keep(context, contextKey, value);
          return Outputs.to("out", in);
        }
        return blocked(host);
      }
      default -> throw new NodeError("Unknown mode: " + mode);
    }
  }

  /**
   * Keeps the last value. If the context refuses it (full), the message cannot be judged next time
   * either: it goes to the error output, unchanged, with these words, never passed or blocked on a
   * memory that did not change.
   */
  private static void keep(Context context, String contextKey, JsonNode value) throws NodeError {
    try {
      context.set(contextKey, value);
    } catch (ContextFull e) {
      throw new NodeError(
          "Context is full: the last value for this key could not be kept, so the message is not"
              + " passed or blocked; it goes to the error output unchanged. Free room in the"
              + " context (the control action 'forget' drops every kept value) or raise"
              + " modcron.context.memory. "
              + e.getMessage(),
          e);
    }
  }

  private static Outputs blocked(NodeHost<Config> host) {
    host.log().debug("Blocked: the value did not change enough");
    return Outputs.none();
  }

  /** JSON equality, but 1 and 1.0 are the same number. */
  static boolean sameValue(JsonNode a, JsonNode b) {
    if (a.isNumber() && b.isNumber()) {
      return a.decimalValue().compareTo(b.decimalValue()) == 0;
    }
    return a.equals(b);
  }

  static boolean changedByMoreThan(JsonNode last, JsonNode value, Config c) {
    BigDecimal before = NumberText.forArithmetic(last);
    BigDecimal diff = NumberText.forArithmetic(value).subtract(before).abs();
    BigDecimal amount = BigDecimal.valueOf(c.amount() == null ? 0.0 : c.amount());
    if ("percent".equals(c.unit())) {
      BigDecimal base = before.abs();
      if (base.signum() == 0) {
        return diff.signum() > 0;
      }
      BigDecimal percent =
          diff.multiply(BigDecimal.valueOf(100)).divide(base, MathContext.DECIMAL64);
      return percent.compareTo(amount) > 0;
    }
    return diff.compareTo(amount) > 0;
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.mode() != null
        && !List.of("changes", "changes-ignore-first", "more-than").contains(c.mode())) {
      problems.add(Problem.error("mode", "Unknown mode: " + c.mode()));
    }
    if (c.valuePath() != null && !c.valuePath().isBlank()) {
      Paths.checkPath("valuePath", c.valuePath(), problems);
    }
    if (c.keyPath() != null && !c.keyPath().isBlank()) {
      Paths.checkPath("keyPath", c.keyPath(), problems);
    }
    if ("more-than".equals(c.mode())) {
      if (c.amount() == null || c.amount() < 0 || c.amount().isNaN() || c.amount().isInfinite()) {
        problems.add(Problem.error("amount", "The amount must be a number, 0 or more."));
      }
      if (c.unit() != null && !List.of("absolute", "percent").contains(c.unit())) {
        problems.add(Problem.error("unit", "The unit is absolute or percent."));
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.mayDrop());
  }
}
