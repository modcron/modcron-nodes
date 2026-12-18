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
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "router",
    outputsNote =
        "One output per rule's Output name (rules sharing a name share the output), plus 'otherwise' unless Otherwise output is switched off; with no named rules there is only 'otherwise'.",
    name = "Router",
    category = "basics",
    icon = "arrows-split-2",
    description =
        """
        Sends a message down one of several outputs, by the value at a path or by a tag. Each \
        rule names the output it sends to. Choose whether the first matching rule wins or \
        every matching rule sends a copy.

        ## Output

        Messages that match no rule leave by the 'otherwise' output, if it is switched on, and \
        are dropped otherwise. The outputs follow the rules.

        ## Errors

        A message leaves by the error output only if a rule's path is not valid.

        ## Good to know

        A path that cannot be compared (for example a number against text) simply does not \
        match.""",
    simulateSafe = true)
public class Router implements ProcessNode<Router.Config> {

  /** The output of messages that matched no rule. */
  public static final String OTHERWISE = "otherwise";

  public record Config(
      @Field(
              label = "Rules",
              kind = FieldKind.ROWS,
              help = "Each rule has a path, an operator, a value and the output it sends to.")
          List<Rule> rules,
      @Field(
              label = "Matching",
              kind = FieldKind.SELECT,
              options = {"first", "all"},
              defaultValue = "\"first\"",
              help =
                  "first: the first rule that matches decides. all: a copy goes to the output of"
                      + " every rule that matches (once per output).")
          String mode,
      @Field(
              label = "Otherwise output",
              defaultValue = "true",
              help = "Adds an 'otherwise' output for messages that match no rule.")
          Boolean otherwise) {}

  public record Rule(
      @Field(
              label = "Path",
              kind = FieldKind.PATH,
              help =
                  "The value to test, for example payload.type. Not used by 'has tag'."
                      + "\n\nA message that came by an error output can be tested on error.what"
                      + " or error.nodeName.")
          String path,
      @Field(
              label = "Operator",
              kind = FieldKind.SELECT,
              options = {
                "equals",
                "not equals",
                "contains",
                "exists",
                "greater",
                "less",
                "has tag"
              },
              defaultValue = "\"equals\"",
              help =
                  "equals and not equals compare JSON values (1 equals 1.0).\n\n"
                      + "- contains: text contains text, or an array holds a value.\n"
                      + "- exists: the path has a value.\n"
                      + "- greater and less compare numbers, or text alphabetically.\n"
                      + "- has tag: the message carries the tag in Value.")
          String operator,
      @Field(
              label = "Value",
              kind = FieldKind.JSON,
              help = "What to compare with. Not used by 'exists'. For 'has tag' it is the tag.")
          JsonNode value,
      @Field(
              label = "Output",
              required = true,
              help = "The name of the output a matching message is sent to.")
          String output) {}

  private static final Set<String> OPERATORS =
      Set.of("equals", "not equals", "contains", "exists", "greater", "less", "has tag");

  @Override
  public List<String> outputs(Config config) {
    Set<String> names = new LinkedHashSet<>();
    if (config.rules() != null) {
      for (Rule r : config.rules()) {
        if (r.output() != null && !r.output().isBlank()) {
          names.add(r.output().strip());
        }
      }
    }
    if (config.otherwise() == null || config.otherwise()) {
      names.add(OTHERWISE);
    }
    if (names.isEmpty()) {
      names.add(OTHERWISE);
    }
    return List.copyOf(names);
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config config = host.config();
    boolean all = "all".equals(config.mode());
    Set<String> hit = new LinkedHashSet<>();
    if (config.rules() != null) {
      for (Rule rule : config.rules()) {
        if (rule.output() == null || rule.output().isBlank()) {
          continue;
        }
        if (matches(rule, in)) {
          hit.add(rule.output().strip());
          if (!all) {
            break;
          }
        }
      }
    }
    if (hit.isEmpty()) {
      return config.otherwise() == null || config.otherwise()
          ? Outputs.to(OTHERWISE, in)
          : Outputs.none();
    }
    Outputs result = null;
    for (String output : hit) {
      result = result == null ? Outputs.to(output, in) : result.and(output, in);
    }
    return result;
  }

  static boolean matches(Rule rule, Message in) throws NodeError {
    String op = rule.operator() == null ? "equals" : rule.operator();
    if (op.equals("has tag")) {
      return rule.value() != null && in.tags().contains(rule.value().asString());
    }
    JsonNode actual;
    try {
      actual = Path.parse(rule.path()).read(in);
    } catch (IllegalArgumentException e) {
      // the read's own words: a path that is not valid, or a secret that is not there
      throw new NodeError("The path '" + rule.path() + "' in a rule: " + e.getMessage(), e);
    } catch (NullPointerException e) {
      throw new NodeError("A rule has no path.", e);
    }
    JsonNode expected = rule.value();
    return switch (op) {
      case "exists" -> actual != null && !actual.isNull();
      case "equals" -> equal(actual, expected);
      case "not equals" -> !equal(actual, expected);
      case "contains" -> contains(actual, expected);
      case "greater" -> compare(actual, expected) instanceof Integer c && c > 0;
      case "less" -> compare(actual, expected) instanceof Integer c && c < 0;
      default -> throw new NodeError("Unknown operator: " + op);
    };
  }

  private static boolean equal(JsonNode a, JsonNode b) {
    boolean aNone = a == null || a.isNull();
    boolean bNone = b == null || b.isNull();
    if (aNone || bNone) {
      return aNone && bNone;
    }
    if (a.isNumber() && b.isNumber()) {
      return a.decimalValue().compareTo(b.decimalValue()) == 0;
    }
    // A value typed in as text may stand for a number or a boolean in the message.
    if (a.isNumber() && b.isString() || a.isBoolean() && b.isString()) {
      return a.asString().equals(b.asString());
    }
    return a.equals(b);
  }

  private static boolean contains(JsonNode actual, JsonNode expected) {
    if (actual == null || expected == null) {
      return false;
    }
    if (actual.isString()) {
      return actual
          .asString()
          .contains(expected.isString() ? expected.asString() : expected.toString());
    }
    if (actual.isArray()) {
      for (JsonNode item : actual) {
        if (equal(item, expected)) {
          return true;
        }
      }
    }
    return false;
  }

  /** Comparison, or null when the two cannot be compared. */
  private static Integer compare(JsonNode a, JsonNode b) {
    if (a == null || b == null) {
      return null;
    }
    if (a.isNumber() && b.isNumber()) {
      return a.decimalValue().compareTo(b.decimalValue());
    }
    if (a.isNumber() && b.isString()) {
      try {
        return a.decimalValue().compareTo(new java.math.BigDecimal(b.asString().strip()));
      } catch (NumberFormatException e) {
        return null;
      }
    }
    if (a.isString() && b.isString()) {
      return a.asString().compareTo(b.asString());
    }
    return null;
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (config.rules() == null || config.rules().isEmpty()) {
      problems.add(Problem.warning("rules", "No rules: every message leaves by 'otherwise'."));
      return problems;
    }
    for (Rule r : config.rules()) {
      String op = r.operator() == null ? "equals" : r.operator();
      if (!OPERATORS.contains(op)) {
        problems.add(Problem.error("rules", "Unknown operator: " + op));
      }
      if (!op.equals("has tag")) {
        Paths.checkPath("rules", r.path(), problems);
      }
      if (r.output() == null || r.output().isBlank()) {
        problems.add(Problem.error("rules", "Every rule needs an output name."));
      } else if (r.output().strip().equals("error")) {
        problems.add(Problem.error("rules", "'error' is the error output; choose another name."));
      }
      if (op.equals("has tag") && (r.value() == null || !r.value().isString())) {
        problems.add(Problem.error("rules", "'has tag' needs the tag as text in Value."));
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    // with Otherwise output off, a message that matches no rule is dropped
    return Boolean.FALSE.equals(c.otherwise()) ? com.modcron.node.Facts.of(com.modcron.node.Fact.mayDrop()) : com.modcron.node.Facts.none();
  }
}
