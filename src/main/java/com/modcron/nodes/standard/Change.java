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
    id = "change",
    name = "Change",
    category = "basics",
    icon = "adjustments-horizontal",
    description =
        """
        Sets or removes values at paths in the message, adds and removes tags, and sets the \
        priority, without code. Rules run in order, top to bottom.

        ## Input

        A text value may use `{{path}}` to take a value from the message. `{{secrets.name}}` \
        inserts a secret: the value is then part of the message, and the message log and Debug \
        show it (the check warns). A secret that is not there is an error of that message.

        ## Errors

        A message that cannot be changed (for example a path that goes past the end of an \
        array) leaves by the error output.""",
    simulateSafe = true)
public class Change implements ProcessNode<Change.Config> {

  public record Config(
      @Field(
              label = "Set",
              kind = FieldKind.ROWS,
              help =
                  "Path and value pairs, applied in order. Only payload, tags and priority can be"
                      + " written.\n\nA row with no value removes the field at the path.")
          List<SetRule> set,
      @Field(label = "Add tags", kind = FieldKind.LIST, help = "Tags to add to the message.")
          List<String> addTags,
      @Field(
              label = "Remove tags",
              kind = FieldKind.LIST,
              help = "Tags to remove from the message.")
          List<String> removeTags,
      @Field(
              label = "Priority",
              help = "Set the priority, 0 to 9. 0 is the most urgent.\n\nLeave empty to keep it.")
          Integer priority) {}

  public record SetRule(
      @Field(
              label = "Path",
              kind = FieldKind.PATH,
              required = true,
              help = "Where to write, for example payload.customer.id.")
          String path,
      @Field(
              intoMessage = true,
              label = "Value",
              kind = FieldKind.JSON,
              templates = true,
              help =
                  "Any JSON value. A text value may contain {{path}} to insert a value from the"
                      + " message. {{secrets.name}} inserts a secret, which is then in the message.")
          JsonNode value) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config config = host.config();
    Message out = in;
    try {
      if (config.set() != null) {
        for (SetRule rule : config.set()) {
          JsonNode value = Paths.renderStrings(rule.value(), out);
          out = Path.parse(rule.path()).write(out, value);
        }
      }
      if (config.addTags() != null || config.removeTags() != null) {
        Set<String> tags = new LinkedHashSet<>(out.tags());
        if (config.addTags() != null) {
          config.addTags().stream().filter(t -> t != null && !t.isBlank()).forEach(tags::add);
        }
        if (config.removeTags() != null) {
          config.removeTags().forEach(tags::remove);
        }
        out = out.withTags(tags);
      }
      if (config.priority() != null) {
        out = out.withPriority(config.priority());
      }
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage(), e);
    }
    return Outputs.to("out", out);
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (config.set() != null) {
      for (SetRule rule : config.set()) {
        Paths.checkPath("set", rule.path(), problems);
        if (rule.path() != null && Path.isValid(rule.path())) {
          String root = Path.parse(rule.path()).root();
          if (!Set.of("payload", "tags", "priority").contains(root)) {
            problems.add(
                Problem.error(
                    "set", "Only payload, tags and priority can be written: " + rule.path()));
          }
        }
        if (rule.value() != null && rule.value().isString()) {
          Paths.checkTemplate("set", rule.value().asString(), problems);
        }
      }
    }
    if (config.priority() != null && (config.priority() < 0 || config.priority() > 9)) {
      problems.add(Problem.error("priority", "Priority is 0 to 9."));
    }
    boolean empty =
        (config.set() == null || config.set().isEmpty())
            && (config.addTags() == null || config.addTags().isEmpty())
            && (config.removeTags() == null || config.removeTags().isEmpty())
            && config.priority() == null;
    if (empty) {
      problems.add(Problem.warning(null, "This node changes nothing."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    // the tags it adds are fixed by its config (one with a {{ }} may differ per message)
    java.util.List<com.modcron.node.Fact> adds = new java.util.ArrayList<>();
    if (c.addTags() != null)
      for (String t : c.addTags())
        if (t != null && !t.isBlank() && !t.contains("{{")) adds.add(com.modcron.node.Fact.addsTag(t));
    return com.modcron.node.Facts.of(adds);
  }
}
