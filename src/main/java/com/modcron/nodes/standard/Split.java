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
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;

@NodeType(
    id = "split",
    name = "Split",
    category = "flow-control",
    icon = "arrows-split-2",
    simulateSafe = true,
    description =
        
        """
        Turns one message into several: one for each element of an array, each line or \
        delimiter-separated part of a text, or each key of an object. Each part is a copy of the \
        message (tags, priority and attachments included) with the element as its payload, or \
        written at the 'Part path'. Parts leave by 'out' in order.

        ## Input

        The value at the source path must be an array, text or an object (as the mode says), or \
        the message goes to the error output unchanged. When there is nothing to split, the \
        message is dropped, or goes to the error output if you choose that.

        ## Output

        With 'Keep the original in each part' off (the default for new nodes), a part does not \
        carry the value it was split from, unless the part is written at the same path; the rest \
        of the message is kept. Nodes saved before the setting existed keep the original in each \
        part.

        Every part carries what the Join node needs to put them back: two tags.

        - `split:<depth>:<index>:<count>:<kind>:<group>`: the place of the part (from 0), how many\
         parts there are, array, string or object, and the id of the message that was split.
        - `split-info:<depth>:<delimiter or key>`, for text and objects only.

        Depth is 1, or one more when a part is split again. Do not change these tags if a Join is \
        to follow.

        ## Good to know

        A large result is sent on a few messages at a time, as the nodes after it have room. The rest waits for as long as the nodes after it keep handling messages. If they handle none for the \
        result wait (the setting `modcron.inboxes.result-wait`, 30 seconds by default), the rest is not sent \
        and the message leaves by the error output, saying how many of how many were sent. If this node is \
        stopped or reset, or a deploy changes it, the wait ends at once and the rest is not sent in the \
        same way.

        It is safe to simulate.""")
public class Split implements ProcessNode<Split.Config> {

  public record Config(
      @Field(
              label = "Mode",
              kind = FieldKind.SELECT,
              required = true,
              options = {"array", "string", "object"},
              defaultValue = "\"array\"",
              help =
                  """
                  - array: one part per element.
                  - string: one part per line, or per piece between delimiters.
                  - object: one part per key, the value is the payload and the key is carried in a\
                   tag for Join.""")
          String mode,
      @Field(
              intoMessage = true,
              label = "Source path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = "Where the array, text or object to split is.")
          String sourcePath,
      @Field(
              label = "Part path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  """
                  Where each part's value is written. 'payload' replaces the whole payload.

                  Any other path under payload keeps the rest of the payload, with the part's \
                  value at that path. Join reads the parts from the same path.""")
          String partPath,
      @Field(
              label = "Delimiter",
              kind = FieldKind.TEXT,
              showWhen = "mode=string",
              help =
                  "For text: the exact text that separates the parts, for example , or ; Leave"
                      + " empty to split into lines (on \\n, \\r\\n or \\r).")
          String delimiter,
      @Field(
              label = "Skip empty parts",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "mode=string",
              help =
                  "For text: leave out parts that are empty, such as the one between two"
                      + " delimiters in a row. Indexes and the count then only cover the parts"
                      + " that are kept.")
          Boolean skipEmpty,
      @Field(
              label = "Nothing to split",
              kind = FieldKind.SELECT,
              options = {"drop", "error"},
              defaultValue = "\"drop\"",
              help =
                  """
                  What happens to a message whose array, text or object gives no parts.

                  - drop: nothing is sent.
                  - error: the message goes to the error output.""")
          String whenEmpty,
      @Field(
              label = "Keep the original in each part",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              newNodeValue = "false",
              help =
                  "On: each part also carries the value it was split from (at Source path), when"
                      + " Part path is another path. Off: a part holds only its own value and the"
                      + " rest of the message. Keeping the original costs memory: every part is"
                      + " charged for a copy of the whole original, so an original of 1,000 elements"
                      + " split into 1,000 parts is held 1,000 times over. Nodes saved before this"
                      + " setting existed keep it on.")
          Boolean keepOriginal) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String mode = blank(c.mode()) ? "array" : c.mode();
    String source = blank(c.sourcePath()) ? "payload" : c.sourcePath();
    String target = blank(c.partPath()) ? "payload" : c.partPath();
    JsonNode value;
    try {
      value = Path.parse(source).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad source path: " + e.getMessage(), e);
    }
    if (value == null || value.isNull()) {
      throw new NodeError("There is no value at " + source);
    }

    List<JsonNode> values = new ArrayList<>();
    List<String> infos = new ArrayList<>();
    String kind;
    String delimiterInfo = null;
    switch (mode) {
      case "array" -> {
        if (!value.isArray()) {
          throw new NodeError("The value at " + source + " is not an array");
        }
        kind = "array";
        value.forEach(values::add);
      }
      case "string" -> {
        if (!value.isString()) {
          throw new NodeError("The value at " + source + " is not text");
        }
        kind = "string";
        String text = value.asString();
        List<String> pieces;
        if (c.delimiter() == null || c.delimiter().isEmpty()) {
          delimiterInfo = "\n";
          pieces = text.lines().toList();
        } else {
          delimiterInfo = c.delimiter();
          pieces = splitOn(text, c.delimiter());
        }
        for (String p : pieces) {
          if (p.isEmpty() && Boolean.TRUE.equals(c.skipEmpty())) {
            continue;
          }
          values.add(JsonNodeFactory.instance.stringNode(p));
        }
      }
      case "object" -> {
        if (!value.isObject()) {
          throw new NodeError("The value at " + source + " is not an object");
        }
        kind = "object";
        for (Map.Entry<String, JsonNode> e : value.properties()) {
          values.add(e.getValue());
          infos.add(e.getKey());
        }
      }
      default -> throw new NodeError("Unknown mode: " + mode);
    }

    if (values.isEmpty()) {
      if ("error".equals(c.whenEmpty())) {
        throw new NodeError("There is nothing to split at " + source);
      }
      host.log().debug("Nothing to split at " + source);
      return Outputs.none();
    }

    String group = in.id();
    Path partPath;
    try {
      partPath = Path.parse(target);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad part path: " + e.getMessage(), e);
    }
    // Unless asked to keep it (as saved nodes do), a part does not carry the value it was split
    // from; where the part goes at that same path, it replaces it either way.
    Message base = in;
    if (c.keepOriginal() != null && !c.keepOriginal()) {
      try {
        Path sourceAt = Path.parse(source);
        if (sourceAt.root().equals("payload") && !sourceAt.equals(partPath)) {
          base = sourceAt.write(in, null);
        }
      } catch (IllegalArgumentException e) {
        throw new NodeError("Cannot take the source out of a part: " + e.getMessage(), e);
      }
    }
    // Build the parts first, so a bad part path sends nothing.
    List<Message> parts = new ArrayList<>(values.size());
    for (int i = 0; i < values.size(); i++) {
      Message part;
      try {
        part = partPath.write(base, values.get(i));
      } catch (IllegalArgumentException e) {
        throw new NodeError("Cannot write a part: " + e.getMessage(), e);
      }
      String info = kind.equals("object") ? infos.get(i) : delimiterInfo;
      parts.add(SplitParts.mark(part, group, i, values.size(), kind, info));
    }
    return Outputs.toAllAsRoomAllows("out", parts);
  }

  /** Splits on a literal delimiter, keeping empty pieces (also a trailing one). */
  static List<String> splitOn(String text, String delimiter) {
    List<String> pieces = new ArrayList<>();
    int from = 0;
    while (true) {
      int at = text.indexOf(delimiter, from);
      if (at < 0) {
        pieces.add(text.substring(from));
        return pieces;
      }
      pieces.add(text.substring(from, at));
      from = at + delimiter.length();
    }
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.mode() != null && !List.of("array", "string", "object").contains(c.mode())) {
      problems.add(Problem.error("mode", "Unknown mode: " + c.mode()));
    }
    if (!blank(c.sourcePath())) {
      Paths.checkPath("sourcePath", c.sourcePath(), problems);
    }
    if (!blank(c.partPath())) {
      Paths.checkPath("partPath", c.partPath(), problems);
      if (Path.isValid(c.partPath()) && !Path.parse(c.partPath()).root().equals("payload")) {
        problems.add(Problem.error("partPath", "Parts can only be written under payload."));
      }
    }
    if (c.whenEmpty() != null && !List.of("drop", "error").contains(c.whenEmpty())) {
      problems.add(Problem.error("whenEmpty", "Choose drop or error."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
