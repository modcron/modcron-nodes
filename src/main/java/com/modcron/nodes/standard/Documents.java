// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.JsonNode;

/**
 * What the XML and YAML nodes share: the limits on a document, finding the text to read at a path
 * or in an attachment, and checking the path a result is written to.
 */
final class Documents {
  private Documents() {}

  /** The largest document read, in bytes (UTF-8 for text). */
  static final long MAX_BYTES = 16 * Sizes.MIB;

  /**
   * The deepest nesting of elements, lists or maps, in a document read or a value written: the
   * deepest a message's payload may be, so a document passing it could not be carried on anyway.
   */
  static final int MAX_DEPTH = Json.MAX_NESTING_DEPTH;

  /** The most elements (XML) or nodes (YAML) in a document, after aliases are expanded. */
  static final int MAX_NODES = 1_000_000;

  /**
   * The longest run of characters without whitespace YAML is read with: SnakeYAML takes time
   * quadratic in the length of one unbroken value (1 MiB about a third of a second, 16 MiB about
   * a minute).
   */
  static final int MAX_UNBROKEN = (int) Sizes.MIB;

  /** The most aliases of lists or maps in one YAML document. */
  static final int MAX_ALIASES = 50;

  /** A document passed one of the limits; the message says which and where, in words. */
  static final class LimitError extends RuntimeException {
    LimitError(String message) {
      super(message, null, false, false);
    }
  }

  /**
   * After the server's words when it cannot give the working memory: what was read, its size and
   * what it asked for.
   *
   * @param kind "XML" or "YAML"
   * @param reserved what was asked for ({@link #reserve})
   */
  static String memoryWords(String kind, String words, long documentBytes, long reserved) {
    return "The "
        + kind
        + " in "
        + words
        + " is "
        + Sizes.words(documentBytes)
        + ": counted before reading, its value and the copy made when the result moves on take about "
        + Sizes.words(reserved)
        + ". A smaller document, or one of fewer and larger elements, asks for less.";
  }

  /**
   * What to reserve before reading a document counted at {@code countedBytes} (see {@link
   * DocumentCount}): the value, and the copy the engine makes of the result when it moves on, made
   * while the value is still held. A value that turns out larger than counted grows the reservation
   * as it is read (see {@link WorkBudget}), and is refused in words if the server cannot give it.
   */
  static long reserve(long countedBytes) {
    return countedBytes + 64;
  }

  /** Where a document comes from: text, or one attachment. */
  record Source(String text, Attachment attachment, String words) {
    boolean isAttachment() {
      return attachment != null;
    }
  }

  /**
   * The text or attachment to read. A name in {@code attachmentName} always means that
   * attachment. Without one, a text at {@code property} is read, and otherwise the message's only
   * attachment (File Read sends the file as one).
   *
   * @param kind "XML" or "YAML", for the words
   */
  static Source source(Message in, String property, String attachmentName, String kind)
      throws NodeError {
    return source(in, property, attachmentName, kind, MAX_BYTES);
  }

  /** As {@link #source(Message, String, String, String)}, with the size limit of the node asking. */
  static Source source(
      Message in, String property, String attachmentName, String kind, long maxBytes)
      throws NodeError {
    Source s;
    if (!blank(attachmentName)) {
      Attachment a = in.attachments().get(attachmentName);
      if (a == null)
        throw new NodeError(
            "The message has no attachment named '"
                + attachmentName
                + "'"
                + (in.attachments().isEmpty()
                    ? "; it has none."
                    : "; it has " + String.join(", ", in.attachments().keySet()) + "."));
      s = new Source(null, a, "the attachment " + a.name());
    } else {
      String path = blank(property) ? "payload" : property;
      JsonNode v;
      try {
        v = Path.parse(path).read(in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Property: " + e.getMessage(), e);
      }
      if (v != null && v.isString()) {
        s = new Source(v.asString(), null, "the text at " + path);
      } else if (in.attachments().size() == 1) {
        Attachment a = in.attachments().values().iterator().next();
        s = new Source(null, a, "the attachment " + a.name());
      } else if (in.attachments().size() > 1) {
        throw new NodeError(
            "The message has "
                + in.attachments().size()
                + " attachments ("
                + String.join(", ", in.attachments().keySet())
                + "): name the "
                + kind
                + " in Attachment name.");
      } else if (v == null || v.isNull()) {
        throw new NodeError("There is no " + kind + " text at " + path + ".");
      } else {
        throw new NodeError(
            "The value at "
                + path
                + " is not text (it is "
                + describe(v)
                + "), so it is not read as "
                + kind
                + ".");
      }
    }
    long size = s.isAttachment() ? s.attachment().size() : utf8Size(s.text());
    if (size > maxBytes) throw overSize(kind, s.words(), size, maxBytes);
    return s;
  }

  static NodeError overSize(String kind, String words, long size) {
    return overSize(kind, words, size, MAX_BYTES);
  }

  static NodeError overSize(String kind, String words, long size, long limit) {
    return new NodeError(
        "The "
            + kind
            + " in "
            + words
            + " is "
            + Sizes.count(size)
            + " bytes, over the size limit of "
            + Sizes.words(limit)
            + " ("
            + Sizes.count(limit)
            + " bytes).");
  }

  /** The length of the text in UTF-8, without making the bytes unless it could be near the limit. */
  static long utf8Size(String text) {
    if (text.length() > MAX_BYTES) return text.length(); // already over: bytes are never fewer
    long n = 0;
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (c < 0x80) n++;
      else if (c < 0x800) n += 2;
      else if (Character.isHighSurrogate(c) && i + 1 < text.length()) {
        n += 4;
        i++;
      } else n += 3;
    }
    return n;
  }

  /** Writes the result at the path, or under another name when the path is not writable. */
  static Message write(Message in, String resultPath, String property, JsonNode value)
      throws NodeError {
    String path = !blank(resultPath) ? resultPath : blank(property) ? "payload" : property;
    Message out;
    try {
      out = Path.parse(path).write(in, value);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Result path: " + e.getMessage(), e);
    }
    if (value != null && value.isContainer() && depth(out.payload()) > MESSAGE_DEPTH)
      throw new NodeError(
          "The result is nested deeper than "
              + MESSAGE_DEPTH
              + " levels (the depth limit) at "
              + path
              + ": lists and attribute maps add levels to the elements.");
    return out;
  }

  /** The deepest nesting a message's payload may have (the engine refuses more). */
  static final int MESSAGE_DEPTH = Json.MAX_NESTING_DEPTH;

  /** How deep a value is nested: 0 for a scalar, 1 for a list or object of scalars. Not recursive. */
  static int depth(JsonNode value) {
    int max = 0;
    ArrayDeque<JsonNode> nodes = new ArrayDeque<>();
    ArrayDeque<Integer> depths = new ArrayDeque<>();
    if (value != null) {
      nodes.push(value);
      depths.push(0);
    }
    while (!nodes.isEmpty()) {
      JsonNode n = nodes.pop();
      int d = depths.pop();
      max = Math.max(max, d);
      if (n instanceof tools.jackson.databind.node.ObjectNode o) {
        // forEachEntry, not values(): that would leave a view in every object's map
        o.forEachEntry((k, child) -> {
          nodes.push(child);
          depths.push(d + 1);
        });
      } else if (n.isArray()) {
        for (JsonNode child : n.values()) {
          nodes.push(child);
          depths.push(d + 1);
        }
      }
    }
    return max;
  }

  /** Drops the attachment a document was read from: its content is now in the result. */
  static Message withoutRead(Message m, Source s) {
    return s.isAttachment() ? m.withoutAttachment(s.attachment().name()) : m;
  }

  /**
   * Checks a value to write as YAML: no lists or objects nested deeper than {@link #MAX_DEPTH} and
   * not more than {@link #MAX_NODES} values, counted without recursion, so a value nested far deeper cannot fail the
   * check itself.
   */
  static void checkValue(JsonNode value, String kind) throws NodeError {
    ArrayDeque<JsonNode> nodes = new ArrayDeque<>();
    ArrayDeque<Integer> depths = new ArrayDeque<>();
    nodes.push(value);
    depths.push(1);
    long count = 0;
    while (!nodes.isEmpty()) {
      JsonNode n = nodes.pop();
      int depth = depths.pop();
      if (++count > MAX_NODES)
        throw new NodeError(
            "The value to write as "
                + kind
                + " has more than "
                + Sizes.count(MAX_NODES)
                + " values (the node limit).");
      if (depth > MAX_DEPTH && n != null && n.isContainer())
        throw new NodeError(
            "The value to write as "
                + kind
                + " is nested deeper than "
                + MAX_DEPTH
                + " levels (the depth limit).");
      if (n != null && n.isContainer()) {
        for (JsonNode child : n.values()) {
          nodes.push(child);
          depths.push(depth + 1);
        }
      }
    }
  }

  static String describe(JsonNode v) {
    if (v.isObject()) return "an object";
    if (v.isArray()) return "a list";
    if (v.isNumber()) return "a number";
    if (v.isBoolean()) return "a boolean";
    return "not text";
  }

  /** Paths a result may be written to. */
  private static final Set<String> WRITABLE = Set.of("payload", "tags", "priority");

  /** Adds an error when the path cannot be written to (only payload, tags and priority can). */
  static void checkWritable(String field, String path, List<Problem> problems) {
    if (!blank(path) && Path.isValid(path) && !WRITABLE.contains(Path.parse(path).root()))
      problems.add(
          Problem.error(
              field,
              "Only payload, tags and priority can be written: "
                  + path
                  + (field.equals("property") ? ". Give a Result path." : "")));
  }

  static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  /** What a refused growth of a written document says asks for less. */
  static String writeHint(String what) {
    return "The "
        + what
        + " written grows past the working memory the server can give now: a smaller value asks"
        + " for less.";
  }

  /**
   * The working memory a document written out as an attachment starts from, waiting for it as a
   * read does: a first step, grown as the bytes are written ({@link CountedBytes}).
   *
   * @throws com.modcron.node.Overloaded in words if there is none now
   */
  static com.modcron.node.MemoryLease writeLease(com.modcron.node.NodeMemory memory, String what) {
    return WorkWait.reserve(memory, WorkBudget.STEP, writeHint(what));
  }

  /**
   * The message with these bytes, made in {@code lease}'s room, as an attachment without a copy.
   * On a host without a server it is a plain attachment, copied onto the message.
   */
  static Message attach(
      Message out,
      com.modcron.node.MemoryLease lease,
      String name,
      String contentType,
      byte[] bytes) {
    try {
      return out.withAttachment(lease.attachment(name, contentType, bytes));
    } catch (UnsupportedOperationException noServer) {
      return out.withAttachment(name, contentType, bytes);
    }
  }
}
