// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;

/**
 * What the list nodes (List, Compare Lists, Combine Lists) share: reading the list at a path,
 * fields inside an element, the order of values of mixed kinds, equal values, and the estimate of
 * what a result holds.
 */
final class Lists {
  private Lists() {}

  /** The most elements a result list may have. */
  static final int MAX_ELEMENTS = 1_000_000;

  /** For a node's help: how values of mixed kinds are ordered and compared. */
  static final String ORDER_HELP =
      " Values of different kinds sort numbers first, then text, then true/false, then lists and"
          + " objects (which keep their order among themselves); a missing field or null always"
          + " comes last, in either order. Text sorts by character code, not by language, so"
          + " \"B\" sorts before \"a\" and \"Z\" before \"a\". Numbers are equal when their values"
          + " are (1 and 1.0).";

  /** The list at a path, or a refusal naming the path and what was found. */
  static ArrayNode read(Message in, String field, String label, String path) throws NodeError {
    JsonNode v;
    try {
      v = Path.parse(path).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError(label + ": " + e.getMessage(), e);
    }
    if (v instanceof ArrayNode a) return a;
    throw new NodeError(
        label
            + " is "
            + path
            + ", which "
            + (v == null ? "is not in the message" : "holds " + kind(v) + ", not a list")
            + ".");
  }

  /** The kind of a value, in words for a refusal. */
  static String kind(JsonNode v) {
    if (v == null) return "nothing";
    if (v.isNull()) return "null";
    if (v.isObject()) return "an object";
    if (v.isArray()) return "a list";
    if (v.isNumber()) return "a number";
    if (v.isBoolean()) return "true or false";
    if (v.isString()) return "text";
    return "a value that is not JSON";
  }

  // ------------------------------------------------------------------ fields inside an element

  /**
   * A field inside an element, such as {@code customer.id} or {@code tags[0]}; empty: the element.
   */
  record ElementField(String text, List<Path.Segment> segments) {
    JsonNode read(JsonNode element) {
      if (segments.isEmpty()) return element;
      return Path.navigate(element, segments);
    }

    boolean whole() {
      return segments.isEmpty();
    }
  }

  /** Parses a field inside an element; throws IllegalArgumentException in words. */
  static ElementField field(String text) {
    String t = text == null ? "" : text.strip();
    if (t.isEmpty()) return new ElementField("", List.of());
    Path p;
    try {
      if (t.startsWith(".")) throw new IllegalArgumentException();
      p = Path.parse("payload" + (t.startsWith("[") ? "" : ".") + t);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "'"
              + t
              + "' is not a field: write names joined by dots, with [n] for a place in a list,"
              + " such as customer.id or tags[0].");
    }
    for (Path.Segment s : p.segments())
      if (!(s instanceof Path.Name) && !(s instanceof Path.Index))
        throw new IllegalArgumentException("Not a field inside an element: " + t);
    return new ElementField(t, p.segments());
  }

  /** A field inside an element for a node: a refusal in words when it is not valid. */
  static ElementField field(String label, String text) throws NodeError {
    try {
      return field(text);
    } catch (IllegalArgumentException e) {
      throw new NodeError(label + ": " + e.getMessage(), e);
    }
  }

  /** Adds an error when the text is not a valid field inside an element (empty is valid). */
  static void checkField(String name, String text, List<Problem> problems) {
    try {
      field(text);
    } catch (IllegalArgumentException e) {
      problems.add(Problem.error(name, e.getMessage()));
    }
  }

  /** Adds an error when the path is given but not valid or not writable. */
  static void checkResultPath(String name, String text, List<Problem> problems) {
    if (Documents.blank(text)) return;
    Paths.checkPath(name, text, problems);
    Documents.checkWritable(name, text.strip(), problems);
  }

  // ------------------------------------------------------------------ order

  /** No value: missing or null. */
  static boolean absent(JsonNode v) {
    return v == null || v.isNull() || v.isMissingNode();
  }

  private static int rank(JsonNode v) {
    if (v.isNumber()) return 0;
    if (v.isString()) return 1;
    if (v.isBoolean()) return 2;
    return 3;
  }

  /**
   * Compares two values that are not absent: numbers by value, text by character code, false before
   * true; lists and objects are equal among themselves (they keep their order).
   */
  static int compare(JsonNode a, JsonNode b) {
    int ra = rank(a), rb = rank(b);
    if (ra != rb) return Integer.compare(ra, rb);
    return switch (ra) {
      case 0 -> compareNumbers(a, b);
      case 1 -> compareText(a.asString(), b.asString());
      case 2 -> Boolean.compare(a.asBoolean(), b.asBoolean());
      default -> 0;
    };
  }

  static int compareNumbers(JsonNode a, JsonNode b) {
    if (a.isIntegralNumber()
        && b.isIntegralNumber()
        && a.canConvertToLong()
        && b.canConvertToLong()) return Long.compare(a.asLong(), b.asLong());
    if (nonFinite(a) || nonFinite(b)) return Double.compare(a.asDouble(), b.asDouble());
    return number(a).compareTo(number(b));
  }

  private static BigDecimal number(JsonNode n) {
    return n.decimalValue();
  }

  /**
   * A floating-point number that is not finite (NaN or an infinity), which has no decimal value.
   */
  static boolean nonFinite(JsonNode n) {
    return (n.isDouble() || n.isFloat()) && !Double.isFinite(n.asDouble());
  }

  /** By Unicode code point, so text outside the basic plane sorts after the rest. */
  static int compareText(String a, String b) {
    int i = 0, j = 0;
    while (i < a.length() && j < b.length()) {
      int ca = a.codePointAt(i), cb = b.codePointAt(j);
      if (ca != cb) return Integer.compare(ca, cb);
      i += Character.charCount(ca);
      j += Character.charCount(cb);
    }
    return Integer.compare(a.length() - i, b.length() - j);
  }

  // ------------------------------------------------------------------ equal values

  /**
   * Whether two values are the same: numbers by value (1 and 1.0), objects whatever the order of
   * their fields, lists element by element; absent equals absent.
   */
  static boolean same(JsonNode a, JsonNode b) {
    if (absent(a) || absent(b)) return absent(a) && absent(b);
    ArrayDeque<JsonNode[]> todo = new ArrayDeque<>();
    todo.push(new JsonNode[] {a, b});
    while (!todo.isEmpty()) {
      JsonNode[] p = todo.pop();
      JsonNode x = p[0], y = p[1];
      if (absent(x) || absent(y)) {
        if (absent(x) && absent(y)) continue;
        return false;
      }
      if (x.isNumber() && y.isNumber()) {
        if (compareNumbers(x, y) != 0) return false;
      } else if (x.isObject() && y.isObject()) {
        if (x.size() != y.size()) return false;
        for (Map.Entry<String, JsonNode> e : x.properties()) {
          JsonNode other = y.get(e.getKey());
          if (other == null) return false;
          todo.push(new JsonNode[] {e.getValue(), other});
        }
      } else if (x.isArray() && y.isArray()) {
        if (x.size() != y.size()) return false;
        for (int i = 0; i < x.size(); i++) todo.push(new JsonNode[] {x.get(i), y.get(i)});
      } else if (x.getNodeType() != y.getNodeType() || !x.equals(y)) {
        return false;
      }
    }
    return true;
  }

  /**
   * A hash that agrees with {@link #same}. Recursive, without allocating: a message's values are
   * nested at most 200 levels deep (the engine's limit).
   */
  static int hash(JsonNode x) {
    if (absent(x)) return 0;
    if (x.isNumber()) return numberHash(x);
    if (x.isString()) return x.asString().hashCode();
    if (x.isObject()) {
      // the order of fields does not matter: add the hashes of names and values up
      int sum = 7;
      for (Map.Entry<String, JsonNode> e : x.properties())
        sum += e.getKey().hashCode() * 31 + hash(e.getValue());
      return sum;
    }
    if (x.isArray()) {
      int h = 11;
      for (int i = 0; i < x.size(); i++) h = 31 * h + hash(x.get(i));
      return h;
    }
    return x.hashCode();
  }

  private static int numberHash(JsonNode n) {
    if (nonFinite(n)) return Double.hashCode(n.asDouble());
    if (n.isIntegralNumber() && n.canConvertToLong()) return Long.hashCode(n.asLong());
    BigDecimal d = number(n);
    try {
      return Long.hashCode(d.longValueExact());
    } catch (ArithmeticException e) {
      return d.stripTrailingZeros().hashCode();
    }
  }

  /** A value as a key of a hash map, by {@link #same} and {@link #hash}. */
  static final class Key {
    final JsonNode[] parts;
    private final int hash;

    Key(JsonNode... parts) {
      this.parts = parts;
      int h = 1;
      for (JsonNode p : parts) h = 31 * h + hash(p);
      this.hash = h;
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof Key k) || k.hash != hash || k.parts.length != parts.length) return false;
      for (int i = 0; i < parts.length; i++) if (!same(parts[i], k.parts[i])) return false;
      return true;
    }
  }

  // ------------------------------------------------------------------ memory

  /** What one entry of a list of references takes (a reference in a growing list). */
  static final long PER_ELEMENT = 8;

  /** What one entry of a hash map takes (the entry, its key and the table's share). */
  static final long PER_ENTRY = 96;

  /**
   * What the engine's copy of a message takes for each list or object and each value in one:
   * measured, a list of 20,000 records of three fields took about 265 bytes a record in each copy
   * (a record and its three values: 4 counted here).
   */
  static final long COPY_PER_VALUE = 72;

  /**
   * What a result list made of these elements holds: the list's own slots (the elements are the
   * input's, shared) and the engine's two copies of the result as the message moves on (measured:
   * the result message held two copies of its lists and objects at the peak).
   */
  static long resultEstimate(long elements, long containers) {
    return 64
        + PER_ELEMENT * elements
        + 2 * (64 + PER_ELEMENT * elements + COPY_PER_VALUE * containers);
  }

  /** Lists and objects in these values, each counted, without recursion. */
  static long containers(Iterable<JsonNode> values) {
    long n = 0;
    ArrayDeque<JsonNode> todo = new ArrayDeque<>();
    for (JsonNode v : values) {
      if (v == null || !v.isContainer()) continue;
      todo.push(v);
      while (!todo.isEmpty()) {
        JsonNode x = todo.pop();
        n += 1 + x.size();
        for (JsonNode c : x.values()) if (c.isContainer()) todo.push(c);
      }
    }
    return n;
  }

  /** A refusal for a result over {@link #MAX_ELEMENTS}. */
  static NodeError tooMany(long n, String what) {
    return new NodeError(
        "The result would have "
            + Sizes.count(n)
            + " elements, over the limit of "
            + Sizes.count(MAX_ELEMENTS)
            + ": nothing was made. "
            + what);
  }
}
