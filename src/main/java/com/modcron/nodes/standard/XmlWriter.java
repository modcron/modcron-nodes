// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeError;
import java.util.Map;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;

/**
 * Writes a JSON value as XML, by the same conventions {@link XmlReader} reads: keys that start
 * with the attribute prefix are attributes, the text key is the element's text, a list is a
 * repeated element. Nesting and the number of elements are checked as they are written.
 */
final class XmlWriter {
  /** How keys become elements and attributes, and how the text looks. */
  record Options(
      String attributePrefix,
      String textKey,
      String rootElement,
      boolean declaration,
      boolean pretty) {}

  private static final Pattern NAME =
      Pattern.compile("[\\p{L}_:][\\p{L}\\p{N}_:.\\-\\u00B7\\p{M}]*");

  private final Options o;
  private final Out sb;

  /** Where the text goes: a string, or UTF-8 bytes counted in working memory. */
  private static final class Out {
    private final StringBuilder text;
    private final CountedBytes bytes;

    Out(StringBuilder text, CountedBytes bytes) {
      this.text = text;
      this.bytes = bytes;
    }

    Out append(char c) {
      if (text != null) text.append(c);
      else bytes.append(c);
      return this;
    }

    Out append(String s) {
      if (text != null) text.append(s);
      else bytes.append(s);
      return this;
    }

    int length() {
      return text != null ? text.length() : bytes.length();
    }
  }
  private long elements;

  private XmlWriter(Options o, Out out) {
    this.o = o;
    this.sb = out;
  }

  static String write(JsonNode value, Options o) throws NodeError {
    StringBuilder text = new StringBuilder();
    new XmlWriter(o, new Out(text, null)).run(value);
    return text.toString();
  }

  /**
   * The document as UTF-8 bytes, written into {@code out}, counted in working memory as it grows
   * (never an uncounted string first).
   */
  static byte[] write(JsonNode value, Options o, CountedBytes out) throws NodeError {
    new XmlWriter(o, new Out(null, out)).run(value);
    return out.bytes();
  }

  private boolean isAttribute(String key) {
    return key.startsWith(o.attributePrefix()) && key.length() > o.attributePrefix().length();
  }

  private void run(JsonNode value) throws NodeError {
    String root;
    JsonNode content;
    if (value != null && value.isObject() && value.size() == 1) {
      Map.Entry<String, JsonNode> only = value.properties().iterator().next();
      if (!isAttribute(only.getKey()) && !only.getKey().equals(o.textKey())) {
        root = only.getKey();
        content = only.getValue();
      } else {
        root = o.rootElement();
        content = value;
      }
    } else {
      root = o.rootElement();
      content = value;
    }
    if (content != null && content.isArray())
      throw new NodeError(
          "The value is a list, which would be several '"
              + root
              + "' elements at the top, and an XML document has one: put the list under a key.");
    if (o.declaration()) {
      sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
    }
    element(root, content, 1);
  }

  private void element(String name, JsonNode v, int depth) throws NodeError {
    if (v != null && v.isArray()) {
      for (JsonNode item : v) {
        if (item != null && item.isArray())
          throw new NodeError(
              "'" + name + "' holds a list inside a list, which XML cannot show: flatten it.");
        element(name, item, depth);
      }
      return;
    }
    if (depth > Documents.MAX_DEPTH)
      throw new NodeError(
          "The value is nested deeper than "
              + Documents.MAX_DEPTH
              + " levels (the depth limit): the element '"
              + name
              + "' would open level "
              + depth
              + ".");
    if (++elements > Documents.MAX_NODES)
      throw new NodeError(
          "The value has more than "
              + Sizes.count(Documents.MAX_NODES)
              + " elements (the element limit).");
    checkName(name, "element");
    indent(depth);
    if (v == null || v.isNull() || v.isMissingNode()) {
      sb.append('<').append(name).append("/>");
      return;
    }
    if (!v.isObject()) {
      sb.append('<').append(name).append('>');
      text(v.asString(), name);
      sb.append("</").append(name).append('>');
      return;
    }
    sb.append('<').append(name);
    String text = null;
    boolean children = false;
    for (Map.Entry<String, JsonNode> e : v.properties()) {
      String key = e.getKey();
      JsonNode val = e.getValue();
      if (isAttribute(key)) {
        if (val == null || val.isNull()) continue;
        if (val.isContainer())
          throw new NodeError(
              "The attribute '"
                  + key
                  + "' of '"
                  + name
                  + "' holds "
                  + Documents.describe(val)
                  + ": an attribute is one text, number or boolean.");
        String an = key.substring(o.attributePrefix().length());
        checkName(an, "attribute");
        sb.append(' ').append(an).append("=\"");
        escape(val.asString(), name, true);
        sb.append('"');
      } else if (key.equals(o.textKey())) {
        if (val != null && val.isContainer())
          throw new NodeError(
              "The text key '" + key + "' of '" + name + "' holds " + Documents.describe(val) + ".");
        if (val != null && !val.isNull()) text = val.asString();
      } else {
        children = true;
      }
    }
    if (!children && (text == null || text.isEmpty())) {
      sb.append("/>");
      return;
    }
    sb.append('>');
    if (text != null) text(text, name);
    if (children) {
      for (Map.Entry<String, JsonNode> e : v.properties()) {
        String key = e.getKey();
        if (isAttribute(key) || key.equals(o.textKey())) continue;
        element(key, e.getValue(), depth + 1);
      }
      indent(depth);
    }
    sb.append("</").append(name).append('>');
  }

  /** Pretty printing: each element on its own line, two spaces for each level. */
  private void indent(int depth) {
    if (!o.pretty()) return;
    if (sb.length() > 0) sb.append('\n');
    sb.append("  ".repeat(depth - 1));
  }

  private static void checkName(String name, String what) throws NodeError {
    if (!NAME.matcher(name).matches())
      throw new NodeError(
          "'" + name + "' cannot be an XML " + what + " name: start with a letter, _ or :, and use"
              + " letters, digits, _ : . - after that.");
  }

  private void text(String s, String owner) throws NodeError {
    escape(s, owner, false);
  }

  private void escape(String s, String owner, boolean attribute) throws NodeError {
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      switch (c) {
        case '&' -> sb.append("&amp;");
        case '<' -> sb.append("&lt;");
        case '>' -> sb.append("&gt;");
        case '"' -> sb.append(attribute ? "&quot;" : "\"");
        case '\t', '\n', '\r' -> {
          if (attribute) sb.append("&#x").append(Integer.toHexString(c).toUpperCase()).append(';');
          else sb.append(c);
        }
        default -> {
          boolean pair =
              Character.isHighSurrogate(c)
                  && i + 1 < s.length()
                  && Character.isLowSurrogate(s.charAt(i + 1));
          if (pair) {
            sb.append(c).append(s.charAt(++i));
          } else if (c < 0x20 || Character.isSurrogate(c) || c == 0xFFFE || c == 0xFFFF) {
            throw new NodeError(
                "The text of '"
                    + owner
                    + "' has a character XML cannot hold (U+"
                    + String.format("%04X", (int) c)
                    + ").");
          } else {
            sb.append(c);
          }
        }
      }
    }
  }
}
