// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import java.util.List;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * How File Read and CSV read a file as one bounded page (a handler's result is all or nothing): at
 * most Limit parts, and no more than about a fixed cost as the inboxes count it, then one message
 * on 'done'. A file with more is refused in words unless From names where a page starts, and that
 * page's 'done' message says where the next one starts ({@code next}).
 */
final class Paging {
  private Paging() {}

  /** The From field's default: the previous page's {@code next}, or nothing (the start). */
  static final String FROM_DEFAULT = "\"{{payload.next}}\"";

  /**
   * About what a page may cost as the inboxes count it (twice its JSON, a few dozen bytes for each
   * value, its history): CSV rows up to this many bytes, File Read lines up to the second figure,
   * measured safe with two nodes at once on a server of 128 MB. More is refused in words.
   */
  static final long CSV_PAGE_COST = 4 * Sizes.MIB;

  static final long LINES_PAGE_COST = Sizes.MIB;

  /** What one part of a page costs in an inbox: its values and its characters. */
  static long partCost(long values, long chars) {
    return 600 + 60 * values + 2 * chars;
  }

  /** Whether this start is the whole file's (From empty), not a page a flow asked for by From. */
  static boolean wholeFile(Start s) {
    return !s.given();
  }

  /** What both nodes say of the outputs and of a file bigger than one page. */
  static final String ONE_PAGE_HELP =
      " A file is read as one page: a file with more than one page (more than Limit, or more than"
          + " the page's size as the inboxes count it) is refused, in words, with nothing sent, never"
          + " cut short; set From to read a page from a given start, and the 'done' message then"
          + " says where the next page starts (its payload.next). The page is sent all or nothing:"
          + " when the nodes after it cannot take all of it, one error leaves by the error output"
          + " instead."
          + " A file of any size is read with File Read's Read as: stream, into Stream Buffer.";

  /**
   * Where a page starts, as the From field gives it.
   *
   * @param from the line, row (from 1) or byte (from 0) to start at
   * @param offset for lines: the byte the line starts at, when a previous page said so (else -1)
   * @param check what the file's start looked like when the previous page read it (else null)
   * @param total parts sent by the pages before this one
   */
  record Start(
      long from, long offset, String check, long total, long line, long read, boolean given) {
    Start(long from, long offset, String check, long total) {
      this(from, offset, check, total, -1, -1, false);
    }

    Start(long from, long offset, String check, long total, long line, long read) {
      this(from, offset, check, total, line, read, true);
    }
  }

  /**
   * Reads the From field: empty (the start), a number, or the {@code next} object of a previous
   * page.
   *
   * @param first where a file starts when nothing is given (1 for lines and rows, 0 for bytes)
   */
  static Start start(String template, Message in, long first, String what) throws NodeError {
    if (template == null || template.isBlank()) return new Start(first, -1, null, 0);
    String t = template.strip();
    JsonNode v;
    if (t.startsWith("{{") && t.endsWith("}}") && t.indexOf("{{", 2) < 0) {
      String p = t.startsWith("{{{") ? t.substring(3, t.length() - 3) : t.substring(2, t.length() - 2);
      try {
        v = Path.parse(p.strip()).read(in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("From: " + e.getMessage(), e);
      }
    } else {
      String text;
      try {
        text = Path.render(t, in).strip();
      } catch (IllegalArgumentException e) {
        throw new NodeError("From: " + e.getMessage(), e);
      }
      v = text.isEmpty() ? null : JsonNodeFactory.instance.stringNode(text);
    }
    if (v == null || v.isNull() || (v.isString() && v.asString().isBlank()))
      return new Start(first, -1, null, 0);
    if (v.isObject()) {
      JsonNode f = v.get("from");
      if (f == null || !f.canConvertToExactIntegral() || f.asLong() < first)
        throw new NodeError(
            "From is an object without a 'from' "
                + what
                + " in it: give a number, or the 'next' of a page this node sent.");
      JsonNode o = v.get("offset");
      JsonNode c = v.get("check");
      JsonNode n = v.get("total");
      JsonNode l = v.get("line");
      JsonNode r = v.get("read");
      return new Start(
          f.asLong(),
          o != null && o.canConvertToExactIntegral() ? o.asLong() : -1,
          c != null && c.isString() ? c.asString() : null,
          n != null && n.canConvertToExactIntegral() ? n.asLong() : 0,
          l != null && l.canConvertToExactIntegral() ? l.asLong() : -1,
          r != null && r.canConvertToExactIntegral() ? r.asLong() : -1);
    }
    String s = v.isString() ? v.asString().strip() : v.toString();
    long n;
    try {
      n = Long.parseLong(s);
    } catch (NumberFormatException e) {
      throw new NodeError(
          "From is '"
              + (Paths.namesSecret(t) ? Path.renderShown(t, in).strip() : cut(s))
              + "', not a "
              + what
              + ": give a number from "
              + first
              + ", or the 'next' of a page this node sent.");
    }
    if (n < first)
      throw new NodeError("From is " + n + "; the first " + what + " is " + first + ".");
    return new Start(n, -1, null, 0, -1, -1, true);
  }

  private static String cut(String s) {
    return s.length() > 60 ? s.substring(0, 60) + "…" : s;
  }

  /** The From field's problems, without a message. */
  static void check(String field, String template, List<Problem> problems) {
    if (template != null && !template.isBlank()) Paths.checkTemplate(field, template, problems);
  }

  /** The page's own words: the payload of the 'done' message. */
  static ObjectNode pagePayload(boolean done, JsonNode next, String countName, long count) {
    ObjectNode p = JsonNodeFactory.instance.objectNode();
    p.put("done", done);
    p.set("next", next == null ? JsonNodeFactory.instance.nullNode() : next);
    p.put(countName, count);
    return p;
  }
}
