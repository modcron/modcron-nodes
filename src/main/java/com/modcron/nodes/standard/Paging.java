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
 * How File Read and CSV read a large file in pages (a handler's result is all or
 * nothing, so a node sends one bounded page per message it handles). A page is the parts, at most
 * Limit of them, then one message on 'more' saying where the next page starts ({@code next}), or
 * one on 'done' when the file is finished. Wiring 'more' back into the node reads the next page:
 * the From field's default, {@code {{payload.next}}}, takes {@code next} from it.
 */
final class Paging {
  private Paging() {}

  /** The From field's default: the previous page's {@code next}, or nothing (the start). */
  static final String FROM_DEFAULT = "\"{{payload.next}}\"";

  /** Help for the outputs, shared. */
  static final String OUTPUTS_HELP =
      " After the page's parts, one more message leaves: by 'more' when the file goes on, with"
          + " 'next' in its payload (where the next page starts), or by 'done' when it is finished."
          + " Wire 'more' back into this node to read the whole file page by page: From reads"
          + " payload.next by default. The last part of a page carries 'next' and 'done' too.";

  /** The paging loop as three nodes, for File Read's help. */
  static final String LOOP_FILE_READ =
      " Example: Manual → File Read (lines) → your node, with File Read's 'more' wired back to"
          + " File Read: it reads on from 'next' until 'done'.";

  /** The paging loop as three nodes, for CSV's help. */
  static final String LOOP_CSV =
      " Example: Manual → File Read → CSV → your node, with CSV's 'more' wired back to CSV: it"
          + " reads on from 'next' until 'done'.";

  /**
   * Where a page starts, as the From field gives it.
   *
   * @param from the line, row (from 1) or byte (from 0) to start at
   * @param offset for lines: the byte the line starts at, when a previous page said so (else -1)
   * @param check what the file's start looked like when the previous page read it (else null)
   * @param total parts sent by the pages before this one
   */
  record Start(long from, long offset, String check, long total, long line, long read) {
    Start(long from, long offset, String check, long total) {
      this(from, offset, check, total, -1, -1);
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
              + cut(s)
              + "', not a "
              + what
              + ": give a number from "
              + first
              + ", or the 'next' of a page this node sent.");
    }
    if (n < first)
      throw new NodeError("From is " + n + "; the first " + what + " is " + first + ".");
    return new Start(n, -1, null, 0);
  }

  private static String cut(String s) {
    return s.length() > 60 ? s.substring(0, 60) + "…" : s;
  }

  /** The From field's problems, without a message. */
  static void check(String field, String template, List<Problem> problems) {
    if (template != null && !template.isBlank()) Paths.checkTemplate(field, template, problems);
  }

  /** The page's own words: the payload of the 'more' or 'done' message. */
  static ObjectNode pagePayload(boolean done, JsonNode next, String countName, long count) {
    ObjectNode p = JsonNodeFactory.instance.objectNode();
    p.put("done", done);
    p.set("next", next == null ? JsonNodeFactory.instance.nullNode() : next);
    p.put(countName, count);
    return p;
  }
}
