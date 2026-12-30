// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.nodes.standard.Lists.ElementField;
import com.modcron.nodes.standard.Lists.Key;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "list",
    name = "List",
    category = "data",
    icon = "list-details",
    simulateSafe = true,
    description =
        """
        Works on the list at List (payload by default) and writes the result at Result path \
        (the same place if empty); one message leaves by 'out'. To make one list of many \
        messages use Batch or Join; this node works on a list a message already holds.

        ## What it does

        Operations:

        - sort: by a field of each element, or the element itself, ascending or descending, \
        with an optional second field; stable, so equal elements keep their order.
        - limit: keep the first or last Count elements: 'keep the newest 10' is sort by time \
        descending, then limit 10.
        - remove duplicates: compare whole elements or chosen fields; the first of each is \
        kept; the number removed can be written at Count path.
        - aggregate: one list per field: Fields `customer.name` and `total` give \
        `{"customer.name": [...], "total": [...]}`, a list for each field, in the order of the \
        elements.
        - summarize: count, count unique, sum, average, min, max or concatenate of fields, for \
        the whole list or for each value of Group by.

        Values of different kinds sort numbers first, then text, then true/false, then lists \
        and objects (which keep their order among themselves); a missing field or null always \
        comes last, in either order. Text sorts by character code, not by language, so "B" \
        sorts before "a" and "Z" before "a". Numbers are equal when their values are (1 and \
        1.0).

        ## Limits

        A result over 1,000,000 elements or a concatenated text over 1 MB is refused. The \
        server reserves working memory for the result before it is built; summarize with Group \
        by asks for the result's memory once the groups are counted, and is refused in words \
        if there is none then.

        How long a list may be depends on the server's memory and on what else it holds. Of two \
        arriving together, one may wait for the other's working memory or be refused it (summarize with \
        a group for nearly every record does that: one gives its result, the other is refused). \
        A list too long for what the server can give may wait for working memory or be refused it.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        Goes to the error output in words, with the message unchanged:

        - List is not in the message or is not a list (the words name the path and what was \
        found);
        - a field that is not valid;
        - sum or average of a value that is not a number, or is one too large or too small to \
        add up (naming the field and the element);
        - a result over 1,000,000 elements or a concatenated text over 1 MB;
        - a Result path or Count path that cannot be written;
        - no working memory for the result (in the server's words).

        ## Good to know

        It changes only the message, so it is safe to simulate.""")
public class ListNode implements ProcessNode<ListNode.Config> {
  static final String SORT = "sort";
  static final String LIMIT = "limit";
  static final String REMOVE_DUPLICATES = "remove-duplicates";
  static final String AGGREGATE = "aggregate";
  static final String SUMMARIZE = "summarize";
  static final List<String> OPERATIONS =
      List.of(SORT, LIMIT, REMOVE_DUPLICATES, AGGREGATE, SUMMARIZE);

  static final String ASCENDING = "ascending";
  static final String DESCENDING = "descending";
  static final String FIRST = "first";
  static final String LAST = "last";
  static final String WHOLE = "whole-element";
  static final String CHOSEN = "chosen-fields";

  static final List<String> SUMMARY_OPERATIONS =
      List.of("count", "count-unique", "sum", "average", "min", "max", "concatenate");

  /** The longest concatenated text, in characters. */
  static final long MAX_TEXT = Sizes.MIB;

  /**
   * Records of a few fields ({"i":1,"v":"ab3","g":1}) a list may hold and be worked on on the
   * smallest server (128 MB) once it has run a while, two at once with at least one result (summarize
   * with a group for every record: one result and one refusal): measured on a real server and by
   * ListSmallHeapTest, stated in the help.
   */
  static final int SMALLEST_RECORDS = 10_000;

  /** After the server's words, when a wait for working memory ran out. */
  static final String HINT = "A shorter list asks for less.";

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {SORT, LIMIT, REMOVE_DUPLICATES, AGGREGATE, SUMMARIZE},
              defaultValue = "\"" + SORT + "\"",
              help =
                  "What to do with the list.\n\n"
                  + "- sort: put the elements in order.\n"
                  + "- limit: keep the first or last few.\n"
                  + "- remove-duplicates: keep the first of each element that is the "
                  + "same.\n"
                  + "- aggregate: one list per field.\n"
                  + "- summarize: count, sum, average and more, for the whole list "
                  + "or per group.")
          String operation,
      @Field(
              label = "List",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = "Where the list is, for example payload.orders.")
          String list,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              help =
                  "Where to write the result. Leave empty to write it in place of the list. Only"
                      + " payload, tags and priority can be written.")
          String resultPath,
      @Field(
              label = "Field",
              kind = FieldKind.TEXT,
              showWhen = "operation=sort",
              help =
                  "The field of each element to sort by, for example price or customer.name."
                      + " Leave empty to sort by the element itself (a list of numbers or text).")
          String field,
      @Field(
              label = "Order",
              kind = FieldKind.SELECT,
              options = {ASCENDING, DESCENDING},
              defaultValue = "\"" + ASCENDING + "\"",
              showWhen = "operation=sort",
              help = "ascending: smallest first (A to Z, oldest first). descending: largest first.")
          String order,
      @Field(
              label = "Then by",
              kind = FieldKind.TEXT,
              showWhen = "operation=sort",
              help =
                  "A second field, for elements whose first field is equal. Leave empty for"
                      + " none.")
          String thenBy,
      @Field(
              label = "Then by order",
              kind = FieldKind.SELECT,
              options = {ASCENDING, DESCENDING},
              defaultValue = "\"" + ASCENDING + "\"",
              showWhen = "operation=sort",
              help = "The order for Then by.")
          String thenOrder,
      @Field(
              label = "Count",
              kind = FieldKind.NUMBER,
              defaultValue = "10",
              showWhen = "operation=limit",
              help = "How many elements to keep. A list that has no more is kept whole.")
          Integer count,
      @Field(
              label = "Keep",
              kind = FieldKind.SELECT,
              options = {FIRST, LAST},
              defaultValue = "\"" + FIRST + "\"",
              showWhen = "operation=limit",
              help = "first: the first Count elements. last: the last Count elements.")
          String keep,
      @Field(
              label = "Compare",
              kind = FieldKind.SELECT,
              options = {WHOLE, CHOSEN},
              defaultValue = "\"" + WHOLE + "\"",
              showWhen = "operation=remove-duplicates",
              help =
                  "whole-element: elements are duplicates when they are the same in every field."
                      + " chosen-fields: when they are the same in the fields listed in Fields.")
          String compare,
      @Field(
              label = "Fields",
              kind = FieldKind.LIST,
              showWhen = "operation=remove-duplicates|aggregate",
              help =
                  "Fields of each element, for example email or customer.id.\n\n"
                  + "- remove-duplicates (with Compare chosen-fields): the fields to "
                  + "compare.\n"
                  + "- aggregate: the fields to make lists of; each becomes a key of "
                  + "the result, named as written here.")
          List<String> fields,
      @Field(
              label = "Count path",
              kind = FieldKind.PATH,
              showWhen = "operation=remove-duplicates",
              help =
                  "Where to write the number of elements removed, for example payload.removed."
                      + " Leave empty not to write it. When the result is written at payload,"
                      + " the payload is a list and has no fields: choose another path.")
          String countPath,
      @Field(
              label = "Skip missing",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=aggregate",
              help =
                  "Off: an element without the field puts null in that field's "
                  + "list, so the lists stay in step (the third value of each is "
                  + "from the third element). On: it is left out.")
          Boolean skipMissing,
      @Field(
              label = "Summaries",
              kind = FieldKind.ROWS,
              showWhen = "operation=summarize",
              help =
                  "One row per figure: the field, what to work out, and the name it gets in the"
                      + " result.")
          List<Summary> summaries,
      @Field(
              label = "Group by",
              kind = FieldKind.TEXT,
              showWhen = "operation=summarize",
              help =
                  "A field to group by, for example customer.id. Empty: one result "
                  + "for the whole list, an object.\n\n"
                  + "Given: a list with one object per value of the field, in the "
                  + "order the values first appear, each holding the value (named as "
                  + "written here) and its figures. Elements without the field form "
                  + "a group of null.")
          String groupBy,
      @Field(
              label = "Separator",
              kind = FieldKind.TEXT,
              defaultValue = "\", \"",
              showWhen = "operation=summarize",
              help = "The text between the values of a concatenate. Empty is allowed.")
          String separator) {}

  public record Summary(
      @Field(
              label = "Field",
              kind = FieldKind.TEXT,
              help =
                  "The field of each element, for example total. For count, empty counts the"
                      + " elements.")
          String field,
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {"count", "count-unique", "sum", "average", "min", "max", "concatenate"},
              defaultValue = "\"count\"",
              help =
                  "What to work out.\n\n"
                  + "- count: elements that have the field.\n"
                  + "- count-unique: different values of it.\n"
                  + "- sum and average: of its numbers, worked out exactly (0.1 + "
                  + "0.2 is 0.3).\n"
                  + "- min and max: by the sort order.\n"
                  + "- concatenate: its values in one text, with the Separator "
                  + "between (text as it is, other values as JSON).\n\n"
                  + "Elements without the field are left out of all of them; with "
                  + "none, average, min and max are null.")
          String operation,
      @Field(
              label = "Name",
              kind = FieldKind.TEXT,
              help =
                  "The name of the figure in the result. Empty: the operation and the field,"
                      + " such as sum_total or count.")
          String name) {}

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = blank(c.operation()) ? SORT : c.operation().strip();
    if (!OPERATIONS.contains(op))
      throw new NodeError("Operation is '" + op + "': use " + String.join(", ", OPERATIONS) + ".");
    String listPath = blank(c.list()) ? "payload" : c.list().strip();
    String resultPath = blank(c.resultPath()) ? listPath : c.resultPath().strip();
    ArrayNode list = Lists.read(in, "list", "List", listPath);

    Plan plan =
        switch (op) {
          case SORT -> sort(c, list);
          case LIMIT -> limit(c, list);
          case REMOVE_DUPLICATES -> removeDuplicates(c, list);
          case AGGREGATE -> aggregate(c, list);
          default -> summarize(c, list);
        };
    // Left open on purpose: the engine gives it back once it has sent the message. Closed here
    // when nothing is sent.
    MemoryLease lease = WorkWait.reserve(host.memory(), plan.bytes, HINT);
    try {
      Built built = plan.build.build(lease);
      Message out = Documents.write(in, resultPath, null, built.value);
      if (op.equals(REMOVE_DUPLICATES) && !blank(c.countPath())) {
        try {
          out = Path.parse(c.countPath().strip()).write(out, F.numberNode(built.removed));
        } catch (IllegalArgumentException e) {
          throw new NodeError(
              "Count path: "
                  + e.getMessage()
                  + ". When the result is written at payload, the payload is a list: choose"
                  + " another path.",
              e);
        }
      }
      return Outputs.to("out", out);
    } catch (NodeError | RuntimeException | Error e) {
      lease.close();
      throw e;
    }
  }

  /** What an operation will hold, found before anything is built, and how to build it. */
  record Plan(long bytes, Builder build) {}

  interface Builder {
    /** Builds within the lease; may grow it at once (never waiting), or be refused in words. */
    Built build(MemoryLease lease) throws NodeError;
  }

  record Built(JsonNode value, long removed) {
    Built(JsonNode value) {
      this(value, 0);
    }
  }

  // sort

  static Plan sort(Config c, ArrayNode list) throws NodeError {
    ElementField first = Lists.field("Field", c.field());
    ElementField then = blank(c.thenBy()) ? null : Lists.field("Then by", c.thenBy());
    boolean desc = order("Order", c.order());
    boolean thenDesc = order("Then by order", c.thenOrder());
    int n = list.size();
    if (n > Lists.MAX_ELEMENTS) throw Lists.tooMany(n, "A shorter list makes less.");
    // the index, its boxes and the sort's own copy, beside the result
    long bytes = 64 + 2 * 24L * n + Lists.resultEstimate(n, Lists.containers(list.values()));
    return new Plan(
        bytes,
        lease -> {
          Integer[] order = new Integer[n];
          for (int i = 0; i < n; i++) order[i] = i;
          Comparator<Integer> by = by(list, first, desc);
          if (then != null) by = by.thenComparing(by(list, then, thenDesc));
          Arrays.sort(order, by); // stable
          ArrayNode out = F.arrayNode(n);
          for (Integer i : order) out.add(list.get(i));
          return new Built(out);
        });
  }

  /** Absent values last whatever the order; the others in the order asked. */
  static Comparator<Integer> by(ArrayNode list, ElementField field, boolean descending) {
    return (a, b) -> {
      JsonNode x = field.read(list.get(a)), y = field.read(list.get(b));
      boolean ax = Lists.absent(x), ay = Lists.absent(y);
      if (ax || ay) return Boolean.compare(ax, ay);
      int r = Lists.compare(x, y);
      return descending ? -r : r;
    };
  }

  private static boolean order(String label, String value) throws NodeError {
    if (blank(value) || value.strip().equals(ASCENDING)) return false;
    if (value.strip().equals(DESCENDING)) return true;
    throw new NodeError(label + " is '" + value + "': use ascending or descending.");
  }

  // limit

  static Plan limit(Config c, ArrayNode list) throws NodeError {
    int count = c.count() == null ? 10 : c.count();
    if (count < 0) throw new NodeError("Count is " + count + ": it cannot be negative.");
    boolean last;
    if (blank(c.keep()) || c.keep().strip().equals(FIRST)) last = false;
    else if (c.keep().strip().equals(LAST)) last = true;
    else throw new NodeError("Keep is '" + c.keep() + "': use first or last.");
    int n = list.size();
    int keep = Math.min(count, n);
    if (keep > Lists.MAX_ELEMENTS) throw Lists.tooMany(keep, "A smaller Count makes less.");
    int from = last ? n - keep : 0;
    List<JsonNode> kept = new ArrayList<>(keep);
    for (int i = from; i < from + keep; i++) kept.add(list.get(i));
    return new Plan(
        Lists.resultEstimate(keep, Lists.containers(kept)),
        lease -> {
          ArrayNode out = F.arrayNode(keep);
          for (JsonNode v : kept) out.add(v);
          return new Built(out);
        });
  }

  // remove duplicates

  static Plan removeDuplicates(Config c, ArrayNode list) throws NodeError {
    boolean chosen;
    if (blank(c.compare()) || c.compare().strip().equals(WHOLE)) chosen = false;
    else if (c.compare().strip().equals(CHOSEN)) chosen = true;
    else
      throw new NodeError("Compare is '" + c.compare() + "': use whole-element or chosen-fields.");
    List<ElementField> fields = new ArrayList<>();
    if (chosen) {
      for (String f : c.fields() == null ? List.<String>of() : c.fields())
        if (!blank(f)) fields.add(Lists.field("Fields", f));
      if (fields.isEmpty())
        throw new NodeError(
            "Compare is chosen-fields, but Fields is empty: list the fields to compare.");
    }
    int n = list.size();
    if (n > Lists.MAX_ELEMENTS) throw Lists.tooMany(n, "A shorter list makes less.");
    long bytes =
        64
            + (Lists.PER_ENTRY + 32 + 8L * Math.max(1, fields.size())) * n
            + Lists.resultEstimate(n, Lists.containers(list.values()));
    return new Plan(
        bytes,
        lease -> {
          Set<Key> seen = new HashSet<>();
          ArrayNode out = F.arrayNode();
          for (JsonNode e : list) {
            Key k;
            if (!chosen) k = new Key(e);
            else {
              JsonNode[] parts = new JsonNode[fields.size()];
              for (int i = 0; i < parts.length; i++) parts[i] = fields.get(i).read(e);
              k = new Key(parts);
            }
            if (seen.add(k)) out.add(e);
          }
          return new Built(out, n - out.size());
        });
  }

  // aggregate

  static Plan aggregate(Config c, ArrayNode list) throws NodeError {
    List<ElementField> fields = new ArrayList<>();
    for (String f : c.fields() == null ? List.<String>of() : c.fields())
      if (!blank(f)) fields.add(Lists.field("Fields", f));
    if (fields.isEmpty()) throw new NodeError("Fields is empty: list the fields to make lists of.");
    boolean skip = Boolean.TRUE.equals(c.skipMissing());
    int n = list.size();
    long slots = (long) n * fields.size();
    if (slots > Lists.MAX_ELEMENTS)
      throw Lists.tooMany(slots, "Fewer fields or a shorter list make less.");
    // the values copied: each slot, and the lists and objects among them with what they hold
    long copied = slots + fields.size();
    for (ElementField f : fields)
      for (JsonNode e : list) {
        JsonNode v = f.read(e);
        if (v != null && v.isContainer()) copied += Lists.containers(List.of(v));
      }
    long bytes = 64L * fields.size() + Lists.resultEstimate(slots, copied);
    return new Plan(
        bytes,
        lease -> {
          ObjectNode out = F.objectNode();
          for (ElementField f : fields) {
            ArrayNode values = F.arrayNode(n);
            for (JsonNode e : list) {
              JsonNode v = f.read(e);
              if (Lists.absent(v)) {
                if (!skip) values.addNull();
              } else values.add(v);
            }
            out.set(f.text(), values);
          }
          return new Built(out);
        });
  }

  // summarize

  /** One figure to work out, ready. */
  record Figure(ElementField field, String operation, String name) {}

  static Plan summarize(Config c, ArrayNode list) throws NodeError {
    List<Figure> figures = new ArrayList<>();
    for (Summary s : c.summaries() == null ? List.<Summary>of() : c.summaries()) {
      if (s == null) continue;
      String op = blank(s.operation()) ? "count" : s.operation().strip();
      if (!SUMMARY_OPERATIONS.contains(op))
        throw new NodeError(
            "Summaries: the operation '"
                + op
                + "' is not one of "
                + String.join(", ", SUMMARY_OPERATIONS)
                + ".");
      ElementField f = Lists.field("Summaries", s.field());
      figures.add(new Figure(f, op, blank(s.name()) ? defaultName(op, f) : s.name().strip()));
    }
    if (figures.isEmpty())
      throw new NodeError("Summaries is empty: add a row for each figure to work out.");
    ElementField groupBy = blank(c.groupBy()) ? null : Lists.field("Group by", c.groupBy());
    String sep = c.separator() == null ? ", " : c.separator();
    int n = list.size();

    // check numbers and the concatenated texts before anything is built
    long textChars = 0;
    for (int i = 0; i < n; i++) {
      JsonNode e = list.get(i);
      for (Figure fg : figures) {
        JsonNode v = fg.field.read(e);
        if (Lists.absent(v)) continue;
        if ((fg.operation.equals("sum") || fg.operation.equals("average")) && !v.isNumber())
          throw new NodeError(
              "Summaries: "
                  + fg.operation
                  + " of "
                  + label(fg.field)
                  + ", but element "
                  + i
                  + " (counted from 0) holds "
                  + Lists.kind(v)
                  + " there, not a number.");
        if ((fg.operation.equals("sum") || fg.operation.equals("average"))
            && !Lists.nonFinite(v)
            && NumberText.forArithmetic(v) == null)
          throw new NodeError(
              "Summaries: "
                  + fg.operation
                  + " of "
                  + label(fg.field)
                  + ", but element "
                  + i
                  + " (counted from 0) holds a number too large or too small to add up.");
        if (fg.operation.equals("concatenate")) {
          textChars +=
              (v.isString() ? v.asString().length() : JsonSize.of(v).chars()) + sep.length();
          if (textChars > MAX_TEXT)
            throw new NodeError(
                "Summaries: the concatenate of "
                    + label(fg.field)
                    + " would be over "
                    + Sizes.words(MAX_TEXT)
                    + " of text: nothing was made. Group by a field, or summarize a shorter list.");
        }
      }
    }
    long uniques = figures.stream().filter(f -> f.operation.equals("count-unique")).count();
    // the groups are counted once made, and the result's memory asked for then, at once
    long bytes =
        4096
            + (groupBy == null
                ? 0
                : (Lists.PER_ENTRY + 64) * (long) n) // the groups and their lists
            + (Lists.PER_ENTRY + 32) * (long) n * uniques // the values seen, for count unique
            + 4 * MemoryEstimate.text(textChars) // the texts being built, and the result's
            + (groupBy == null ? Lists.resultEstimate(1, 2 + figures.size()) : 0);
    return new Plan(
        bytes,
        lease -> {
          if (groupBy == null) return new Built(figures(figures, list.values(), sep));
          Map<Key, List<JsonNode>> groups = new LinkedHashMap<>();
          for (JsonNode e : list)
            groups.computeIfAbsent(new Key(groupBy.read(e)), k -> new ArrayList<>()).add(e);
          long made = groups.size();
          if (made > Lists.MAX_ELEMENTS)
            throw Lists.tooMany(made, "Group by a field with fewer values.");
          lease.grow(Lists.resultEstimate(made, made * (2 + figures.size())));
          ArrayNode out = F.arrayNode(groups.size());
          for (Map.Entry<Key, List<JsonNode>> g : groups.entrySet()) {
            ObjectNode row = F.objectNode();
            JsonNode key = g.getKey().parts[0];
            row.set(groupBy.text(), Lists.absent(key) ? F.nullNode() : key);
            row.setAll(figures(figures, g.getValue(), sep));
            out.add(row);
          }
          return new Built(out);
        });
  }

  static String defaultName(String op, ElementField f) {
    String o = op.replace('-', '_');
    return f.whole() ? o : o + "_" + f.text();
  }

  private static String label(ElementField f) {
    return f.whole() ? "the elements" : "the field " + f.text();
  }

  static ObjectNode figures(List<Figure> figures, Iterable<JsonNode> elements, String sep) {
    ObjectNode out = F.objectNode();
    for (Figure fg : figures) {
      long count = 0;
      Set<Key> unique = fg.operation.equals("count-unique") ? new HashSet<>() : null;
      BigDecimal sum = BigDecimal.ZERO;
      boolean exactSum = true;
      double fsum = 0;
      JsonNode best = null;
      StringBuilder text = fg.operation.equals("concatenate") ? new StringBuilder() : null;
      for (JsonNode e : elements) {
        JsonNode v = fg.field.read(e);
        if (Lists.absent(v)) continue;
        count++;
        switch (fg.operation) {
          case "count-unique" -> unique.add(new Key(v));
          case "sum", "average" -> {
            if (Lists.nonFinite(v)) {
              exactSum = false;
              fsum += v.asDouble();
            } else {
              BigDecimal d = NumberText.forArithmetic(v);
              sum = sum.add(d);
              // not asDouble: it throws for a whole number past a double's range
              fsum += d.doubleValue();
            }
          }
          case "min" -> {
            if (best == null || Lists.compare(v, best) < 0) best = v;
          }
          case "max" -> {
            if (best == null || Lists.compare(v, best) > 0) best = v;
          }
          case "concatenate" -> {
            if (count > 1) text.append(sep);
            text.append(v.isString() ? v.asString() : v.toString());
          }
          default -> {}
        }
      }
      JsonNode value =
          switch (fg.operation) {
            case "count" -> F.numberNode(count);
            case "count-unique" -> F.numberNode(unique.size());
            case "sum" -> exactSum ? number(sum) : F.numberNode(fsum);
            case "average" ->
                count == 0
                    ? F.nullNode()
                    : exactSum
                        ? number(sum.divide(BigDecimal.valueOf(count), MathContext.DECIMAL64))
                        : F.numberNode(fsum / count);
            case "min", "max" -> best == null ? F.nullNode() : best;
            default -> F.stringNode(text.toString());
          };
      out.set(fg.name, value);
    }
    return out;
  }

  /** A whole number as one, anything else as a decimal without trailing zeros. */
  static JsonNode number(BigDecimal d) {
    try {
      BigInteger i = d.toBigIntegerExact();
      return i.bitLength() < 64 ? F.numberNode(i.longValue()) : F.numberNode(i);
    } catch (ArithmeticException e) {
      return F.numberNode(d.stripTrailingZeros());
    }
  }

  // the draft check

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String op = blank(c.operation()) ? SORT : c.operation().strip();
    if (!OPERATIONS.contains(op))
      problems.add(Problem.error("operation", "Choose " + String.join(", ", OPERATIONS) + "."));
    if (!blank(c.list())) Paths.checkPath("list", c.list(), problems);
    Lists.checkResultPath("resultPath", c.resultPath(), problems);
    switch (op) {
      case SORT -> {
        Lists.checkField("field", c.field(), problems);
        Lists.checkField("thenBy", c.thenBy(), problems);
      }
      case LIMIT -> {
        if (c.count() != null && c.count() < 0)
          problems.add(Problem.error("count", "Count cannot be negative."));
      }
      case REMOVE_DUPLICATES -> {
        checkFields(c.fields(), problems);
        if (CHOSEN.equals(c.compare())
            && (c.fields() == null || c.fields().stream().allMatch(ListNode::blank)))
          problems.add(
              Problem.error("fields", "Compare is chosen-fields: list the fields to compare."));
        Lists.checkResultPath("countPath", c.countPath(), problems);
      }
      case AGGREGATE -> {
        checkFields(c.fields(), problems);
        if (c.fields() == null || c.fields().stream().allMatch(ListNode::blank))
          problems.add(Problem.error("fields", "List the fields to make lists of."));
      }
      case SUMMARIZE -> {
        if (c.summaries() == null || c.summaries().isEmpty())
          problems.add(Problem.error("summaries", "Add a row for each figure to work out."));
        else {
          Set<String> names = new HashSet<>();
          for (Summary s : c.summaries()) {
            if (s == null) continue;
            String o = blank(s.operation()) ? "count" : s.operation().strip();
            if (!SUMMARY_OPERATIONS.contains(o))
              problems.add(Problem.error("summaries", "Unknown operation '" + o + "'."));
            Lists.checkField("summaries", s.field(), problems);
            if (SUMMARY_OPERATIONS.contains(o)) {
              String name;
              try {
                name = blank(s.name()) ? defaultName(o, Lists.field(s.field())) : s.name().strip();
              } catch (IllegalArgumentException e) {
                continue;
              }
              if (!names.add(name))
                problems.add(
                    Problem.error(
                        "summaries",
                        "Two figures are named '" + name + "': give each its own Name."));
            }
          }
        }
        Lists.checkField("groupBy", c.groupBy(), problems);
      }
      default -> {}
    }
    return problems;
  }

  private static void checkFields(List<String> fields, List<Problem> problems) {
    if (fields == null) return;
    for (String f : fields) if (!blank(f)) Lists.checkField("fields", f, problems);
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    // one message out for each message in, no tag added, nothing outside called
    return com.modcron.node.Facts.none();
  }

  static boolean blank(String s) {
    return s == null || s.isBlank();
  }
}
