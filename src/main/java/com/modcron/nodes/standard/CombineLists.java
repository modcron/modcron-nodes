// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Facts;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.nodes.standard.Lists.ElementField;
import com.modcron.nodes.standard.Lists.Key;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "combine-lists",
    name = "Combine Lists",
    category = "data",
    icon = "arrows-join",
    simulateSafe = true,
    description =
        """
        Combines two lists of the same message, List A and List B, into one list written at \
        Result path (payload by default); one message leaves by 'out'. In three modes: append, \
        by-position and by-key. When both have a field, B's value wins.

        ## What it does

        Modes:

        - append: A's elements, then B's.
        - by-position: element 1 of A with element 1 of B, and so on: their fields together in \
        one object; the shorter list decides how many, and the rest of the longer one is left \
        out.
        - by-key: elements of A and B whose Key field is equal, their fields together; Keep \
        says what else: only-matches, all-of-a (A's elements without a match as they are) or \
        everything (and then B's without a match, in their order).

        By key, an element of A with several matches in B is combined with each, in B's order, \
        so the result can be longer than both lists; an element without the key matches \
        nothing. Keys match exactly: text with the same characters (case counts), numbers of \
        the same value.

        Example: add each order's customer: List A `payload.orders`, List B \
        `payload.customers`, by-key on `customerId`, Keep all-of-a.

        ## Limits

        A result over 1,000,000 elements is refused, counted before anything is built (by key \
        the words name the Key field and the value with the most matches).

        The server reserves working memory for the result before it is built; on the smallest \
        server (128 MB), once it has run a while, lists of about\s"""
            + CombineLists.SMALLEST_RECORDS_TEXT
            + """
        \040small records each are combined, also two arriving together (one may wait for the \
        other's working memory).

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        Goes to the error output in words, with the message unchanged:

        - a list that is not in the message or is not a list (naming the path and what was \
        found);
        - by position or by key, an element that is not an object (naming the list and the \
        element);
        - a result over 1,000,000 elements;
        - a Result path that cannot be written;
        - no working memory for the result (in the server's words).

        ## Good to know

        It changes only the message, so it is safe to simulate.""")
public class CombineLists implements ProcessNode<CombineLists.Config> {
  static final String APPEND = "append";
  static final String BY_POSITION = "by-position";
  static final String BY_KEY = "by-key";
  static final List<String> MODES = List.of(APPEND, BY_POSITION, BY_KEY);

  static final String ONLY_MATCHES = "only-matches";
  static final String ALL_OF_A = "all-of-a";
  static final String EVERYTHING = "everything";
  static final List<String> KEEPS = List.of(ONLY_MATCHES, ALL_OF_A, EVERYTHING);

  /**
   * Records of each list combined two at once on the smallest server once it has run a while:
   * measured on a real server and by ListSmallHeapTest.
   */
  static final int SMALLEST_RECORDS = 5_000;

  /** {@link #SMALLEST_RECORDS} as the help writes it (a test keeps the two in step). */
  static final String SMALLEST_RECORDS_TEXT = "5,000";

  static final String HINT = "Shorter lists ask for less.";

  public record Config(
      @Field(
              label = "List A",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.a\"",
              help = "Where the first list is, for example payload.orders.")
          String listA,
      @Field(
              label = "List B",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.b\"",
              help = "Where the second list is, for example payload.customers.")
          String listB,
      @Field(
              label = "Mode",
              kind = FieldKind.SELECT,
              options = {APPEND, BY_POSITION, BY_KEY},
              defaultValue = "\"" + APPEND + "\"",
              help =
                  "append: A's elements, then B's. by-position: each element of A with the"
                      + " element of B at the same place (the shorter list decides how many)."
                      + " by-key: elements of A and B with the same Key field.")
          String mode,
      @Field(
              label = "Key field",
              kind = FieldKind.TEXT,
              showWhen = "mode=by-key",
              help = "The field both lists share, for example customerId or customer.id.")
          String keyField,
      @Field(
              label = "Keep",
              kind = FieldKind.SELECT,
              options = {ONLY_MATCHES, ALL_OF_A, EVERYTHING},
              defaultValue = "\"" + ONLY_MATCHES + "\"",
              showWhen = "mode=by-key",
              help =
                  "only-matches: only elements found in both lists, combined. all-of-a: also A's"
                      + " elements without a match, as they are. everything: also B's elements"
                      + " without a match, after the rest.")
          String keep,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where to write the combined list. Only payload, tags and priority can be"
                      + " written.")
          String resultPath) {}

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String mode = blank(c.mode()) ? APPEND : c.mode().strip();
    if (!MODES.contains(mode))
      throw new NodeError("Mode is '" + mode + "': use append, by-position or by-key.");
    String keep = blank(c.keep()) ? ONLY_MATCHES : c.keep().strip();
    if (!KEEPS.contains(keep))
      throw new NodeError("Keep is '" + keep + "': use only-matches, all-of-a or everything.");
    String resultPath = blank(c.resultPath()) ? "payload" : c.resultPath().strip();
    ArrayNode a =
        Lists.read(in, "listA", "List A", blank(c.listA()) ? "payload.a" : c.listA().strip());
    ArrayNode b =
        Lists.read(in, "listB", "List B", blank(c.listB()) ? "payload.b" : c.listB().strip());

    Plan plan =
        switch (mode) {
          case APPEND -> append(a, b);
          case BY_POSITION -> byPosition(a, b);
          default -> byKey(a, b, c.keyField(), keep);
        };
    // Left open on purpose: the engine gives it back once it has sent the message. Closed here
    // when nothing is sent.
    MemoryLease lease = WorkWait.reserve(host.memory(), plan.bytes, HINT);
    try {
      return Outputs.to("out", Documents.write(in, resultPath, null, plan.build.build(lease)));
    } catch (NodeError | RuntimeException | Error e) {
      lease.close();
      throw e;
    }
  }

  /** What a mode holds first, found before anything is built, and how to build the result. */
  record Plan(long bytes, Builder build) {}

  interface Builder {
    /** Builds within the lease; may grow it at once (never waiting), or be refused in words. */
    ArrayNode build(MemoryLease lease) throws NodeError;
  }

  /** The values a copy of each element holds (itself and what is in it), for the estimate. */
  private static long[] sizes(ArrayNode list) {
    long[] s = new long[list.size()];
    for (int i = 0; i < s.length; i++) s[i] = 1 + Lists.containers(List.of(list.get(i)));
    return s;
  }

  static Plan append(ArrayNode a, ArrayNode b) throws NodeError {
    long n = (long) a.size() + b.size();
    if (n > Lists.MAX_ELEMENTS) throw Lists.tooMany(n, "Shorter lists make less.");
    long values = Lists.containers(a.values()) + Lists.containers(b.values()) + n;
    return new Plan(
        Lists.resultEstimate(n, values),
        lease -> {
          ArrayNode out = F.arrayNode((int) n);
          out.addAll(a);
          out.addAll(b);
          return out;
        });
  }

  static Plan byPosition(ArrayNode a, ArrayNode b) throws NodeError {
    int n = Math.min(a.size(), b.size());
    if (n > Lists.MAX_ELEMENTS) throw Lists.tooMany(n, "Shorter lists make less.");
    long values = 0;
    for (int i = 0; i < n; i++) {
      object("List A", a, i);
      object("List B", b, i);
      values += 2 + Lists.containers(List.of(a.get(i))) + Lists.containers(List.of(b.get(i)));
    }
    long fields = values;
    return new Plan(
        Lists.resultEstimate(n, values) + Lists.PER_ENTRY * fields,
        lease -> {
          ArrayNode out = F.arrayNode(n);
          for (int i = 0; i < n; i++) out.add(combine(a.get(i), b.get(i)));
          return out;
        });
  }

  static Plan byKey(ArrayNode a, ArrayNode b, String keyField, String keep) throws NodeError {
    if (blank(keyField))
      throw new NodeError(
          "Mode is by-key, but Key field is empty: name the field both lists share.");
    ElementField key = Lists.field("Key field", keyField);
    for (int i = 0; i < a.size(); i++) object("List A", a, i);
    for (int i = 0; i < b.size(); i++) object("List B", b, i);
    // the key maps first; the result once it is counted, at once (never waiting)
    long maps = 1024 + (Lists.PER_ENTRY + 48) * (long) b.size() + 40L * (a.size() + b.size());
    return new Plan(
        maps,
        lease -> {
          // B's elements by key, in B's order
          Map<Key, List<Integer>> inB = new HashMap<>();
          for (int i = 0; i < b.size(); i++) {
            JsonNode k = key.read(b.get(i));
            if (!Lists.absent(k)) inB.computeIfAbsent(new Key(k), x -> new ArrayList<>()).add(i);
          }
          // count the result before anything is built: per key, not per pair, so a key that matches
          // very often is counted as quickly as any other
          long[] sa = sizes(a), sb = sizes(b);
          Map<Key, Long> sizeInB = new HashMap<>();
          for (Map.Entry<Key, List<Integer>> e : inB.entrySet()) {
            long v = 0;
            for (int j : e.getValue()) v += sb[j];
            sizeInB.put(e.getKey(), v);
          }
          boolean[] matchedB = new boolean[b.size()];
          long count = 0;
          long values = 0;
          long most = 0;
          JsonNode mostKey = null;
          Key[] keysA = new Key[a.size()];
          for (int i = 0; i < a.size(); i++) {
            JsonNode k = key.read(a.get(i));
            List<Integer> m = Lists.absent(k) ? null : inB.get(keysA[i] = new Key(k));
            if (m == null) {
              if (!keep.equals(ONLY_MATCHES)) {
                count++;
                values += sa[i];
              }
              continue;
            }
            count += m.size();
            values += sa[i] * m.size() + sizeInB.get(keysA[i]);
            if (m.size() > most) {
              most = m.size();
              mostKey = k;
            }
            if (!matchedB[m.get(0)]) for (int j : m) matchedB[j] = true;
          }
          if (keep.equals(EVERYTHING))
            for (int j = 0; j < b.size(); j++)
              if (!matchedB[j]) {
                count++;
                values += sb[j];
              }
          if (count > Lists.MAX_ELEMENTS)
            throw Lists.tooMany(
                count,
                "Key field "
                    + key.text()
                    + " matches too often: "
                    + (mostKey == null
                        ? "check the key"
                        : "the value "
                            + mostKey
                            + " is in "
                            + Sizes.count(most)
                            + " elements of List B")
                    + ", and each element of List A with that value is combined with every one of"
                    + " them. Use a field that tells the elements apart.");
          long total = count;
          lease.grow(Lists.resultEstimate(total, values) + Lists.PER_ENTRY * values);
          ArrayNode out = F.arrayNode((int) total);
          for (int i = 0; i < a.size(); i++) {
            List<Integer> m = keysA[i] == null ? null : inB.get(keysA[i]);
            if (m == null) {
              if (!keep.equals(ONLY_MATCHES)) out.add(a.get(i));
            } else for (int j : m) out.add(combine(a.get(i), b.get(j)));
          }
          if (keep.equals(EVERYTHING))
            for (int j = 0; j < b.size(); j++) if (!matchedB[j]) out.add(b.get(j));
          return out;
        });
  }

  /** The fields of both, B's value where both have one. */
  static ObjectNode combine(JsonNode a, JsonNode b) {
    ObjectNode o = F.objectNode();
    o.setAll((ObjectNode) a);
    o.setAll((ObjectNode) b);
    return o;
  }

  private static void object(String label, ArrayNode list, int i) throws NodeError {
    JsonNode e = list.get(i);
    if (!e.isObject())
      throw new NodeError(
          label
              + ": element "
              + i
              + " (counted from 0) is "
              + Lists.kind(e)
              + ", not an object; by position and by key combine the fields of objects.");
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String mode = blank(c.mode()) ? APPEND : c.mode().strip();
    if (!MODES.contains(mode))
      problems.add(Problem.error("mode", "Choose append, by-position or by-key."));
    if (!blank(c.listA())) Paths.checkPath("listA", c.listA(), problems);
    if (!blank(c.listB())) Paths.checkPath("listB", c.listB(), problems);
    if (mode.equals(BY_KEY)) {
      if (blank(c.keyField()))
        problems.add(Problem.error("keyField", "Name the field both lists share."));
      else Lists.checkField("keyField", c.keyField(), problems);
      if (!blank(c.keep()) && !KEEPS.contains(c.keep().strip()))
        problems.add(Problem.error("keep", "Choose only-matches, all-of-a or everything."));
    }
    Lists.checkResultPath("resultPath", c.resultPath(), problems);
    return problems;
  }

  @Override
  public Facts facts(Config c) {
    // one message out for each message in, no tag added, nothing outside called
    return Facts.none();
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }
}
