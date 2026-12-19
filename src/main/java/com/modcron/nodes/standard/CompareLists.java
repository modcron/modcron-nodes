// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Fact;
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
    id = "compare-lists",
    name = "Compare Lists",
    category = "data",
    icon = "git-compare",
    simulateSafe = true,
    outputs = {
      CompareLists.IN_BOTH,
      CompareLists.ONLY_IN_A,
      CompareLists.ONLY_IN_B,
      CompareLists.DIFFERENT
    },
    description =
        """
        Compares two lists of the same message, List A and List B, matching their elements on \
        a Key field (and optionally a second one): who is in both lists, who is only in one, \
        and whose other fields differ.

        ## Output

        Four outputs, each carrying its set as a list at Result path (payload by default):

        - 'in-both': the key is in both lists and the elements are the same in every field: \
        A's elements.
        - 'only-in-a' and 'only-in-b': the elements whose key is only in List A, or only in \
        List B.
        - 'different': the key is in both lists, other fields differ: a list of `{a, b}`, A's \
        element and B's.

        A set that is empty sends no message, so a message may leave by some outputs and not \
        others, or by none when both lists are empty.

        The sets are sent all or nothing: if one cannot be delivered for want of memory, none \
        is, and the message leaves by the error output.

        Example: who's in both lists: List A `payload.subscribers`, List B \
        `payload.customers`, Key field `email`; 'only-in-a' are subscribers who are not \
        customers.

        ## What it does

        Keys match exactly: text with the same characters (case counts), numbers of the same \
        value (1 and 1.0), lists and objects the same in every field; elements are the same \
        whatever the order of their fields. An element without the key matches nothing: it is \
        only in its own list.

        A key that is more than once in a list: each of its elements is compared with the \
        first element of that key in the other list, so every element of A and B is in one set \
        (a later one of B that is the same as A's is put in 'in-both').

        ## Limits

        The server reserves working memory for the sets before they are made; on the smallest \
        server (128 MB), once it has run a while, lists of about\s"""
            + CompareLists.SMALLEST_RECORDS_TEXT
            + """
        \040small records each are compared, also two arriving together (one may wait for the \
        other's working memory).

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        Goes to the error output in words, with the message unchanged and nothing sent on the \
        other outputs:

        - a list that is not in the message or is not a list (naming the path and what was \
        found);
        - a Key field that is not valid;
        - a Result path that cannot be written;
        - no working memory for the sets (in the server's words).

        ## Good to know

        It changes only the message, so it is safe to simulate.""")
public class CompareLists implements ProcessNode<CompareLists.Config> {
  static final String IN_BOTH = "in-both";
  static final String ONLY_IN_A = "only-in-a";
  static final String ONLY_IN_B = "only-in-b";
  static final String DIFFERENT = "different";

  /**
   * Records of each list compared two at once on the smallest server once it has run a while:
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
              help = "Where the first list is, for example payload.subscribers.")
          String listA,
      @Field(
              label = "List B",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.b\"",
              help = "Where the second list is, for example payload.customers.")
          String listB,
      @Field(
              label = "Key field",
              kind = FieldKind.TEXT,
              help =
                  "The field that says which elements are the same one, for example email or"
                      + " customer.id. Empty: the elements themselves are the key (lists of"
                      + " numbers or text).")
          String keyField,
      @Field(
              label = "Second key field",
              kind = FieldKind.TEXT,
              help =
                  "Optional: a second field that must match too, for example country beside"
                      + " number.")
          String keyField2,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where each output's message gets its set, a list. Only payload, tags and"
                      + " priority can be written.")
          String resultPath) {}

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String pathA = blank(c.listA()) ? "payload.a" : c.listA().strip();
    String pathB = blank(c.listB()) ? "payload.b" : c.listB().strip();
    String resultPath = blank(c.resultPath()) ? "payload" : c.resultPath().strip();
    ArrayNode a = Lists.read(in, "listA", "List A", pathA);
    ArrayNode b = Lists.read(in, "listB", "List B", pathB);
    ElementField k1 = Lists.field("Key field", c.keyField());
    ElementField k2 = blank(c.keyField2()) ? null : Lists.field("Second key field", c.keyField2());

    // the key maps, the four sets and the engine's copies of each (the elements are shared)
    long n = (long) a.size() + b.size();
    long bytes =
        4096
            + 2 * (Lists.PER_ENTRY + 32) * n
            + Lists.resultEstimate(
                n, Lists.containers(a.values()) + Lists.containers(b.values()) + 3 * a.size());
    // Left open on purpose: the engine gives it back once it has sent the messages. Closed here
    // when nothing is sent.
    MemoryLease lease = WorkWait.reserve(host.memory(), bytes, HINT);
    try {
      Sets sets = compare(a, b, k1, k2);
      Outputs out = Outputs.none();
      boolean any = false;
      for (var set :
          List.of(
              Map.entry(IN_BOTH, sets.inBoth),
              Map.entry(ONLY_IN_A, sets.onlyA),
              Map.entry(ONLY_IN_B, sets.onlyB),
              Map.entry(DIFFERENT, sets.different))) {
        if (set.getValue().isEmpty()) continue;
        out = out.and(set.getKey(), Documents.write(in, resultPath, null, set.getValue()));
        any = true;
      }
      if (!any) lease.close();
      return any ? out.allOrNothing() : out;
    } catch (NodeError | RuntimeException | Error e) {
      lease.close();
      throw e;
    }
  }

  record Sets(ArrayNode inBoth, ArrayNode onlyA, ArrayNode onlyB, ArrayNode different) {}

  static Key key(JsonNode e, ElementField k1, ElementField k2) {
    JsonNode v1 = k1.read(e);
    if (Lists.absent(v1)) return null;
    if (k2 == null) return new Key(v1);
    JsonNode v2 = k2.read(e);
    return Lists.absent(v2) ? null : new Key(v1, v2);
  }

  static Sets compare(ArrayNode a, ArrayNode b, ElementField k1, ElementField k2) {
    Map<Key, Integer> firstA = new HashMap<>();
    Map<Key, Integer> firstB = new HashMap<>();
    List<Key> keysA = new ArrayList<>(a.size());
    List<Key> keysB = new ArrayList<>(b.size());
    for (int i = 0; i < a.size(); i++) {
      Key k = key(a.get(i), k1, k2);
      keysA.add(k);
      if (k != null) firstA.putIfAbsent(k, i);
    }
    for (int i = 0; i < b.size(); i++) {
      Key k = key(b.get(i), k1, k2);
      keysB.add(k);
      if (k != null) firstB.putIfAbsent(k, i);
    }
    Sets s = new Sets(F.arrayNode(), F.arrayNode(), F.arrayNode(), F.arrayNode());
    for (int i = 0; i < a.size(); i++) {
      JsonNode e = a.get(i);
      Key k = keysA.get(i);
      Integer other = k == null ? null : firstB.get(k);
      if (other == null) s.onlyA.add(e);
      else if (Lists.same(e, b.get(other))) s.inBoth.add(e);
      else s.different.add(pair(e, b.get(other)));
    }
    for (int i = 0; i < b.size(); i++) {
      JsonNode e = b.get(i);
      Key k = keysB.get(i);
      Integer other = k == null ? null : firstA.get(k);
      if (other == null) s.onlyB.add(e);
      else if (firstB.get(k) == i) continue; // compared above, from A's side
      else if (Lists.same(e, a.get(other))) s.inBoth.add(e);
      else s.different.add(pair(a.get(other), e));
    }
    return s;
  }

  private static ObjectNode pair(JsonNode a, JsonNode b) {
    ObjectNode p = F.objectNode();
    p.set("a", a);
    p.set("b", b);
    return p;
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (!blank(c.listA())) Paths.checkPath("listA", c.listA(), problems);
    if (!blank(c.listB())) Paths.checkPath("listB", c.listB(), problems);
    Lists.checkField("keyField", c.keyField(), problems);
    Lists.checkField("keyField2", c.keyField2(), problems);
    if (blank(c.keyField()) && !blank(c.keyField2()))
      problems.add(
          Problem.error("keyField", "Give the Key field first; the second one goes with it."));
    Lists.checkResultPath("resultPath", c.resultPath(), problems);
    return problems;
  }

  @Override
  public Facts facts(Config c) {
    // a set that is empty sends nothing; both lists empty send nothing at all
    return Facts.of(Fact.mayDrop());
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }
}
