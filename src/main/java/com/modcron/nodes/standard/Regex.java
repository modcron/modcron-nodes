// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "regex",
    name = "Regex",
    category = "data",
    icon = "regex",
    simulateSafe = true,
    outputsNote =
        "With Operation test: 'matched' and 'not-matched'. With extract, replace and split: 'out'.",
    description =
        """
        Tests, takes parts out of, replaces parts of or splits the text at a path with a \
        regular expression. The pattern is a Java regular expression, not JavaScript's and not \
        PCRE. It is fixed text, checked when the flow is deployed.

        ## What it does

        The pattern is a Java regular expression (java.util.regex, as in Java's Pattern \
        documentation): not JavaScript's and not PCRE, so for example named groups are \
        `(?<name>...)` and a group is not referred to with \\1 in a replacement but with $1 or \
        ${name}.

        Flags: case-insensitive (for all letters of Unicode), multiline (^ and $ match at each \
        line), dot matches newline, and Unicode classes (\\w, \\d, \\s and \\b know every \
        script, not only ASCII).

        Operations:

        - test sends the message, unchanged, to 'matched' or 'not-matched' (by default when \
        the pattern is found anywhere in the text, or only when it matches all of it).
        - extract writes at Result path the first match or a list of all matches, each as the \
        whole match, as a list of its groups (group 0 is the whole match) or as an object of \
        its named groups, a group that took no part being null (no match: null, or an empty \
        list, or an error if you ask).
        - replace writes the text with the first or every match replaced, the replacement \
        referring to groups with $1 or ${name} (\\$ for a dollar sign).
        - split writes a list of the pieces between matches.

        An empty match splits and replaces as in Java: a replace of x* in abc puts the \
        replacement before each letter and at the end, and a split never cuts off an empty \
        piece at the very start or end for an empty match.

        The pattern and the replacement are fixed text, checked when the flow is deployed (a \
        pattern that is not valid is a draft error in words): {{path}} is not read in them, \
        because a pattern that comes with a message could be neither checked nor bounded \
        before it runs.

        ## Limits

        A pattern that backtracks without end cannot hold the node. An example is ((a+)+)+$ on \
        a long run of a's ending in !.

        - Text over Largest input (1,024 KB by default, at most 16,384) is refused.
        - Each message is matched within Match time limit (1,000 milliseconds by default, at most \
        60,000; the node's own limit, beside the engine's time limit per message: whichever \
        comes first ends the matching), after which the pattern is stopped and the node goes \
        on with the next message.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        Goes to the error output in words, with the message unchanged:

        - no text at Property, or a value that is not text;
        - text over the size limit;
        - the time limit passed (naming it);
        - a pattern that needs more nesting than the stack allows for this text;
        - more matches or pieces than Most results (nothing is written);
        - a replaced text longer than the size limit;
        - no match, when No match is an error is on;
        - no working memory for the result (the server reserves for it first, and says who is \
        using the memory);
        - a Result path that cannot be written.

        ## Good to know

        It is safe to simulate.""")
public class Regex implements ProcessNode<Regex.Config> {
  /** The default largest text, in KiB. */
  static final int DEFAULT_MAX_KIB = 1024;

  /** The largest the text limit can be set to, in KiB. */
  static final int HARD_MAX_KIB = 16 * 1024;

  /** The default time limit for one message, in milliseconds. */
  static final int DEFAULT_TIME_MILLIS = 1000;

  /** The longest the time limit can be set to, in milliseconds. */
  static final int HARD_MAX_TIME_MILLIS = 60_000;

  /** The default for Most results. */
  static final int DEFAULT_MOST = 10_000;

  /** The most Most results can be set to. */
  static final int HARD_MOST = 1_000_000;

  /** The longest pattern or replacement, in characters. */
  static final int MAX_TEXT_CHARS = 4096;

  /** The least working memory a result is reserved. */
  static final long RESULT_BASE = 64 * Sizes.KIB;

  /** What a value, a match and its result node take besides the characters. */
  static final long BYTES_PER_VALUE = 96;

  /** After the server's words, when a wait for working memory ran out. */
  private static final String HINT = "A lower Largest input asks for less.";

  static final String MATCHED = "matched";
  static final String NOT_MATCHED = "not-matched";

  private static final Set<String> OPERATIONS = Set.of("test", "extract", "replace", "split");

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {"test", "extract", "replace", "split"},
              defaultValue = "\"test\"",
              help =
                  "What to do with the text.\n\n"
                  + "- test: the message goes, unchanged, to 'matched' or "
                  + "'not-matched'.\n"
                  + "- extract: takes the first match or all matches out of the text.\n"
                  + "- replace: replaces the first match or every match.\n"
                  + "- split: cuts the text into a list at each match.")
          String operation,
      @Field(
              label = "Pattern",
              kind = FieldKind.TEXT,
              required = true,
              help =
                  "A Java regular expression (java.util.regex), for example "
                  + "`(?<year>\\d{4})-(?<month>\\d\\d)`. Fixed text, checked when the "
                  + "flow is deployed: {{path}} is not read in it. Up to 4,096 "
                  + "characters.\n\n"
                  + "Groups are (...), named groups (?<name>...), non-capturing "
                  + "(?:...), and the flags can also be set inside the pattern, as "
                  + "(?i).")
          String pattern,
      @Field(
              label = "Case-insensitive",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = "Letters match in either case, for every script (a matches A, é matches É).")
          Boolean ignoreCase,
      @Field(
              label = "Multiline",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "^ and $ match at the start and end of each line. Off: only at the start and end of"
                      + " the whole text.")
          Boolean multiline,
      @Field(
              label = "Dot matches newline",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = "The dot . also matches a line break. Off: it matches any character but a line break.")
          Boolean dotAll,
      @Field(
              label = "Unicode classes",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "\\w, \\d, \\s, \\b and the POSIX classes know every script (\\w matches é and ж). Off: they"
                      + " are ASCII only, as in Java.")
          Boolean unicodeClasses,
      @Field(
              intoMessage = true,
              label = "Property",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = "Where the text is, for example payload.line. It must be text.")
          String property,
      @Field(
              label = "Whole text",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=test",
              help =
                  "On: matched only when the pattern matches all of the text. Off: when it is found"
                      + " anywhere in it.")
          Boolean whole,
      @Field(
              label = "Matches",
              kind = FieldKind.SELECT,
              options = {"first", "all"},
              defaultValue = "\"first\"",
              showWhen = "operation=extract|replace",
              help = "first: only the first match. all: every match, from left to right, none overlapping.")
          String matches,
      @Field(
              label = "Take",
              kind = FieldKind.SELECT,
              options = {"match", "groups", "named groups"},
              defaultValue = "\"match\"",
              showWhen = "operation=extract",
              help =
                  "What an extracted match is.\n\n"
                  + "- match: the whole match as text.\n"
                  + "- groups: a list of the groups, the first (0) being the whole "
                  + "match; a group that took no part is null.\n"
                  + "- named groups: an object with a key for each named group (the "
                  + "pattern needs some, as (?<year>\\d{4})).\n\n"
                  + "With Matches all, you get a list of these.")
          String take,
      @Field(
              label = "No match is an error",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=extract",
              help =
                  "On: a text where the pattern matches nothing goes to the error output. Off: the"
                      + " result is null (an empty list for Matches all).")
          Boolean requireMatch,
      @Field(
              label = "Replacement",
              kind = FieldKind.TEXT,
              showWhen = "operation=replace",
              help =
                  "What each match is replaced with. $1 is the text of group 1, "
                  + "${name} of a named group, $0 of the whole match; \\$ is a dollar "
                  + "sign and \\\\ a backslash.\n\n"
                  + "Fixed text, checked when the flow is deployed against the "
                  + "pattern's groups. Up to 4,096 characters. Empty: the matches "
                  + "are removed.")
          String replacement,
      @Field(
              label = "Drop empty pieces",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=split",
              help = "On: pieces with no text in them are left out of the list. Off: they are kept.")
          Boolean dropEmpty,
      @Field(
              label = "Most results",
              kind = FieldKind.NUMBER,
              defaultValue = "10000",
              showWhen = "operation=extract|split",
              help =
                  "The most matches (extract) or pieces (split) one message may give, 1 to 1,000,000."
                      + " More are refused in words and nothing is written, never cut.")
          Integer most,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              help =
                  "Where extract, replace and split write their result. Empty: at Property, replacing"
                      + " the text. Only payload, tags and priority can be written. Test writes nothing.")
          String resultPath,
      @Field(
              label = "Largest input (KB)",
              kind = FieldKind.NUMBER,
              defaultValue = "1024",
              help =
                  "The longest text matched, in KB of UTF-8, 1 to 16,384 (1,024 by "
                  + "default, which a server with 128 MB can match). Longer text is "
                  + "refused in words.\n\n"
                  + "A replaced text may not be longer than this many characters "
                  + "either. The server reserves working memory for the result in "
                  + "proportion.")
          Integer maxKib,
      @Field(
              label = "Match time limit (milliseconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "1000",
              help =
                  "The longest the matching of one message may take, 1 to 60,000 "
                  + "(1,000 by default). A pattern that backtracks without end is "
                  + "stopped there and the message goes to the error output in words.\n\n"
                  + "It is this node's own limit, and it works beside the engine's "
                  + "time limit per message (an engine setting of the node): "
                  + "whichever comes first ends the matching, so a limit here above "
                  + "the engine's has no effect. Waiting for working memory does not "
                  + "count.")
          Integer timeLimitMillis) {}

  /** A pattern and what it came to when compiled, kept while the settings do not change. */
  private record Compiled(Config key, Pattern pattern, RegexReplacement replacement) {}

  private volatile Compiled cached;

  @Override
  public List<String> outputs(Config c) {
    return "test".equals(operationOf(c)) ? List.of(MATCHED, NOT_MATCHED) : List.of("out");
  }

  private static String operationOf(Config c) {
    return c == null || Documents.blank(c.operation()) ? "test" : c.operation().strip();
  }

  // ------------------------------------------------------------------ compiling

  /** The flags of the settings, as Java's. */
  static int flags(Config c) {
    int f = 0;
    if (Boolean.TRUE.equals(c.ignoreCase())) f |= Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE;
    if (Boolean.TRUE.equals(c.multiline())) f |= Pattern.MULTILINE;
    if (Boolean.TRUE.equals(c.dotAll())) f |= Pattern.DOTALL;
    if (Boolean.TRUE.equals(c.unicodeClasses())) f |= Pattern.UNICODE_CHARACTER_CLASS | Pattern.UNICODE_CASE;
    return f;
  }

  /** Compiles the pattern, or says in words why it cannot be. */
  static Pattern compile(String pattern, int flags) throws NodeError {
    if (pattern == null || pattern.isEmpty()) throw new NodeError("The pattern is empty.");
    if (pattern.length() > MAX_TEXT_CHARS)
      throw new NodeError(
          "The pattern is "
              + Sizes.count(pattern.length())
              + " characters, over the limit of "
              + Sizes.count(MAX_TEXT_CHARS)
              + ".");
    try {
      return Pattern.compile(pattern, flags);
    } catch (PatternSyntaxException e) {
      String where = e.getIndex() >= 0 ? " at position " + (e.getIndex() + 1) : "";
      throw new NodeError(
          "The pattern is not a valid Java regular expression: " + e.getDescription() + where + ".", e);
    } catch (StackOverflowError e) {
      throw new NodeError("The pattern is nested too deeply to be read.");
    }
  }

  private Compiled compiled(Config c) throws NodeError {
    Compiled k = cached;
    if (k != null && k.key().equals(c)) return k;
    Pattern p = compile(c.pattern(), flags(c));
    RegexReplacement r = null;
    if ("replace".equals(operationOf(c))) r = replacement(c.replacement(), p);
    k = new Compiled(c, p, r);
    cached = k;
    return k;
  }

  private static RegexReplacement replacement(String text, Pattern p) throws NodeError {
    String s = text == null ? "" : text;
    if (s.length() > MAX_TEXT_CHARS)
      throw new NodeError(
          "The replacement is "
              + Sizes.count(s.length())
              + " characters, over the limit of "
              + Sizes.count(MAX_TEXT_CHARS)
              + ".");
    try {
      return RegexReplacement.parse(s, p);
    } catch (RegexReplacement.Bad e) {
      throw new NodeError(e.getMessage(), e);
    }
  }

  // ------------------------------------------------------------------ the handler

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = operationOf(c);
    if (!OPERATIONS.contains(op))
      throw new NodeError("Unknown operation '" + op + "': use test, extract, replace or split.");
    Compiled k = compiled(c);
    long maxBytes = maxKib(c) * Sizes.KIB;
    long limitMillis = timeLimit(c);
    String property = Documents.blank(c.property()) ? "payload" : c.property();
    String text = text(in, property, maxBytes);

    if (op.equals("test")) {
      boolean hit = run(limitMillis, text, t -> {
        Matcher m = k.pattern().matcher(t);
        return Boolean.TRUE.equals(c.whole()) ? m.matches() : m.find();
      });
      return Outputs.to(hit ? MATCHED : NOT_MATCHED, in);
    }

    int most = most(c);
    String take = take(c, op, k.pattern());
    boolean all = "all".equals(c.matches());
    JsonNodeFactory f = host.json();
    // Left open on purpose: the engine gives it back once it has sent the message. Closed here
    // when nothing is sent.
    MemoryLease lease =
        WorkWait.reserve(host.memory(), RESULT_BASE + 2 * Documents.utf8Size(text), HINT);
    try {
      WorkBudget budget = new WorkBudget(lease, HINT);
      JsonNode value =
          run(
              limitMillis,
              text,
              t ->
                  switch (op) {
                    case "extract" -> extract(k.pattern(), t, text, take, all, most, c, property, f, budget);
                    case "replace" -> replace(k, t, text, all, maxBytes, budget, f);
                    default -> split(k.pattern(), t, text, most, Boolean.TRUE.equals(c.dropEmpty()), f, budget);
                  });
      return Outputs.to("out", Documents.write(in, c.resultPath(), property, value));
    } catch (NodeError | RuntimeException | Error e) {
      lease.close();
      throw e;
    }
  }

  /** What one run of the pattern over the text does, which may throw a refusal. */
  private interface Match<T> {
    T on(DeadlineText text) throws NodeError;
  }

  /** Runs it under the time limit, and turns what the pattern's own trouble throws into words. */
  private static <T> T run(long limitMillis, String text, Match<T> what) throws NodeError {
    try {
      return what.on(new DeadlineText(text, limitMillis));
    } catch (DeadlineText.OutOfTime e) {
      throw new NodeError(
          "The pattern ran longer than the time limit of "
              + Sizes.count(limitMillis)
              + " ms on this text of "
              + Sizes.count(text.length())
              + " characters, and was stopped: nothing was changed. A pattern that repeats a repeat,"
              + " such as ((a+)+)+$ or (a+)+\\1$, can backtrack for an astronomical time on text that nearly matches."
              + " Make it more exact, use a possessive repeat (a++) or an atomic group (?>...), or raise"
              + " Match time limit.");
    } catch (StackOverflowError e) {
      throw new NodeError(
          "The pattern needs more nesting than Java allows for this text of "
              + Sizes.count(text.length())
              + " characters (a repeated group that holds an alternative, such as (a|b)*, is the usual"
              + " cause): nothing was changed. Use a character class, [ab]*, or a possessive repeat"
              + " (a|b)*+, or take less text.");
    }
  }

  // ------------------------------------------------------------------ the settings

  private static long maxKib(Config c) throws NodeError {
    int kib = c.maxKib() == null ? DEFAULT_MAX_KIB : c.maxKib();
    if (kib < 1 || kib > HARD_MAX_KIB)
      throw new NodeError("Largest input (KB) is " + kib + ": use 1 to " + Sizes.count(HARD_MAX_KIB) + ".");
    return kib;
  }

  private static long timeLimit(Config c) throws NodeError {
    int ms = c.timeLimitMillis() == null ? DEFAULT_TIME_MILLIS : c.timeLimitMillis();
    if (ms < 1 || ms > HARD_MAX_TIME_MILLIS)
      throw new NodeError(
          "Match time limit (milliseconds) is " + ms + ": use 1 to " + Sizes.count(HARD_MAX_TIME_MILLIS) + ".");
    return ms;
  }

  private static int most(Config c) throws NodeError {
    int n = c.most() == null ? DEFAULT_MOST : c.most();
    if (n < 1 || n > HARD_MOST)
      throw new NodeError("Most results is " + n + ": use 1 to " + Sizes.count(HARD_MOST) + ".");
    return n;
  }

  /** What extract takes: match, groups or named groups; refused when the pattern has no named groups. */
  private static String take(Config c, String op, Pattern p) throws NodeError {
    String take = Documents.blank(c.take()) ? "match" : c.take().strip();
    if (!op.equals("extract")) return take;
    if (!Set.of("match", "groups", "named groups").contains(take))
      throw new NodeError("Take is '" + take + "': use match, groups or named groups.");
    if (take.equals("named groups") && p.namedGroups().isEmpty())
      throw new NodeError(
          "Take is 'named groups', but the pattern has no named group: write one as (?<name>...).");
    return take;
  }

  /** The text at the path, refused in words when there is none, when it is not text or too long. */
  private static String text(Message in, String path, long limit) throws NodeError {
    JsonNode v;
    try {
      v = Path.parse(path).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Property: " + e.getMessage(), e);
    }
    if (v == null || v.isNull()) throw new NodeError("There is no text at " + path + ".");
    if (!v.isString())
      throw new NodeError(
          "The value at "
              + path
              + " is not text (it is "
              + Documents.describe(v)
              + "), so a regular expression is not matched against it.");
    String text = v.asString();
    long size = Documents.utf8Size(text);
    if (size > limit) throw Documents.overSize("text", "the text at " + path, size, limit);
    return text;
  }

  // ------------------------------------------------------------------ the operations

  private static JsonNode extract(
      Pattern p,
      DeadlineText t,
      String text,
      String take,
      boolean all,
      int most,
      Config c,
      String path,
      JsonNodeFactory f,
      WorkBudget budget)
      throws NodeError {
    ArrayNode list = f.arrayNode();
    Matcher m = p.matcher(t);
    Map<String, Integer> names = new TreeMap<>(java.util.Comparator.comparingInt(n -> p.namedGroups().get(n)));
    names.putAll(p.namedGroups());
    int found = 0;
    while (m.find()) {
      if (insidePair(m, text)) continue;
      if (++found > most)
        throw new NodeError(
            "The pattern matches more than "
                + Sizes.count(most)
                + " times in the text at "
                + path
                + " (Most results): nothing was written. Narrow the pattern, or raise Most results.");
      list.add(one(m, text, take, names, f, budget));
      if (!all) break;
    }
    if (found == 0 && Boolean.TRUE.equals(c.requireMatch()))
      throw new NodeError("The pattern matched nothing in the text at " + path + ".");
    if (all) return list;
    return list.isEmpty() ? f.nullNode() : list.get(0);
  }

  /**
   * An empty match between the two halves of a character outside the basic plane (an emoji, say):
   * Java finds one, but cutting or filling there would leave half a character, which is not text.
   */
  private static boolean insidePair(Matcher m, String text) {
    int at = m.start();
    return at == m.end()
        && at > 0
        && at < text.length()
        && Character.isHighSurrogate(text.charAt(at - 1))
        && Character.isLowSurrogate(text.charAt(at));
  }

  /** One match as a value, its characters charged to the budget before they are copied. */
  private static JsonNode one(
      Matcher m, String text, String take, Map<String, Integer> names, JsonNodeFactory f, WorkBudget budget)
      throws Overloaded {
    switch (take) {
      case "groups" -> {
        ArrayNode groups = f.arrayNode();
        budget.add(BYTES_PER_VALUE);
        for (int g = 0; g <= m.groupCount(); g++) groups.add(group(m, g, text, f, budget));
        return groups;
      }
      case "named groups" -> {
        ObjectNode named = f.objectNode();
        budget.add(BYTES_PER_VALUE);
        for (Map.Entry<String, Integer> e : names.entrySet())
          named.set(e.getKey(), group(m, e.getValue(), text, f, budget));
        return named;
      }
      default -> {
        return group(m, 0, text, f, budget);
      }
    }
  }

  private static JsonNode group(Matcher m, int g, String text, JsonNodeFactory f, WorkBudget budget)
      throws Overloaded {
    int start = m.start(g);
    if (start < 0) return f.nullNode();
    // the text, and the engine's copy of it as it is sent
    budget.add(2L * (m.end(g) - start) + BYTES_PER_VALUE);
    return f.stringNode(text.substring(start, m.end(g)));
  }

  private static JsonNode replace(
      Compiled k,
      DeadlineText t,
      String text,
      boolean all,
      long limit,
      WorkBudget budget,
      JsonNodeFactory f)
      throws NodeError {
    StringBuilder out = new StringBuilder(Math.min(text.length(), 8192));
    Matcher m = k.pattern().matcher(t);
    int last = 0;
    long accounted = 0;
    while (m.find()) {
      if (insidePair(m, text)) continue;
      long add = (long) (m.start() - last) + k.replacement().lengthFor(m);
      if (out.length() + add > limit) throw tooLong(limit);
      out.append(text, last, m.start());
      k.replacement().appendTo(out, m, text);
      last = m.end();
      accounted = charge(budget, out, accounted);
      if (!all) break;
    }
    if (out.length() + (long) (text.length() - last) > limit) throw tooLong(limit);
    out.append(text, last, text.length());
    charge(budget, out, accounted);
    budget.add(4L * out.length()); // the string made of it, and the engine's copy as it is sent
    return f.stringNode(out.toString());
  }

  /** Charges what the builder has grown by since the last time (4 bytes a character, with its slack). */
  private static long charge(WorkBudget budget, StringBuilder out, long accounted) throws Overloaded {
    if (out.length() > accounted) budget.add(4L * (out.length() - accounted));
    return out.length();
  }

  private static NodeError tooLong(long limit) {
    return new NodeError(
        "The replaced text would be longer than "
            + Sizes.count(limit)
            + " characters (Largest input applies to it too, counted in characters here): nothing was changed. Replace with less, or raise"
            + " Largest input.");
  }

  private static JsonNode split(
      Pattern p,
      DeadlineText t,
      String text,
      int most,
      boolean dropEmpty,
      JsonNodeFactory f,
      WorkBudget budget)
      throws NodeError {
    ArrayNode pieces = f.arrayNode();
    Matcher m = p.matcher(t);
    int last = 0;
    while (m.find()) {
      if (insidePair(m, text)) continue;
      // an empty match at the very start or end cuts nothing off
      if (m.end() == m.start() && (m.start() == 0 || m.start() == text.length())) continue;
      piece(pieces, text, last, m.start(), most, dropEmpty, f, budget);
      last = m.end();
    }
    piece(pieces, text, last, text.length(), most, dropEmpty, f, budget);
    return pieces;
  }

  private static void piece(
      ArrayNode pieces,
      String text,
      int from,
      int to,
      int most,
      boolean dropEmpty,
      JsonNodeFactory f,
      WorkBudget budget)
      throws NodeError {
    if (dropEmpty && from == to) return;
    if (pieces.size() >= most)
      throw new NodeError(
          "The text would be cut into more than "
              + Sizes.count(most)
              + " pieces (Most results): nothing was written. Narrow the pattern, or raise Most results.");
    budget.add(2L * (to - from) + BYTES_PER_VALUE);
    pieces.add(f.stringNode(text.substring(from, to)));
  }

  // ------------------------------------------------------------------ the draft check

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String op = operationOf(c);
    if (!OPERATIONS.contains(op))
      problems.add(Problem.error("operation", "Unknown operation '" + op + "': use test, extract, replace or split."));
    Pattern p = null;
    if (Documents.blank(c.pattern())) {
      problems.add(Problem.error("pattern", "The node needs a pattern."));
    } else {
      try {
        p = compile(c.pattern(), flags(c));
      } catch (NodeError e) {
        problems.add(Problem.error("pattern", e.getMessage()));
      }
    }
    if (!Documents.blank(c.property())) Paths.checkPath("property", c.property(), problems);
    if (!op.equals("test")) {
      if (!Documents.blank(c.resultPath())) {
        Paths.checkPath("resultPath", c.resultPath(), problems);
        Documents.checkWritable("resultPath", c.resultPath(), problems);
      } else {
        Documents.checkWritable("property", Documents.blank(c.property()) ? "payload" : c.property(), problems);
      }
    }
    if (p != null && op.equals("replace")) {
      try {
        replacement(c.replacement(), p);
      } catch (NodeError e) {
        problems.add(Problem.error("replacement", e.getMessage()));
      }
    }
    if (p != null && op.equals("extract")) {
      String take = Documents.blank(c.take()) ? "match" : c.take().strip();
      if (!Set.of("match", "groups", "named groups").contains(take))
        problems.add(Problem.error("take", "Take is '" + take + "': use match, groups or named groups."));
      else if (take.equals("named groups") && p.namedGroups().isEmpty())
        problems.add(
            Problem.error(
                "take",
                "Take is 'named groups', but the pattern has no named group: write one as (?<name>...)."));
    }
    if (c.matches() != null && !Set.of("first", "all").contains(c.matches()))
      problems.add(Problem.error("matches", "Matches is '" + c.matches() + "': use first or all."));
    if (c.most() != null && (c.most() < 1 || c.most() > HARD_MOST))
      problems.add(Problem.error("most", "Choose 1 to " + Sizes.count(HARD_MOST) + " results."));
    if (c.timeLimitMillis() != null && (c.timeLimitMillis() < 1 || c.timeLimitMillis() > HARD_MAX_TIME_MILLIS))
      problems.add(
          Problem.error("timeLimitMillis", "Choose 1 to " + Sizes.count(HARD_MAX_TIME_MILLIS) + " milliseconds."));
    if (c.maxKib() != null && (c.maxKib() < 1 || c.maxKib() > HARD_MAX_KIB))
      problems.add(Problem.error("maxKib", "Choose 1 to " + Sizes.count(HARD_MAX_KIB) + " KB."));
    else if (!op.equals("test"))
      Capacity.check(
          problems,
          draft,
          "maxKib",
          "The size limit (this node needs several times the text in working memory)",
          (c.maxKib() == null ? DEFAULT_MAX_KIB : c.maxKib()) * Sizes.KIB);
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
