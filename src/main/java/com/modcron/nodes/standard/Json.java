// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.exc.StreamConstraintsException;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.json.JsonMapper;

/**
 * The one JSON mapper of this plugin. Every JSON a node parses from outside input goes through it,
 * so nothing nested deeper than {@link #MAX_NESTING_DEPTH} levels gets in (a payload
 * just under Jackson's own limit of 500 broke the message log's writer).
 */
final class Json {
  private Json() {}

  /** The deepest nesting an outside JSON may have. Core's Server API refuses the same. */
  static final int MAX_NESTING_DEPTH = 200;

  /** What a sender is told when its JSON is too deep. */
  static final String TOO_DEEP_TEXT = "nested deeper than " + MAX_NESTING_DEPTH + " levels";

  /**
   * The value's lists and objects at the peak of a send: the node's own, the message history's
   * entry and the copy delivered to the next inbox (with one copy in the engine, the delivered
   * copy is the history's, but the node's own is still held as it is sent, so the peak is the
   * same). Texts and numbers are shared by all three.
   */
  static final int COPIES = 3;

  /**
   * What the value parsed from this JSON text takes at the peak of its send, counted from the text
   * itself with a streaming read that keeps nothing: the lists and objects ({@link Containers})
   * once for the node and in each of the engine's copies as the message moves on, {@link #COPIES}
   * in all, and the texts and numbers once (the copies share them). Sizes as a class histogram
   * gives them (JDK 27, compressed pointers). A text that is not JSON is counted up to where it
   * stops being JSON; the parse then fails as it would have. A caller counts the very text it
   * parses, with this mapper: a text changed between the two (stripped, say) could stop the count
   * at once and still be read into a large value.
   */
  static long treeEstimate(String text) {
    return estimate(text).tree();
  }

  /**
   * What {@link #treeEstimate} counts, with the longest text value met: its characters, and
   * whether any of them is past Latin-1 (the string then takes two bytes a character).
   */
  record Estimate(long tree, long longestText, boolean wide) {}

  /**
   * What the parser holds beyond the value while it reads the longest text value, at most: the
   * text in its pieces (two bytes a character) and the builder it joins them in (one byte a
   * character for Latin-1, else two); the string it makes is the value's own, counted in {@link
   * Estimate#tree}. MEASURED with a heap dump at the end of an 80 MB text: the pieces 160 MB, the
   * builder 80 MB, the string 80 MB. Below {@link #TRANSIENT_FROM} characters it is not counted.
   */
  static long parseTransient(Estimate e) {
    if (e.longestText() < TRANSIENT_FROM) return 0;
    return 2 * e.longestText() + (e.wide() ? 2 : 1) * e.longestText();
  }

  /** The longest text value from which {@link #parseTransient} is counted: a parse's own small buffers below. */
  static final long TRANSIENT_FROM = 64 * 1024;

  /** {@link #treeEstimate}'s count, with the longest text value. */
  static Estimate estimate(String text) {
    Containers c = new Containers();
    long[] longest = {0};
    boolean[] longestWide = {false};
    long values = 64;
    java.util.Set<String> names = new java.util.HashSet<>();
    long nameChars = 0;
    long stringAt = -1; // a text value's opening quote, its end not yet known
    try (tools.jackson.core.JsonParser p = MAPPER.createParser(text)) {
      for (tools.jackson.core.JsonToken t; (t = p.nextToken()) != null; ) {
        if (stringAt >= 0) {
          values += textBetween(text, stringAt, p.currentTokenLocation().getCharOffset(), longest, longestWide);
          stringAt = -1;
        }
        switch (t) {
          case START_OBJECT -> c.open(true);
          case START_ARRAY -> c.open(false);
          case END_OBJECT, END_ARRAY -> c.close();
          case PROPERTY_NAME -> {
            String n = p.currentName();
            // names are held once each by the parser's table of names: counted once while few
            // and short (so the set kept to tell them apart stays small); past that, every time
            boolean room = names.size() < DISTINCT_NAMES && nameChars + n.length() <= NAME_CHARS;
            boolean first = room ? names.add(n) : !names.contains(n);
            if (first) {
              values += text(n);
              if (room) nameChars += n.length();
            }
          }
          case VALUE_STRING -> {
            // counted from the source between its quote and the next token, never read into a
            // string here: the parser skips a text not asked for, so a long one is not copied
            // (its escapes count as written, at least what they become)
            c.item();
            values += 16;
            stringAt = p.currentTokenLocation().getCharOffset();
          }
          case VALUE_NUMBER_INT -> {
            c.item();
            values +=
                switch (p.getNumberType()) {
                  case INT -> 16;
                  case LONG -> 24;
                  default -> 16 + 40 + 16 + p.getString().length() / 2; // BigInteger and its ints
                };
          }
          case VALUE_NUMBER_FLOAT -> {
            c.item();
            values += 24; // a double (the mapper reads no BigDecimal)
          }
          default -> c.item(); // true, false, null: one shared node each
        }
      }
      if (stringAt >= 0) {
        values += textBetween(text, stringAt, text.length(), longest, longestWide);
      }
    } catch (RuntimeException notJson) {
      // counted so far; the parse that follows fails in its own words
    }
    return new Estimate(COPIES * c.bytes + values, longest[0], longestWide[0]);
  }

  /**
   * A JSON text under this many characters reserves nothing before its parse: the collector's
   * headroom is there for small things, and a lease per small message is cost on the commonest
   * path.
   */
  static final long RESERVE_FROM = 64 * 1024;

  /**
   * The working memory for the value a trigger is about to parse from JSON text it received (an
   * HTTP body, a WebSocket message, an MQTT message), asked for before the parse: {@link
   * #treeNeed}, the value as Transform's json-parse and HTTP Request count it, and what the parser
   * holds while it reads a long text. Nothing (null) for a text under {@link
   * #RESERVE_FROM}. The caller closes the lease once the message is made.
   *
   * @param mayWait wait for room (up to {@link WorkWait#WAIT} or the node's time limit), or ask
   *     once and be refused at once when there is none
   * @param hint what the sender can do about a refusal, after the server's words
   * @throws Overloaded no room for the value, in the server's words with the hint
   */
  static MemoryLease reserveTree(NodeMemory memory, String text, boolean mayWait, String hint)
      throws Overloaded {
    return reserveTree(memory, null, text, mayWait, hint);
  }

  /**
   * {@link #reserveTree(NodeMemory, String, boolean, String)}, growing {@code held} by the value
   * when the caller already holds a lease for this message (the read's own): one ask, so a value
   * larger than the server's working memory is still given when nothing else is held, where a
   * second lease beside it would never be alone. A grow does not wait. Returns null when it grew
   * {@code held} (the caller gives that back as before) or asked for nothing.
   */
  static MemoryLease reserveTree(
      NodeMemory memory, MemoryLease held, String text, boolean mayWait, String hint)
      throws Overloaded {
    long needs = treeNeed(text);
    if (needs == 0) {
      return null; // the commonest path pays nothing for the rule
    }
    if (held != null) {
      try {
        held.grow(needs);
        return null;
      } catch (Overloaded e) {
        throw WorkWait.hinted(e, hint);
      }
    }
    return mayWait ? WorkWait.reserve(memory, needs, hint) : WorkWait.now(memory, needs, hint);
  }

  /**
   * What {@link #reserveTree} asks for this text: the value ({@link #treeEstimate}) and what the
   * parser holds beside it while it reads the longest text value ({@link #parseTransient});
   * nothing under {@link #RESERVE_FROM}.
   */
  static long treeNeed(String text) {
    if (text.length() < RESERVE_FROM) return 0;
    Estimate e = estimate(text);
    return e.tree() + parseTransient(e);
  }

  /**
   * What a list of small records ({@code [{"i":1,"v":"ab"},…]}) of this many characters takes as
   * {@link #treeEstimate(String)} counts it, at most: what a node sets aside for JSON it has not
   * seen yet. Lists of texts or numbers take less; lists of lists or empty objects up to about
   * three times as much.
   */
  static long typical(long chars) {
    return TYPICAL_PER_CHAR * chars + 64;
  }

  /** {@link #typical}'s bytes a character: a list of small records counts 37 to 38.3. */
  static final long TYPICAL_PER_CHAR = 39;

  /** What the help says a value takes, as {@link #treeEstimate(String)} counts it. */
  static final String SIZES_HELP =
      "about 20 times the text for a list of texts, 37 for a list of small records and up to 100"
          + " for lists of empty lists or objects (the value, and the server's copies of its lists"
          + " and objects as the message moves on), counted from the text, before the value is"
          + " built";

  /** Field names kept apart to count each once; beyond this many, every name is counted. */
  static final int DISTINCT_NAMES = 10_000;

  /** The characters of the names kept apart, at most: the set holds them beside the text. */
  static final int NAME_CHARS = 64 * 1024;

  /**
   * A text value's string, from the source between its opening quote ({@code from}) and the next
   * token ({@code to}): at most the characters there, two bytes each if any is past Latin-1.
   */
  private static long textBetween(
      String source, long from, long to, long[] longest, boolean[] longestWide) {
    int a = (int) Math.max(0, from + 1);
    int b = (int) Math.min(source.length(), Math.max(a, to));
    boolean wide = false;
    for (int i = a; i < b && !wide; i++) wide = source.charAt(i) > 0xFF;
    if (b - a > longest[0]) {
      longest[0] = b - a;
      longestWide[0] = wide;
    }
    long bytes = wide ? 2L * (b - a) : (b - a);
    return 24 + 16 + (bytes + 7) / 8 * 8;
  }

  /** A text node's string: the string and its bytes, one a character for Latin-1, else two. */
  private static long text(String s) {
    long bytes = LargeText.wide(s) ? 2L * s.length() : s.length();
    return 24 + 16 + (bytes + 7) / 8 * 8;
  }

  /**
   * The lists and objects of one copy of a value: an object node with its map (16 + 56), the map's
   * table once it has an entry (16 and 4 a place, from 16 places, doubled past three quarters
   * full), an entry a field (32), and 16 for the view a node's deepCopy makes; a list node with
   * its list (16 + 24) and the list's array once it has an item (16 and 4 a place, from 10 places,
   * half as large again when full).
   */
  static final class Containers {
    long bytes;
    private long[] counts = new long[16];
    private boolean[] objects = new boolean[16];
    private int depth;

    void open(boolean object) {
      item();
      bytes += object ? 16 + 56 + 16 : 16 + 24;
      if (depth == counts.length) {
        counts = java.util.Arrays.copyOf(counts, depth * 2);
        objects = java.util.Arrays.copyOf(objects, depth * 2);
      }
      counts[depth] = 0;
      objects[depth++] = object;
    }

    void item() {
      if (depth > 0) counts[depth - 1]++;
    }

    void close() {
      long n = counts[--depth];
      if (n == 0) return;
      if (objects[depth]) {
        long table = 16;
        while (n > table * 3 / 4) table *= 2;
        bytes += 16 + 4 * table + 32 * n;
      } else {
        long places = 10;
        while (places < n) places += places >> 1;
        bytes += (16 + 4 * places + 7) / 8 * 8;
      }
    }
  }

  static final JsonMapper MAPPER =
      JsonMapper.builder(
              JsonFactory.builder()
                  .streamReadConstraints(
                      StreamReadConstraints.builder().maxNestingDepth(MAX_NESTING_DEPTH).build())
                  .build())
          .build();

  /** Whether the failure of a parse is the nesting limit (and not, say, a syntax error). */
  static boolean isTooDeep(Throwable e) {
    return e instanceof StreamConstraintsException
        && e.getMessage() != null
        && e.getMessage().contains("nesting depth");
  }

  /** Thrown where a caller must tell a sender, not guess: the JSON is nested too deep. */
  static final class TooDeepException extends RuntimeException {
    TooDeepException(Throwable cause) {
      super(TOO_DEEP_TEXT, cause);
    }
  }
}
