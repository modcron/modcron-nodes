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
   * whether any of them is past Latin-1 (the string then takes two bytes a character); and whether
   * the parse stops at a text longer than the mapper reads ({@link #MAX_TEXT}): the count is then
   * what is built before it, and the text is not made.
   */
  record Estimate(long tree, long longestText, boolean wide, boolean stops) {
    Estimate(long tree, long longestText, boolean wide) {
      this(tree, longestText, wide, false);
    }
  }


  /**
   * What the parser holds beyond the value while it reads the longest text value, at most: the text
   * in its pieces (two bytes a character) and the builder it joins them in (one byte a character
   * for Latin-1, else two); the string it makes is the value's own, counted in
   * {@link Estimate#tree}. Below {@link #TRANSIENT_FROM} characters it is not counted. A text past
   * {@link #MAX_TEXT}: the pieces up to the limit, where the parser fails (it checks the length as
   * its pieces grow).
   *
   * <p>Measurements: docs/notes/memory-estimates.md, "Parsing long text values".
   */
  static long parseTransient(Estimate e) {
    if (e.longestText() < TRANSIENT_FROM) return 0;
    if (e.stops()) return 2 * e.longestText(); // its pieces, up to the limit: no builder, no string
    return 2 * e.longestText() + (e.wide() ? 2 : 1) * e.longestText();
  }

  /** The longest text value from which {@link #parseTransient} is counted: a parse's own small buffers below. */
  static final long TRANSIENT_FROM = 64 * 1024;

  /** {@link #treeEstimate}'s count, with the longest text value. */
  static Estimate estimate(String text) {
    return estimate(text, MAX_TEXT);
  }

  /** {@link #estimate(String)} with the longest text the parse reads (tests: a small one). */
  static Estimate estimate(String text, long maxText) {
    return estimate(MAPPER.createParser(text), text.length(), maxText, new Span() {
      @Override
      public long chars(long from, long to) {
        return to - from;
      }

      @Override
      public boolean wide(long from, long to) {
        SCANNED.add(to - from); // at most: one add a call, not one a character
        for (int i = (int) from; i < to; i++) if (text.charAt(i) > 0xFF) return true;
        return false;
      }

      @Override
      public int unit(long i) {
        return text.charAt((int) i);
      }

      @Override
      public boolean escapes(long from, long to) {
        // within the span only: a search to the end of the text for each text value would make
        // the count of many small texts take time by the square of the body
        SCANNED.add(to - from);
        for (int i = (int) from; i < to; i++) if (text.charAt(i) == '\\') return true;
        return false;
      }
    }, false);
  }

  /**
   * {@link #estimate(String)} of the text these UTF-8 bytes are ({@code length} bytes from {@code
   * offset}), read from the bytes without making the text: the same count, character for
   * character. The caller has checked that they are UTF-8, do not start with a byte-order mark
   * (the mapper skips one in bytes and refuses it in a text) and have no zero byte in their first
   * four (from which the mapper would read them as UTF-16 or UTF-32).
   */
  static Estimate estimateUtf8(byte[] bytes, int offset, int length) {
    return estimateUtf8(bytes, offset, length, MAX_TEXT);
  }

  /** {@link #estimateUtf8(byte[], int, int)} with the longest text the parse reads (tests). */
  static Estimate estimateUtf8(byte[] bytes, int offset, int length, long maxText) {
    return estimate(MAPPER.createParser(bytes, offset, length), length, maxText, new Span() {
      @Override
      public long chars(long from, long to) {
        long n = 0;
        SCANNED.add(to - from);
        for (long i = offset + from; i < offset + to; i++) {
          int b = bytes[(int) i] & 0xFF;
          if ((b & 0xC0) != 0x80) n += b >= 0xF0 ? 2 : 1; // a pair past the BMP
        }
        return n;
      }

      @Override
      public boolean wide(long from, long to) {
        SCANNED.add(to - from);
        for (long i = offset + from; i < offset + to; i++) {
          if ((bytes[(int) i] & 0xFF) >= 0xC4) return true; // U+0100 and on
        }
        return false;
      }

      @Override
      public int unit(long i) {
        return bytes[(int) (offset + i)] & 0xFF;
      }

      @Override
      public boolean escapes(long from, long to) {
        SCANNED.add(to - from);
        for (long i = offset + from; i < offset + to; i++) if (bytes[(int) i] == '\\') return true;
        return false;
      }
    }, true);
  }

  /** {@link #treeNeed(String)} of the text these UTF-8 bytes are; see {@link #estimateUtf8}. */
  static long treeNeedUtf8(byte[] bytes, int offset, int length, long chars) {
    if (chars < RESERVE_FROM) return 0;
    Estimate e = estimateUtf8(bytes, offset, length);
    return e.tree() + parseTransient(e);
  }

  /** The characters (UTF-16, as a text's length) of {@code to - from} UTF-8 bytes. */
  static long estimateChars(byte[] bytes, int from, int to) {
    long n = 0;
    for (int i = from; i < to; i++) {
      int b = bytes[i] & 0xFF;
      if ((b & 0xC0) != 0x80) n += b >= 0xF0 ? 2 : 1;
    }
    return n;
  }

  /**
   * Tests: the characters (or bytes) the count looked at between the places the parser gave it, in
   * all: each text value is looked at within its own span, so it grows with the body, never with
   * its square.
   */
  static final java.util.concurrent.atomic.LongAdder SCANNED = new java.util.concurrent.atomic.LongAdder();

  /** The characters and their width between two places of the source, as the parser counts them. */
  private interface Span {
    long chars(long from, long to);

    boolean wide(long from, long to);

    /** The character (of a text) or byte (of bytes) at {@code i}. */
    int unit(long i);

    /** Whether there is an escape: then the text may be shorter than written. */
    boolean escapes(long from, long to);
  }

  private static Estimate estimate(
      tools.jackson.core.JsonParser parser, long length, long maxText, Span span, boolean bytes) {
    Containers c = new Containers();
    long[] longest = {0};
    boolean[] longestWide = {false};
    long values = 64;
    java.util.Set<String> names = new java.util.HashSet<>();
    long nameChars = 0;
    long stringAt = -1; // a text value's opening quote, its end not yet known
    try (tools.jackson.core.JsonParser p = JsonNumbers.plain(parser)) {
      for (tools.jackson.core.JsonToken t; (t = p.nextToken()) != null; ) {
        if (stringAt >= 0) {
          long to = at(p, bytes);
          if (pastLimit(span, length, maxText, stringAt, to)) {
            return stopsAt(c, values, maxText);
          }
          values += textBetween(span, length, stringAt, to, longest, longestWide);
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
            stringAt = at(p, bytes);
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
            // a double (the mapper reads no BigDecimal), or the text of a number none can hold
            values += JsonNumbers.staysText(p) ? 16 + text(p.getString()) : 24;
          }
          default -> c.item(); // true, false, null: one shared node each
        }
      }
      if (stringAt >= 0) {
        if (pastLimit(span, length, maxText, stringAt, length)) {
          return stopsAt(c, values, maxText);
        }
        values += textBetween(span, length, stringAt, length, longest, longestWide);
      }
    } catch (RuntimeException notJson) {
      // counted so far; the parse that follows fails in its own words
      if (stringAt >= 0) {
        // it failed after a text value began: within the text (it does not end, or has what a text
        // may not), the parse fails there too, holding the pieces read so far and building no
        // string; after its closing quote, the text is read in full first
        long a = stringAt + 1;
        long fail = failedAt(notJson, bytes, length);
        long q = closingQuote(span, a, fail);
        if (q < 0) {
          return new Estimate(
              COPIES * c.bytes + values, Math.min(read(span, a, fail), maxText), false, true);
        }
        if (pastLimit(span, length, maxText, stringAt, q + 1)) {
          return stopsAt(c, values, maxText);
        }
        values += textBetween(span, length, stringAt, q + 1, longest, longestWide);
      }
    }
    return new Estimate(COPIES * c.bytes + values, longest[0], longestWide[0]);
  }

  /** Where the scan failed in its source (characters of a text, bytes of bytes); else its end. */
  private static long failedAt(RuntimeException e, boolean bytes, long length) {
    if (e instanceof tools.jackson.core.JacksonException je && je.getLocation() != null) {
      long at = bytes ? je.getLocation().getByteOffset() : je.getLocation().getCharOffset();
      if (at >= 0) return Math.min(at, length);
    }
    return length;
  }

  /** The first quote from {@code a} not escaped, before {@code end}; -1 if none. */
  private static long closingQuote(Span span, long a, long end) {
    for (long i = a; i < end; i++) {
      int u = span.unit(i);
      if (u == '\\') i++;
      else if (u == '"') return i;
    }
    return -1;
  }

  /**
   * The characters the text written from {@code a} to {@code b} reads as: an escape is one
   * character ({@code \\uXXXX} too: a pair past the BMP is written as two), all else as written.
   */
  private static long read(Span span, long a, long b) {
    long n = span.chars(a, b);
    if (!span.escapes(a, b)) return n;
    for (long i = a; i < b; i++) {
      if (span.unit(i) != '\\') continue;
      boolean u = i + 1 < b && span.unit(i + 1) == 'u';
      long written = Math.min(u ? 6 : 2, b - i);
      n -= written - 1;
      i += written - 1;
    }
    return n;
  }

  /**
   * Whether the text value from {@code from} (its opening quote) to {@code to} is longer than the
   * mapper reads: more than {@code maxText} ({@link #MAX_TEXT}) characters once read (an escape is
   * one), up to its closing quote.
   */
  private static boolean pastLimit(Span span, long length, long maxText, long from, long to) {
    long a = Math.max(0, from + 1);
    long b = Math.min(length, Math.max(a, to));
    if (b - a <= maxText) return false;
    // its closing quote: before the white space, commas and colons up to the next token
    long q = b - 1;
    while (q >= a && " \t\r\n,:".indexOf(span.unit(q)) >= 0) q--;
    if (q < a || span.unit(q) != '"') return false; // not where it ends: counted as written
    return read(span, a, q) > maxText;
  }

  /** The count when the parse stops at a text past the limit: what is built before it, and the pieces. */
  private static Estimate stopsAt(Containers c, long values, long maxText) {
    return new Estimate(COPIES * c.bytes + values, maxText, false, true);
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
    return reserve(memory, held, treeNeed(text), mayWait, hint);
  }

  /**
   * {@link #reserveTree(NodeMemory, String, boolean, String)} for a trigger that makes a new message
   * of the value: a message that the inboxes after it could never take is refused as never first,
   * whatever working memory is free. Asked for the value alone, a sender would be told "try again
   * later" of it whenever the memory is short, and be refused again each time.
   *
   * <p>The server asks for the value as it counts it; what {@link #treeNeed} has beyond that is added
   * to the same lease. For a text the server does not read as JSON it would ask for a typical
   * value's memory, though the parse ends early: there, only what is needed is asked for.
   */
  static MemoryLease reserveToEmit(
      com.modcron.node.TriggerHost<?> host, String text, boolean mayWait, String hint)
      throws Overloaded {
    long needs = treeNeed(text);
    if (needs <= 0) return null;
    var counted = com.modcron.node.MemoryEstimate.jsonTree(text);
    if (counted.isEmpty() || counted.getAsLong() > needs)
      return reserve(host.memory(), null, needs, mayWait, hint);
    long began = System.nanoTime();
    MemoryLease lease = null;
    try {
      lease =
          mayWait
              ? host.reserveToEmitNewMessageJson(text, WorkWait.asked)
              : host.reserveToEmitNewMessageJson(text);
      long more = needs - lease.bytes();
      if (more > 0) {
        if (mayWait) lease.grow(more, WorkWait.left(began));
        else lease.grow(more);
      }
      return lease;
    } catch (Overloaded e) {
      if (lease != null) lease.close();
      // the inboxes' own never says what to do; the hint is about working memory
      throw Refusal.says(e) && !Refusal.ofWorkingMemory(e) ? e : WorkWait.said(e, began, hint);
    }
  }

  /**
   * {@link #reserveTree(NodeMemory, MemoryLease, String, boolean, String)} for a need the caller
   * counted itself ({@link #treeNeedUtf8}, less what its own reservation already holds for it).
   */
  static MemoryLease reserve(
      NodeMemory memory, MemoryLease held, long needs, boolean mayWait, String hint)
      throws Overloaded {
    if (needs <= 0) {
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

  /** {@link #treeNeed} for a node that reserves whatever the text's length. */
  static long parseNeed(String text) {
    Estimate e = estimate(text);
    return e.tree() + parseTransient(e);
  }

  /**
   * What a list of small records ({@code [{"i":1,"v":"ab"},…]}) of this many characters takes as
   * {@link #treeEstimate(String)} counts it when the records are numbered as they come: the same
   * values repeated count more (see {@link #SIZES_HELP}), so this is no upper bound. Lists of texts
   * or numbers take less; lists of lists or empty objects up to about
   * three times as much.
   */
  static long typical(long chars) {
    return TYPICAL_PER_CHAR * chars + 64;
  }

  /** {@link #typical}'s bytes a character: a list of numbered small records counts 37 to 38.3. */
  static final long TYPICAL_PER_CHAR = 39;

  /** What the help says a value takes, as {@link #treeEstimate(String)} counts it. */
  static final String SIZES_HELP =
      "about 20 times the text for a list of texts, 37 to 47 for a list of small records and up to 100"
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
      Span span, long length, long from, long to, long[] longest, boolean[] longestWide) {
    long a = Math.max(0, from + 1);
    long b = Math.min(length, Math.max(a, to));
    long chars = span.chars(a, b);
    boolean wide = span.wide(a, b);
    // the parser's pieces hold the text as read (an escape is one character), not as written
    long read = read(span, a, b);
    if (read > longest[0]) {
      longest[0] = read;
      longestWide[0] = wide;
    }
    long bytes = wide ? 2L * chars : chars;
    return 24 + 16 + (bytes + 7) / 8 * 8;
  }

  /** Where the parser's current token starts in its source: characters of a text, bytes of bytes. */
  private static long at(tools.jackson.core.JsonParser p, boolean bytes) {
    tools.jackson.core.TokenStreamLocation l = p.currentTokenLocation();
    return bytes ? l.getByteOffset() : l.getCharOffset();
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

  /** Reads a number that no 64-bit float can hold as the text of its digits ({@link JsonNumbers}). */
  static final JsonMapper MAPPER =
      JsonMapper.builder(
              new JsonNumbers(
                  JsonFactory.builder()
                      .streamReadConstraints(
                          StreamReadConstraints.builder()
                              .maxNestingDepth(MAX_NESTING_DEPTH)
                              .build())))
          .build();

  /**
   * The longest text value the mapper reads, in characters (its read constraints): a longer one
   * fails the parse once the parser holds this many characters of it, and the body stays text.
   */
  static final long MAX_TEXT =
      MAPPER.tokenStreamFactory().streamReadConstraints().getMaxStringLength();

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
