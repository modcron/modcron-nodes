// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.io.Reader;

/**
 * What reading an XML or YAML document holds at its peak, counted in one pass over its text before
 * it is read: the value, and the copy the engine makes of the result when it moves on (made while
 * the value is still held; the copy has its own objects, lists and entries, and shares the value's
 * texts, numbers and keys). The elements, attributes, maps, lists, keys and values are each counted
 * at what they were measured to take, plus the text. Nothing is built and nothing is kept but a few
 * counters and buffers, so a document of large records is not reserved for as if it were all small
 * elements.
 *
 * <p>The count reads the text as it is written, not as a parser would: what is inside a comment, a
 * quoted text or a block of YAML text may be counted as structure. That errs towards more. What it
 * misses (an alias of YAML expanded, thousands of distinct element names) is counted as the value
 * is built, and grows the reservation then (see {@link WorkBudget}).
 *
 * <p>The costs were measured as the heap the value and its copy retain after a full collection, on
 * documents of 2 MiB of one shape each (compressed object pointers, heaps under 32 GB), and fitted.
 * Measured per character of text, then counted: XML {@code <i a="1">x</i>} 44.1 and 46.8, {@code
 * <i a="1"/>} 49.5 and 50.4, nested elements 38.3 and 40.6, records of a few fields 5.9 to 15.9
 * and 6.9 to 17.1; YAML {@code - {i: 1, v: ab}} 37.5 and 41.0, {@code [{a: 1}, …]} 54.9 and 57.0,
 * {@code - {a: {b: {c: 1}}}} 69.4 and 70.1, records 10.0 to 17.2 and 11.5 to 18.8. The count is
 * 1.0 to 1.3 times what is held for every shape tried, but three: lists of nothing but nulls or
 * digits (2 a character, counted at 5), lists of small lists (1.2 to 1.5), and elements of
 * thousands of distinct names (0.82), which the count kept while reading covers.
 */
final class DocumentCount {
  private DocumentCount() {}

  // Measured costs, in bytes (fitted to the shapes in the class comment).

  /** An XML element's own value when it holds only text: a text node and its string. */
  static final long XML_ELEMENT = 56;

  /** More for an XML element that is an object (it has attributes or child elements). */
  static final long XML_OBJECT = 104;

  /** An XML attribute: an entry, its key ("@" and the name) and its text value. */
  static final long XML_ATTRIBUTE = 118;

  /** An XML text beside attributes or child elements: an entry under the text key and its value. */
  static final long XML_TEXT_ENTRY = 107;

  /** An XML element in its parent's object (element names are held once, by the parser). */
  static final long XML_ENTRY = 40;

  /**
   * More for an entry whose name is new, in a document of very many names: its own string and a
   * place in the map's table. Counted while reading only; the count before misses it.
   */
  static final long XML_NEW_NAME = 56;

  /** A place in a list (an XML element repeating its previous sibling's name, a YAML item). */
  static final long LIST_ITEM = 8;

  /** An XML element that starts a list: the second of a name, the list made for both. */
  static final long LIST = 64;

  /**
   * XML: each character of the document. Most are markup, not held; a text beyond Latin-1 is held
   * at two bytes a character, which the count kept while reading adds (see {@link XmlReader}).
   */
  static final long XML_PER_CHAR = 1;

  /** A YAML map: the node, its map and the map's table. */
  static final long YAML_MAP = 152;

  /** A YAML list that is not empty: the node, its list and the list's first array of ten. */
  static final long YAML_LIST = 96;

  /** An empty map ({}): the node and its map, no table yet. */
  static final long EMPTY_MAP = 78;

  /** An empty list ([]): the node and its list, no array yet. */
  static final long EMPTY_LIST = 40;

  /** A map's entry, without its key's string. */
  static final long ENTRY = 40;

  /** A YAML key: its string and the map's entry. */
  static final long YAML_KEY = 88;

  /** A YAML value that is not a map or list: a text node and its string. */
  static final long YAML_VALUE = 64;

  /** A YAML number: its node (small whole numbers are shared, others take this). */
  static final long YAML_NUMBER = 24;

  /** YAML: each character of the document, for the strings that hold its text. */
  static final long YAML_PER_CHAR = 1;

  /** Reads characters from a reader through one buffer. */
  private static final class Chars {
    final Reader in;
    final char[] buf = new char[8192];
    int pos;
    int len;
    long count;

    Chars(Reader in) {
      this.in = in;
    }

    int next() throws IOException {
      if (pos == len && !fill()) return -1;
      count++;
      return buf[pos++];
    }

    int peek() throws IOException {
      if (pos == len && !fill()) return -1;
      return buf[pos];
    }

    private boolean fill() throws IOException {
      int n;
      do n = in.read(buf, 0, buf.length);
      while (n == 0);
      if (n < 0) return false;
      pos = 0;
      len = n;
      return true;
    }

    /** Skips past the next occurrence of {@code end}. */
    void skipPast(String end) throws IOException {
      int matched = 0;
      int c;
      while (matched < end.length() && (c = next()) != -1) {
        if (c == end.charAt(matched)) matched++;
        else matched = c == end.charAt(0) ? 1 : 0;
      }
    }
  }

  /** How deep the sibling names are followed; deeper elements count as entries. */
  private static final int NAME_DEPTH = 256;

  /**
   * The value an XML document becomes, in bytes. An element with only text is a text value; one
   * with attributes or child elements an object, with an entry for each attribute and each text
   * beside attributes. An element is an entry of its parent's object, or a place in a list when it
   * repeats the name of the sibling before it.
   */
  static long xml(Reader text) throws IOException {
    Chars in = new Chars(text);
    long elements = 0, objects = 0, attributes = 0, texts = 0, entries = 0, items = 0, lists = 0;
    long[] sibling = new long[NAME_DEPTH]; // the hash of the name of the last child at each depth, 0 none
    boolean[] repeated = new boolean[NAME_DEPTH]; // ... and whether it already repeated (a list)
    int depth = 0;
    boolean lastWasStart = false; // the last tag opened an element that has no child yet
    boolean lastIsObject = false; // ... and has attributes, so it is an object already
    boolean textPending = false; // the element just opened has attributes: text in it is an entry
    int c;
    while ((c = in.next()) != -1) {
      if (c != '<') {
        if (textPending && !Character.isWhitespace(c)) {
          texts++;
          textPending = false;
        }
        continue;
      }
      textPending = false;
      int p = in.peek();
      if (p == '/') {
        in.skipPast(">");
        if (depth > 0) depth--;
        lastWasStart = false;
        continue;
      }
      if (p == '?') {
        in.skipPast("?>");
        continue;
      }
      if (p == '!') {
        in.next();
        if (in.peek() == '-') in.skipPast("-->");
        else if (in.peek() == '[') in.skipPast("]]>");
        else in.skipPast(">");
        continue;
      }
      elements++;
      if (lastWasStart && !lastIsObject) objects++; // its parent has a child: an object
      long name = 1; // never 0
      boolean inName = true;
      int atts = 0;
      int quote = 0;
      boolean selfClosing = false;
      while ((c = in.next()) != -1) {
        if (quote != 0) {
          if (c == quote) quote = 0;
        } else if (c == '"' || c == '\'') {
          quote = c;
        } else if (c == '=') {
          atts++;
        } else if (c == '>') {
          break;
        } else if (c == '/' && in.peek() == '>') {
          selfClosing = true;
        } else if (inName && (c == ' ' || c == '\t' || c == '\n' || c == '\r')) {
          inName = false;
        } else if (inName) {
          name = name * 31 + c;
        }
      }
      if (name == 0) name = 1;
      if (depth < NAME_DEPTH) {
        if (sibling[depth] == name) {
          items++;
          if (!repeated[depth]) lists++;
          repeated[depth] = true;
        } else {
          entries++;
          sibling[depth] = name;
          repeated[depth] = false;
        }
      } else {
        entries++;
      }
      attributes += atts;
      if (atts > 0) objects++;
      lastWasStart = !selfClosing;
      lastIsObject = atts > 0;
      textPending = atts > 0 && !selfClosing;
      if (!selfClosing) {
        depth++;
        if (depth < NAME_DEPTH) {
          sibling[depth] = 0;
          repeated[depth] = false;
        }
      }
    }
    long value =
        elements * XML_ELEMENT
            + objects * XML_OBJECT
            + attributes * XML_ATTRIBUTE
            + texts * XML_TEXT_ENTRY
            + entries * XML_ENTRY
            + items * LIST_ITEM
            + lists * LIST
            + in.count * XML_PER_CHAR;
    // the copy: every object, entry and list again; its texts and keys are shared with the value
    long copy =
        objects * (XML_ELEMENT + XML_OBJECT)
            + (attributes + texts + entries) * XML_ENTRY
            + items * LIST_ITEM
            + lists * LIST;
    return value + copy;
  }

  /** The deepest flow collection whose kind is followed; deeper ones count as lists. */
  private static final int FLOW_DEPTH = 256;

  /**
   * The value a YAML document becomes, in bytes, with room: its maps and lists (block and flow),
   * each key as an entry, each item as a place in a list, each value that is not a map or list as a
   * text value, and its text.
   */
  static long yaml(Reader text) throws IOException {
    Chars in = new Chars(text);
    long maps = 0, lists = 0, keys = 0, items = 0, values = 0; // values: bytes
    long emptyMaps = 0, emptyLists = 0;
    boolean[] flowIsMap = new boolean[FLOW_DEPTH];
    int flow = 0; // how deep in flow collections
    boolean lineStart = true; // only spaces so far on this line
    boolean blockPending = true; // a block collection may start on the next line with content
    long itemScalar = -1; // what was counted for an item's value on this line, which may be a map
    int prev = '\n';
    int c;
    while ((c = in.next()) != -1) {
      if (c == '\n') {
        lineStart = true;
        itemScalar = -1;
        prev = c;
        continue;
      }
      if (c == ' ' || c == '\t' || c == '\r') {
        prev = c;
        continue;
      }
      boolean tokenStart = prev == '\n' || prev == ' ' || prev == '\t' || prev == '[' || prev == '{' || prev == ',';
      if (c == '#' && (tokenStart || prev == '\r')) {
        in.skipPast("\n");
        lineStart = true;
        itemScalar = -1;
        prev = '\n';
        continue;
      }
      if (flow == 0 && c == '-' && (lineStart || prev == ' ') && isBreak(in.peek())) {
        if (blockPending) lists++;
        blockPending = false;
        items++;
        lineStart = false;
        prev = ' ';
        itemScalar = countValue(in);
        if (itemScalar >= 0) values += itemScalar;
        else blockPending = in.peek() == '-'; // "- - x": a list in the list
        continue;
      }
      if (c == ':' && isBreak(in.peek())) {
        keys++;
        if (flow == 0) {
          if (itemScalar >= 0) { // "- key: value": the item is a map, not a text
            values -= itemScalar;
            maps++;
            itemScalar = -1;
          } else if (blockPending) {
            maps++;
          }
          blockPending = false;
        }
        long value = countValue(in);
        if (value >= 0) values += value;
        else if (flow == 0) blockPending = true;
        lineStart = false;
        prev = ' ';
        continue;
      }
      if (c == '{' || c == '[') {
        boolean empty = in.peek() == (c == '{' ? '}' : ']');
        if (empty) emptyMaps += c == '{' ? 1 : 0;
        if (empty) emptyLists += c == '[' ? 1 : 0;
        else if (c == '{') maps++;
        else lists++;
        if (flow < FLOW_DEPTH) flowIsMap[flow] = c == '{';
        flow++;
        blockPending = false;
        if (c == '[') values += Math.max(0, countValue(in));
        lineStart = false;
        prev = c;
        continue;
      }
      if ((c == '}' || c == ']') && flow > 0) {
        flow--;
        prev = c;
        lineStart = false;
        continue;
      }
      if (c == ',' && flow > 0) {
        boolean inMap = flow <= FLOW_DEPTH && flowIsMap[flow - 1];
        if (!inMap) {
          items++;
          values += Math.max(0, countValue(in));
        }
        prev = c;
        continue;
      }
      if ((c == '"' || c == '\'') && tokenStart) {
        skipQuoted(in, c);
        prev = c;
        lineStart = false;
        continue;
      }
      lineStart = false;
      prev = c;
    }
    if (values == 0 && keys == 0 && items == 0 && in.count > 0) values = YAML_VALUE; // one text
    long containers =
        maps * YAML_MAP
            + emptyMaps * EMPTY_MAP
            + emptyLists * EMPTY_LIST
            + lists * YAML_LIST
            + items * LIST_ITEM;
    long value = containers + keys * YAML_KEY + values + in.count * YAML_PER_CHAR;
    // the copy: every map, list and entry again; its texts, numbers and keys are shared
    long copy = containers + keys * ENTRY;
    return value + copy;
  }

  private static boolean isBreak(int c) {
    return c == ' ' || c == '\n' || c == '\r' || c == '\t' || c == -1;
  }

  /**
   * After a key's colon, an item's dash, an opening bracket or a comma: what the value that follows
   * on the line takes, or -1 when none does (a map or list, or nothing, follows). A plain value is
   * read up to where it ends, or up to a colon (the main loop then sees whether it was a key); a
   * quoted one is left for the main loop to skip.
   */
  private static long countValue(Chars in) throws IOException {
    int c;
    while ((c = in.peek()) == ' ' || c == '\t') in.next();
    if (c == -1 || c == '\n' || c == '\r' || c == '{' || c == '[' || c == '#' || c == ']' || c == '|' || c == '>')
      return -1;
    if (c == '"' || c == '\'') return YAML_VALUE;
    if (c == '-') { // a list item in the list ("- - x"), or a negative number
      in.next();
      if (isBreak(in.peek())) return -1; // "- -": not reached by the main loop's own check; harmless
    }
    int length = 0;
    boolean numeric = true;
    long word = 0; // the first characters, lower case, for null, true, false
    while ((c = in.peek()) != -1
        && c != ' ' && c != '\t' && c != '\n' && c != '\r' && c != ',' && c != ']' && c != '}' && c != '#' && c != ':') {
      in.next();
      if (length < 6) word = word * 128 + Character.toLowerCase(c);
      length++;
      if (!(c >= '0' && c <= '9') && c != '.' && c != '_' && c != '+' && c != '-' && c != 'e' && c != 'E')
        numeric = false;
    }
    if (length == 0) return YAML_VALUE;
    if (numeric) return length == 1 && word >= '0' && word <= '9' ? 0 : YAML_NUMBER; // 0 to 9 are shared
    if (length <= 5 && (word == NULL_WORD || word == TRUE_WORD || word == FALSE_WORD || word == '~'))
      return 0; // shared nodes
    return YAML_VALUE;
  }

  private static long word(String w) {
    long n = 0;
    for (char ch : w.toCharArray()) n = n * 128 + ch;
    return n;
  }

  private static final long NULL_WORD = word("null");
  private static final long TRUE_WORD = word("true");
  private static final long FALSE_WORD = word("false");

  private static void skipQuoted(Chars in, int quote) throws IOException {
    int c;
    while ((c = in.next()) != -1) {
      if (quote == '"' && c == '\\') in.next();
      else if (c == quote) {
        if (quote == '\'' && in.peek() == '\'') in.next();
        else return;
      }
    }
  }
}
