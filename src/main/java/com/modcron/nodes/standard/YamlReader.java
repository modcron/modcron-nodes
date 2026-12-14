// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeError;
import java.io.IOException;
import java.io.Reader;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.snakeyaml.engine.v2.api.LoadSettings;
import org.snakeyaml.engine.v2.common.Anchor;
import org.snakeyaml.engine.v2.constructor.core.ConstructYamlCoreBool;
import org.snakeyaml.engine.v2.constructor.core.ConstructYamlCoreFloat;
import org.snakeyaml.engine.v2.constructor.core.ConstructYamlCoreInt;
import org.snakeyaml.engine.v2.events.AliasEvent;
import org.snakeyaml.engine.v2.events.Event;
import org.snakeyaml.engine.v2.events.MappingStartEvent;
import org.snakeyaml.engine.v2.events.NodeEvent;
import org.snakeyaml.engine.v2.events.ScalarEvent;
import org.snakeyaml.engine.v2.events.SequenceStartEvent;
import org.snakeyaml.engine.v2.exceptions.Mark;
import org.snakeyaml.engine.v2.exceptions.MarkedYamlEngineException;
import org.snakeyaml.engine.v2.exceptions.ReaderException;
import org.snakeyaml.engine.v2.exceptions.YamlEngineException;
import org.snakeyaml.engine.v2.nodes.Tag;
import org.snakeyaml.engine.v2.parser.Parser;
import org.snakeyaml.engine.v2.parser.ParserImpl;
import org.snakeyaml.engine.v2.resolver.ScalarResolver;
import org.snakeyaml.engine.v2.scanner.StreamReader;
import org.snakeyaml.engine.v2.schema.CoreSchema;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Reads YAML 1.2 into a JSON value with SnakeYAML Engine's parser, safely: the parser's events are
 * copied straight into maps, lists, text, numbers, booleans and null by this class (no tree of
 * SnakeYAML's own nodes is built, so a large document is held once, not twice), and a tag that is
 * not one of those kinds is refused, so no tag can build an object of any other kind. Depth,
 * aliases, the number of nodes (aliases expanded) and the memory a document may take are checked
 * as the events arrive.
 */
final class YamlReader {
  private YamlReader() {}

  private static final JsonNodeFactory J = JsonNodeFactory.instance;

  static LoadSettings settings() {
    return LoadSettings.builder()
        .setMaxAliasesForCollections(Integer.MAX_VALUE) // counted here, in our own words
        .setAllowDuplicateKeys(false)
        .setAllowRecursiveKeys(false)
        .setAllowNonScalarKeys(true) // read, and refused with its position below
        .setSchema(new CoreSchema()) // YAML 1.2: true/True/TRUE, null/~, 0x1F, 0o17, .inf
        .setParseComments(false)
        .setCodePointLimit(Integer.MAX_VALUE) // the size limit is checked before
        .setUseMarks(true)
        .build();
  }

  /** Where the characters come from; opened again to find a line, when one is not known. */
  interface Opener {
    Reader open() throws IOException;
  }

  /** Passes characters on, refusing one run of them without whitespace that is too long. */
  private static final class Unbroken extends java.io.FilterReader {
    private long run;

    Unbroken(Reader in) {
      super(in);
    }

    private void see(char c) {
      if (c == ' ' || c == '\t' || c == '\n' || c == '\r') run = 0;
      else if (++run > Documents.MAX_UNBROKEN)
        throw new Documents.LimitError(
            "The YAML in {words} has a single unbroken value (no space or line end) of more than "
                + Sizes.words(Documents.MAX_UNBROKEN)
                + ", which YAML reads very slowly (the unbroken value limit).");
    }

    @Override
    public int read() throws IOException {
      int c = super.read();
      if (c >= 0) see((char) c);
      return c;
    }

    @Override
    public int read(char[] buf, int off, int len) throws IOException {
      int n = super.read(buf, off, len);
      for (int i = 0; i < n; i++) see(buf[off + i]);
      return n;
    }
  }

  /** What was read: one JSON value for each document. */
  static List<JsonNode> read(
      Opener source, boolean all, String words, WorkBudget budget) throws NodeError {
    try (Reader reader = source.open()) {
      return read(reader, source, all, words, budget);
    } catch (IOException e) {
      throw new NodeError("The YAML in " + words + " cannot be read: " + FileNodes.words(e), e);
    }
  }

  private static List<JsonNode> read(
      Reader reader, Opener source, boolean all, String words, WorkBudget budget)
      throws NodeError {
    LoadSettings settings = settings();
    Parser parser = new ParserImpl(settings, new StreamReader(settings, new Unbroken(reader)));
    Builder b = new Builder(parser, settings.getSchema().getScalarResolver(), budget);
    List<JsonNode> docs = new ArrayList<>();
    try {
      parser.next(); // the start of the stream
      while (!parser.checkEvent(Event.ID.StreamEnd)) {
        if (!all && !docs.isEmpty())
          throw new NodeError(
              "The YAML in "
                  + words
                  + " has more than one document (another starts"
                  + at(parser.peekEvent().getStartMark().orElse(null))
                  + "): switch on Multiple documents to read them as a list.");
        parser.next(); // the start of the document
        b.anchors.clear();
        b.open.clear();
        b.aliases = 0;
        b.nodes = 0;
        docs.add(b.value(1));
        parser.next(); // the end of the document
      }
    } catch (Documents.LimitError e) {
      throw new NodeError(e.getMessage().replace("{words}", words));
    } catch (MarkedYamlEngineException e) {
      Mark m = e.getProblemMark().or(e::getContextMark).orElse(null);
      String problem = e.getProblem() == null ? e.getMessage() : e.getProblem();
      throw new NodeError(
          "The YAML in "
              + words
              + " is not valid"
              + at(m)
              + ": "
              + clean(problem)
              + (e.getContext() == null ? "" : " (" + clean(e.getContext()) + ")"));
    } catch (ReaderException e) {
      throw new NodeError(
          "The YAML in "
              + words
              + " has a character that YAML does not allow (U+"
              + String.format("%04X", e.getCodePoint())
              + ")"
              + positionWords(source, e.getPosition())
              + ".");
    } catch (YamlEngineException e) {
      String message = e.getMessage() == null ? "unknown error" : e.getMessage();
      throw new NodeError("The YAML in " + words + " cannot be read: " + clean(message), e);
    }
    if (docs.isEmpty()) throw new NodeError("The YAML in " + words + " has no document.");
    return docs;
  }

  /** " at line L, column C" for the character at a code point position, found by reading again. */
  private static String positionWords(Opener source, long position) {
    try (Reader r = source.open()) {
      long line = 1;
      long column = 1;
      for (long i = 0; i < position; i++) {
        int c = r.read();
        if (c < 0) break;
        if (Character.isHighSurrogate((char) c)) r.read();
        if (c == '\n') {
          line++;
          column = 1;
        } else column++;
      }
      return " at line " + line + ", column " + column;
    } catch (IOException e) {
      return "";
    }
  }

  private static String clean(String s) {
    return s.replaceAll("\\s+", " ").strip();
  }

  private static String shorten(String s) {
    return s.length() <= 40 ? s : s.substring(0, 40) + "...";
  }

  static String at(Mark m) {
    return m == null ? "" : " at line " + (m.getLine() + 1) + ", column " + (m.getColumn() + 1);
  }

  /** Copies the events of one document into JSON, counting depth, aliases, nodes and memory. */
  private static final class Builder {
    final Parser parser;
    final ScalarResolver resolver;
    final Map<String, JsonNode> anchors = new HashMap<>();
    final Set<String> open = new HashSet<>(); // anchors of lists and maps still being read
    final WorkBudget budget;
    int aliases;
    long nodes;

    Builder(Parser parser, ScalarResolver resolver, WorkBudget budget) {
      this.budget = budget;
      this.parser = parser;
      this.resolver = resolver;
    }

    Documents.LimitError refuse(Optional<Mark> m, String what) {
      return new Documents.LimitError(
          "The YAML in {words} " + what + at(m.orElse(null)) + ".");
    }

    private void count(Optional<Mark> m, int depth, boolean collection, boolean expanded) {
      if (++nodes > Documents.MAX_NODES)
        throw refuse(
            m,
            "has more than "
                + Sizes.count(Documents.MAX_NODES)
                + " nodes once its aliases are expanded (the node limit)");
      if (collection && depth > Documents.MAX_DEPTH)
        throw refuse(
            m,
            "is nested deeper than "
                + Documents.MAX_DEPTH
                + " levels"
                + (expanded ? " once its aliases are expanded" : "")
                + " (the depth limit)");
    }

    /** The next node of the document, as JSON, at this depth (the top is 1). */
    JsonNode value(int depth) {
      Event e = parser.next();
      Optional<Mark> mark = e.getStartMark();
      JsonNode result;
      String anchor = e instanceof NodeEvent n && n.getAnchor().isPresent() && !(e instanceof AliasEvent)
          ? n.getAnchor().get().getValue()
          : null;
      switch (e.getEventId()) {
        case Alias -> {
          String name = ((AliasEvent) e).getAlias().getValue();
          if (open.contains(name))
            throw refuse(mark, "has an alias of '" + name + "' inside the list or map it names");
          JsonNode target = anchors.get(name);
          if (target == null) throw refuse(mark, "has an alias of '" + name + "', which names nothing");
          if (target.isContainer() && ++aliases > Documents.MAX_ALIASES)
            throw refuse(
                mark,
                "uses more than "
                    + Documents.MAX_ALIASES
                    + " aliases of lists or maps (the alias limit)");
          return copy(target, depth, mark);
        }
        case Scalar -> {
          ScalarEvent s = (ScalarEvent) e;
          count(mark, depth, false, false);
          result = scalar(s, tag(s.getTag(), null, mark, s));
          // as DocumentCount counts it: null, true/false and 0 to 9 are shared, a number is its node
          budget.add(
              result.isNull() || result.isBoolean() || (result.isInt() && result.intValue() >= 0 && result.intValue() <= 9)
                  ? 0
                  : result.isNumber()
                      ? DocumentCount.YAML_NUMBER
                      : DocumentCount.YAML_VALUE + s.getValue().length());
        }
        case SequenceStart -> {
          SequenceStartEvent s = (SequenceStartEvent) e;
          count(mark, depth, true, false);
          checkTag(s.getTag(), Tag.SEQ, mark);
          if (anchor != null) open.add(anchor);
          ArrayNode a = J.arrayNode();
          while (!parser.checkEvent(Event.ID.SequenceEnd)) {
            a.add(value(depth + 1));
            budget.add(2 * DocumentCount.LIST_ITEM);
          }
          parser.next();
          budget.add(2 * (a.isEmpty() ? DocumentCount.EMPTY_LIST : DocumentCount.YAML_LIST)); // and its copy
          result = a;
        }
        case MappingStart -> {
          MappingStartEvent s = (MappingStartEvent) e;
          count(mark, depth, true, false);
          checkTag(s.getTag(), Tag.MAP, mark);
          if (anchor != null) open.add(anchor);
          result = map(depth);
          budget.add(2 * (result.isEmpty() ? DocumentCount.EMPTY_MAP : DocumentCount.YAML_MAP)); // and its copy
        }
        default -> throw refuse(mark, "has something that is not text, a list or a map");
      }
      if (anchor != null) {
        open.remove(anchor);
        anchors.put(anchor, result);
      }
      return result;
    }

    private ObjectNode map(int depth) {
      ObjectNode o = J.objectNode();
      List<JsonNode> merges = new ArrayList<>();
      while (!parser.checkEvent(Event.ID.MappingEnd)) {
        Event k = parser.peekEvent();
        Optional<Mark> km = k.getStartMark();
        String key;
        boolean merge = false;
        if (k instanceof ScalarEvent ks) {
          parser.next();
          count(km, depth + 1, false, false);
          key = ks.getValue();
          budget.add(DocumentCount.YAML_KEY + key.length() + DocumentCount.ENTRY); // and the copy's entry
          merge = tag(ks.getTag(), null, km, ks).equals(Tag.MERGE);
        } else if (k instanceof AliasEvent) {
          JsonNode v = value(depth + 1);
          if (v.isContainer())
            throw refuse(km, "has a key that is a list or a map, and a key must be text or a number");
          key = v.asString();
        } else {
          throw refuse(km, "has a key that is a list or a map, and a key must be text or a number");
        }
        JsonNode v = value(depth + 1);
        if (merge) {
          merges.add(v);
          continue;
        }
        if (o.has(key)) throw refuse(km, "has the key '" + shorten(key) + "' twice in one map");
        o.set(key, v);
      }
      parser.next();
      // merge keys (<<): what the map names itself wins, then the first of the merged maps
      for (JsonNode m : merges) {
        if (m.isObject()) {
          for (var en : m.properties()) if (!o.has(en.getKey())) o.set(en.getKey(), en.getValue());
        } else if (m.isArray()) {
          for (JsonNode item : m) {
            if (!item.isObject())
              throw refuse(Optional.empty(), "has a merge key (<<) whose list holds something other than maps");
            for (var en : item.properties()) if (!o.has(en.getKey())) o.set(en.getKey(), en.getValue());
          }
        } else {
          throw refuse(Optional.empty(), "has a merge key (<<) that is not a map or a list of maps");
        }
      }
      return o;
    }

    /** A copy of the node an alias names, counted as part of the document. */
    private JsonNode copy(JsonNode n, int depth, Optional<Mark> mark) {
      count(mark, depth, n.isContainer(), true);
      if (n.isObject()) {
        budget.add(2 * DocumentCount.YAML_MAP);
        ObjectNode o = J.objectNode();
        for (var en : n.properties()) {
          budget.add(DocumentCount.YAML_KEY + en.getKey().length() + DocumentCount.ENTRY);
          o.set(en.getKey(), copy(en.getValue(), depth + 1, mark));
        }
        return o;
      }
      if (n.isArray()) {
        budget.add(2 * DocumentCount.YAML_LIST);
        ArrayNode a = J.arrayNode();
        for (JsonNode x : n) {
          budget.add(2 * DocumentCount.LIST_ITEM);
          a.add(copy(x, depth + 1, mark));
        }
        return a;
      }
      return n; // text, numbers, booleans and null are never changed: shared
    }

    private void checkTag(Optional<String> tag, Tag expected, Optional<Mark> mark) {
      if (tag.isPresent() && !tag.get().equals("!") && !tag.get().equals(expected.getValue()))
        throw refuse(mark, "uses the tag " + tag.get() + ", which is refused");
    }

    private Tag tag(Optional<String> tag, Tag unused, Optional<Mark> mark, ScalarEvent s) {
      if (tag.isEmpty() || tag.get().equals("!"))
        return resolver.resolve(s.getValue(), s.getImplicit().canOmitTagInPlainScalar());
      return new Tag(tag.get());
    }

    private JsonNode scalar(ScalarEvent s, Tag tag) {
      Optional<Mark> mark = s.getStartMark();
      try {
        // ${NAME} is the engine's tag for a setting taken from the environment; nothing is looked up here
        if (tag.equals(Tag.STR) || tag.equals(Tag.ENV_TAG)) return J.stringNode(s.getValue());
        if (tag.equals(Tag.NULL)) return J.nullNode();
        org.snakeyaml.engine.v2.nodes.ScalarNode node =
            new org.snakeyaml.engine.v2.nodes.ScalarNode(
                tag, true, s.getValue(), s.getScalarStyle(), Optional.empty(), Optional.empty());
        if (tag.equals(Tag.BOOL)) return J.booleanNode((Boolean) new ConstructYamlCoreBool().construct(node));
        if (tag.equals(Tag.INT)) {
          Object v = new ConstructYamlCoreInt().construct(node);
          if (v instanceof BigInteger b) return J.numberNode(b);
          long l = ((Number) v).longValue();
          return l == (int) l ? J.numberNode((int) l) : J.numberNode(l);
        }
        if (tag.equals(Tag.FLOAT)) {
          double d = (Double) new ConstructYamlCoreFloat().construct(node);
          // JSON has no infinity or not-a-number: they stay text, as YAML spells them
          return Double.isFinite(d) ? J.numberNode(d) : J.stringNode(s.getValue());
        }
      } catch (RuntimeException e) {
        throw refuse(mark, "has '" + shorten(s.getValue()) + "', which is not a valid " + tag.getValue());
      }
      throw refuse(
          mark,
          "uses the tag "
              + tag
              + ", which is refused (only text, numbers, booleans, null, lists and maps are read)");
    }
  }
}
