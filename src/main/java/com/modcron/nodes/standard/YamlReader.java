// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeError;
import java.io.IOException;
import java.io.Reader;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.snakeyaml.engine.v2.api.LoadSettings;
import org.snakeyaml.engine.v2.composer.Composer;
import org.snakeyaml.engine.v2.constructor.core.ConstructYamlCoreBool;
import org.snakeyaml.engine.v2.constructor.core.ConstructYamlCoreFloat;
import org.snakeyaml.engine.v2.constructor.core.ConstructYamlCoreInt;
import org.snakeyaml.engine.v2.events.Event;
import org.snakeyaml.engine.v2.exceptions.Mark;
import org.snakeyaml.engine.v2.exceptions.MarkedYamlEngineException;
import org.snakeyaml.engine.v2.exceptions.ReaderException;
import org.snakeyaml.engine.v2.exceptions.YamlEngineException;
import org.snakeyaml.engine.v2.nodes.MappingNode;
import org.snakeyaml.engine.v2.nodes.Node;
import org.snakeyaml.engine.v2.nodes.NodeTuple;
import org.snakeyaml.engine.v2.nodes.ScalarNode;
import org.snakeyaml.engine.v2.nodes.SequenceNode;
import org.snakeyaml.engine.v2.nodes.Tag;
import org.snakeyaml.engine.v2.parser.Parser;
import org.snakeyaml.engine.v2.parser.ParserImpl;
import org.snakeyaml.engine.v2.schema.CoreSchema;
import org.snakeyaml.engine.v2.scanner.StreamReader;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Reads YAML 1.2 into a JSON value with SnakeYAML Engine, safely: the text is only composed into
 * nodes and then copied into maps, lists, text, numbers, booleans and null by this class, so no
 * tag can build an object of any other kind, and a tag that is not one of those is refused. The
 * depth is checked on the parser's events (before the composer recurses), the aliases by the
 * engine's own cap, and the number of nodes while aliases are expanded.
 */
final class YamlReader {
  private YamlReader() {}

  private static final JsonNodeFactory J = JsonNodeFactory.instance;

  static LoadSettings settings() {
    return LoadSettings.builder()
        .setMaxAliasesForCollections(Documents.MAX_ALIASES)
        .setAllowDuplicateKeys(false)
        .setAllowRecursiveKeys(false)
        .setAllowNonScalarKeys(true) // read, and refused with its position by the Converter
        .setSchema(new CoreSchema()) // YAML 1.2: true/True/TRUE, null/~, 0x1F, 0o17, .inf
        .setParseComments(false)
        .setCodePointLimit(Integer.MAX_VALUE) // the size limit is checked before
        .setUseMarks(true)
        .build();
  }

  /** The parser's events, refusing a document nested past the depth limit. */
  private static final class Limited implements Parser {
    private final Parser inner;
    private int depth;
    Mark last;

    Limited(Parser inner) {
      this.inner = inner;
    }

    @Override
    public boolean checkEvent(Event.ID choice) {
      return inner.checkEvent(choice);
    }

    @Override
    public Event peekEvent() {
      return inner.peekEvent();
    }

    @Override
    public boolean hasNext() {
      return inner.hasNext();
    }

    @Override
    public Event next() {
      Event e = inner.next();
      Optional<Mark> m = e.getStartMark();
      if (m.isPresent()) last = m.get();
      switch (e.getEventId()) {
        case SequenceStart, MappingStart -> {
          if (++depth > Documents.MAX_DEPTH)
            throw new Documents.LimitError(
                "{words} is nested deeper than "
                    + Documents.MAX_DEPTH
                    + " levels (the depth limit)"
                    + at(m.orElse(null))
                    + ".");
        }
        case SequenceEnd, MappingEnd -> depth--;
        default -> {}
      }
      return e;
    }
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
            "{words} has a single unbroken value (no space or line end) of more than "
                + Sizes.bytes(Documents.MAX_UNBROKEN)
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
  static List<JsonNode> read(Opener source, boolean all, String words) throws NodeError {
    try (Reader reader = source.open()) {
      return read(reader, source, all, words);
    } catch (IOException e) {
      throw new NodeError("The YAML in " + words + " cannot be read: " + FileNodes.words(e), e);
    }
  }

  private static List<JsonNode> read(Reader reader, Opener source, boolean all, String words)
      throws NodeError {
    LoadSettings settings = settings();
    Reader scanned = new Unbroken(reader);
    Limited parser = new Limited(new ParserImpl(settings, new StreamReader(settings, scanned)));
    Composer composer = new Composer(settings, parser);
    List<JsonNode> docs = new ArrayList<>();
    try {
      while (composer.hasNext()) {
        if (!all && !docs.isEmpty())
          throw new NodeError(
              "The YAML in "
                  + words
                  + " has more than one document (another starts"
                  + at(parser.peekEvent().getStartMark().orElse(null))
                  + "): switch on Multiple documents to read them as a list.");
        Node node = composer.next();
        docs.add(new Converter(words).convert(node, 1));
      }
    } catch (Documents.LimitError e) {
      throw new NodeError(e.getMessage().replace("{words}", "The YAML in " + words));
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
      if (message.startsWith("Number of aliases"))
        throw new NodeError(
            "The YAML in "
                + words
                + " uses more than "
                + Documents.MAX_ALIASES
                + " aliases of lists or maps (the alias limit)"
                + at(parser.last)
                + ".");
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

  /** Copies a composed node into JSON, expanding aliases, counting nodes and depth. */
  private static final class Converter {
    final String words;
    long nodes;

    Converter(String words) {
      this.words = words;
    }

    private void count(Node n, int depth) {
      boolean collection = !(n instanceof ScalarNode);
      if (++nodes > Documents.MAX_NODES)
        throw new Documents.LimitError(
            "{words} has more than "
                + Sizes.count(Documents.MAX_NODES)
                + " nodes once its aliases are expanded (the node limit)"
                + at(n.getStartMark().orElse(null))
                + ".");
      if (collection && depth > Documents.MAX_DEPTH)
        throw new Documents.LimitError(
            "{words} is nested deeper than "
                + Documents.MAX_DEPTH
                + " levels once its aliases are expanded (the depth limit)"
                + at(n.getStartMark().orElse(null))
                + ".");
    }

    private Documents.LimitError refuse(Node n, String what) {
      return new Documents.LimitError("{words} " + what + at(n.getStartMark().orElse(null)) + ".");
    }

    JsonNode convert(Node n, int depth) {
      count(n, depth);
      Tag tag = n.getTag();
      if (n instanceof ScalarNode s) return scalar(s, tag);
      if (n instanceof SequenceNode seq) {
        if (!tag.equals(Tag.SEQ)) throw refuse(n, "uses the tag " + tag + ", which is refused");
        ArrayNode a = J.arrayNode();
        for (Node item : seq.getValue()) a.add(convert(item, depth + 1));
        return a;
      }
      if (n instanceof MappingNode map) {
        if (!tag.equals(Tag.MAP)) throw refuse(n, "uses the tag " + tag + ", which is refused");
        ObjectNode o = J.objectNode();
        for (NodeTuple t : map.getValue()) {
          Node k = t.getKeyNode();
          if (!(k instanceof ScalarNode ks))
            throw refuse(k, "has a key that is a list or a map, and a key must be text or a number");
          String key = ks.getValue();
          if (o.has(key)) throw refuse(k, "has the key '" + key + "' twice in one map");
          o.set(key, convert(t.getValueNode(), depth + 1));
        }
        return o;
      }
      throw refuse(n, "has a node that is not text, a list or a map");
    }

    private JsonNode scalar(ScalarNode s, Tag tag) {
      try {
        // ${NAME} is the engine's tag for a setting taken from the environment; nothing is looked up here
        if (tag.equals(Tag.STR) || tag.equals(Tag.ENV_TAG)) return J.stringNode(s.getValue());
        if (tag.equals(Tag.NULL)) return J.nullNode();
        if (tag.equals(Tag.BOOL)) return J.booleanNode((Boolean) new ConstructYamlCoreBool().construct(s));
        if (tag.equals(Tag.INT)) {
          Object v = new ConstructYamlCoreInt().construct(s);
          if (v instanceof BigInteger b) return J.numberNode(b);
          long l = ((Number) v).longValue();
          return l == (int) l ? J.numberNode((int) l) : J.numberNode(l);
        }
        if (tag.equals(Tag.FLOAT)) {
          double d = (Double) new ConstructYamlCoreFloat().construct(s);
          // JSON has no infinity or not-a-number: they stay text, as YAML spells them
          return Double.isFinite(d) ? J.numberNode(d) : J.stringNode(s.getValue());
        }
      } catch (RuntimeException e) {
        throw refuse(s, "has '" + shorten(s.getValue()) + "', which is not a valid " + tag.getValue());
      }
      throw refuse(s, "uses the tag " + tag + ", which is refused (only text, numbers, booleans, null, lists and maps are read)");
    }
  }
}
