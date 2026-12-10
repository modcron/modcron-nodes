// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeError;
import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.xml.XMLConstants;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParser;
import javax.xml.parsers.SAXParserFactory;
import org.xml.sax.Attributes;
import org.xml.sax.InputSource;
import org.xml.sax.Locator;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;
import org.xml.sax.XMLReader;
import org.xml.sax.ext.DefaultHandler2;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Reads XML into a JSON value with the JDK's own SAX parser. A document with a DOCTYPE is refused
 * before anything of it is read, so no entity is defined and no file or address is opened. Depth
 * and the number of elements are checked as elements open, so a document is refused where it
 * passes a limit, not after it is read.
 */
final class XmlReader {
  private XmlReader() {}

  /** How elements, attributes and text become keys. */
  record Options(
      String attributePrefix, String textKey, Set<String> alwaysAsList, boolean stripNamespaces) {}

  /** Raised inside the handler to stop the parser; the message is the words for the person. */
  private static final class Refused extends SAXException {
    Refused(String message) {
      super(message);
    }
  }

  /**
   * @param words where the document came from, for error text ("the attachment orders.xml")
   */
  static JsonNode parse(
      InputSource source, Options options, String words, WorkBudget budget)
      throws NodeError {
    Handler handler = new Handler(options, budget);
    Held p = null;
    boolean clean = false;
    try {
      p = borrow();
      XMLReader r = p.parser.getXMLReader();
      r.setProperty("http://xml.org/sax/properties/lexical-handler", handler);
      r.setContentHandler(handler);
      r.setErrorHandler(handler);
      r.setEntityResolver((publicId, systemId) -> new InputSource(new StringReader("")));
      r.parse(source);
      clean = true;
    } catch (SAXParseException e) {
      throw new NodeError(
          "The XML in "
              + words
              + " is not well-formed"
              + at(e.getLineNumber(), e.getColumnNumber())
              + ": "
              + clean(e.getMessage()));
    } catch (Refused e) {
      throw new NodeError(e.getMessage().replace("{words}", words));
    } catch (Documents.LimitError e) {
      throw new NodeError(e.getMessage().replace("{words}", words));
    } catch (SAXException e) {
      throw new NodeError("The XML in " + words + " cannot be read: " + clean(e.getMessage()), e);
    } catch (IOException e) {
      throw new NodeError("The XML in " + words + " cannot be read: " + FileNodes.words(e), e);
    } catch (ParserConfigurationException e) {
      throw new NodeError("The JDK's XML parser cannot be set up safely: " + e.getMessage(), e);
    } finally {
      // only a parser that finished a document is kept; one that stopped part-way is dropped
      if (p != null && clean) giveBack(p, handler.names.size());
    }
    return handler.result;
  }

  /** Parsers kept between documents: set up once, so a message does not pay for building one. */
  private static final java.util.concurrent.ConcurrentLinkedQueue<Held> IDLE =
      new java.util.concurrent.ConcurrentLinkedQueue<>();

  /**
   * A kept parser and the names its symbol table has taken in all the documents it has read: a reset
   * does not empty the table, so it grows over the parser's whole life, and a parser that has taken
   * more than {@link #MANY_NAMES} is dropped, not kept.
   */
  private static final class Held {
    final SAXParser parser;
    int names;

    Held(SAXParser parser) {
      this.parser = parser;
    }
  }

  private static final java.util.concurrent.atomic.AtomicInteger IDLE_COUNT =
      new java.util.concurrent.atomic.AtomicInteger();

  /** The most parsers kept; more than the workers at work at once only hold memory. */
  static final int KEPT = 16;

  /**
   * A parser that has seen more distinct names than this, in all its documents together (each
   * document's count is added, so a name repeated across documents is counted again: it errs towards
   * dropping), is not kept: its symbol table, which a reset does not shrink, holds every element and
   * attribute name it has read, about 0.14 MiB for 1,000 names and over 5 MiB for 50,000, and a kept
   * parser's memory is outside any lease.
   */
  static final int MANY_NAMES = 1_000;

  /** Lets go of every kept parser: for tests. */
  static void clearKept() {
    IDLE.clear();
    IDLE_COUNT.set(0);
  }

  /** How many parsers are kept now: for tests. */
  static int kept() {
    return IDLE_COUNT.get();
  }

  /**
   * A parser with the secure settings: a kept one, reset, or a new one. What is set on the parser
   * itself is set again each time: a reset parser is only promised to be as the factory made it.
   */
  private static Held borrow() throws ParserConfigurationException, SAXException {
    Held held = IDLE.poll();
    SAXParser p;
    if (held != null) {
      IDLE_COUNT.decrementAndGet();
      p = held.parser;
      p.reset();
    } else {
      SAXParserFactory f = SAXParserFactory.newDefaultInstance(); // the JDK's, never one from a jar
      f.setNamespaceAware(false); // prefixes are kept as written
      f.setValidating(false);
      f.setXIncludeAware(false);
      f.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
      f.setFeature("http://xml.org/sax/features/external-general-entities", false);
      f.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
      f.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
      p = f.newSAXParser();
      held = new Held(p);
    }
    p.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
    p.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
    // secure processing caps the depth at 100; the depth limit of this node is the one that counts
    p.setProperty("jdk.xml.maxElementDepth", "0");
    return held;
  }

  /**
   * Keeps a parser that finished a document, unless its symbol table has taken too many names in all
   * (this document's {@code names} are added); it lets go of the document's handler first.
   */
  private static void giveBack(Held held, int names) {
    held.names += names;
    if (held.names > MANY_NAMES) return;
    try {
      held.parser.reset(); // drops the handlers, so a kept parser holds nothing of the document
    } catch (RuntimeException e) {
      return; // a parser that cannot be reset is not kept (and its result is not hidden by the failure)
    }
    if (IDLE_COUNT.incrementAndGet() > KEPT) {
      IDLE_COUNT.decrementAndGet();
      return;
    }
    IDLE.add(held);
  }

  private static String at(int line, int column) {
    return line > 0 ? " at line " + line + ", column " + column : "";
  }

  private static String clean(String message) {
    return message == null ? "unknown error" : message.replaceAll("\\s+", " ").strip();
  }

  /** One open element: what its content has been so far. */
  private static final class Frame {
    final String name;
    ObjectNode object; // made at the first attribute or child element
    final Set<String> keys = new HashSet<>(); // children's names, to tell them from attributes
    final StringBuilder text = new StringBuilder();

    Frame(String name) {
      this.name = name;
    }
  }

  private static final class Handler extends DefaultHandler2 {
    final Options o;
    final JsonNodeFactory j = JsonNodeFactory.instance;
    final List<Frame> stack = new ArrayList<>();
    Locator locator;
    long elements;
    /** The distinct element and attribute names seen, counted up to {@link #MANY_NAMES}: the parser's symbol table holds them. */
    final Set<String> names = new HashSet<>();
    JsonNode result;
    final WorkBudget budget;

    Handler(Options o, WorkBudget budget) {
      this.o = o;
      this.budget = budget;
    }

    @Override
    public void setDocumentLocator(Locator l) {
      locator = l;
    }

    private String where() {
      return locator == null ? "" : at(locator.getLineNumber(), locator.getColumnNumber());
    }

    @Override
    public void startDTD(String name, String publicId, String systemId) throws SAXException {
      throw new Refused(
          "The XML in {words} has a DOCTYPE"
              + where()
              + ". DOCTYPE declarations are refused, since they can define entities and name"
              + " files or addresses to load: remove it.");
    }

    private String local(String qName) {
      if (!o.stripNamespaces()) return qName;
      int c = qName.indexOf(':');
      return c < 0 ? qName : qName.substring(c + 1);
    }

    private void noteName(String name) {
      if (names.size() <= MANY_NAMES) names.add(name);
    }

    @Override
    public void startElement(String uri, String localName, String qName, Attributes atts)
        throws SAXException {
      if (stack.size() >= Documents.MAX_DEPTH)
        throw new Refused(
            "The XML in {words} is nested deeper than "
                + Documents.MAX_DEPTH
                + " levels (the depth limit): the element '"
                + qName
                + "' opens level "
                + (stack.size() + 1)
                + where()
                + ".");
      if (++elements > Documents.MAX_NODES)
        throw new Refused(
            "The XML in {words} has more than "
                + Sizes.count(Documents.MAX_NODES)
                + " elements (the element limit)"
                + where()
                + ".");
      // as DocumentCount counts it before the document is read: the value, and the engine's copy
      // of its objects, entries and lists (texts and names are shared with the copy)
      budget.add(
          atts.getLength() == 0
              ? DocumentCount.XML_ELEMENT
              : 2 * (DocumentCount.XML_ELEMENT + DocumentCount.XML_OBJECT)
                  + (DocumentCount.XML_ATTRIBUTE + DocumentCount.XML_ENTRY) * atts.getLength());
      noteName(qName);
      Frame f = new Frame(local(qName));
      for (int i = 0; i < atts.getLength(); i++) {
        String an = atts.getQName(i);
        noteName(an);
        if (o.stripNamespaces() && (an.equals("xmlns") || an.startsWith("xmlns:"))) continue;
        String key = o.attributePrefix() + local(an);
        if (f.object == null) f.object = j.objectNode();
        if (f.object.has(key))
          throw new Refused(
              "The element '"
                  + qName
                  + "' in {words} has two attributes that both become '"
                  + key
                  + "'"
                  + where()
                  + ": keep the namespace prefixes (leave Strip namespaces off).");
        f.object.put(key, atts.getValue(i));
      }
      stack.add(f);
    }

    @Override
    public void characters(char[] ch, int start, int length) {
      budget.add(2L * length);
      if (!stack.isEmpty()) stack.getLast().text.append(ch, start, length);
    }

    @Override
    public void endElement(String uri, String localName, String qName) throws SAXException {
      Frame f = stack.removeLast();
      JsonNode value;
      if (f.object == null) {
        value = j.stringNode(f.text.toString());
      } else {
        String t = f.text.toString();
        if (!f.keys.isEmpty()) t = t.strip(); // the indentation around child elements
        if (!t.isBlank()) {
          budget.add(DocumentCount.XML_TEXT_ENTRY + DocumentCount.XML_ENTRY); // beside the attributes
          f.object.put(o.textKey(), t);
        }
        value = f.object;
      }
      if (stack.isEmpty()) {
        ObjectNode root = j.objectNode();
        root.set(f.name, value);
        result = root;
        return;
      }
      Frame parent = stack.getLast();
      if (parent.object == null) {
        // the parent's first child makes it an object, in the value and in the copy
        budget.add(2 * DocumentCount.XML_OBJECT + DocumentCount.XML_ELEMENT);
        parent.object = j.objectNode();
      }
      String key = f.name;
      JsonNode existing = parent.object.get(key);
      if (existing == null) {
        budget.add(2 * DocumentCount.XML_ENTRY);
        if (names.size() > MANY_NAMES) budget.add(DocumentCount.XML_NEW_NAME); // names not shared
        parent.keys.add(key);
        if (o.alwaysAsList().contains(key)) {
          ArrayNode a = j.arrayNode();
          a.add(value);
          value = a;
        }
        parent.object.set(key, value);
      } else if (!parent.keys.contains(key)) {
        throw new Refused(
            "The element '"
                + f.name
                + "' in {words} would get the same key as an attribute"
                + where()
                + ": use another Attribute prefix.");
      } else if (existing.isArray()) {
        budget.add(2 * DocumentCount.LIST_ITEM);
        ((ArrayNode) existing).add(value);
      } else {
        budget.add(2 * (DocumentCount.LIST + DocumentCount.LIST_ITEM));
        ArrayNode a = j.arrayNode();
        a.add(existing);
        a.add(value);
        parent.object.set(key, a);
      }
    }
  }
}
