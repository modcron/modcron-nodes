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
    try {
      SAXParserFactory f = SAXParserFactory.newDefaultInstance(); // the JDK's, never one from a jar
      f.setNamespaceAware(false); // prefixes are kept as written
      f.setValidating(false);
      f.setXIncludeAware(false);
      f.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
      f.setFeature("http://xml.org/sax/features/external-general-entities", false);
      f.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
      f.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
      SAXParser p = f.newSAXParser();
      p.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
      p.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
      // secure processing caps the depth at 100; the depth limit of this node is the one that counts
      p.setProperty("jdk.xml.maxElementDepth", "0");
      XMLReader r = p.getXMLReader();
      r.setProperty("http://xml.org/sax/properties/lexical-handler", handler);
      r.setContentHandler(handler);
      r.setErrorHandler(handler);
      r.setEntityResolver((publicId, systemId) -> new InputSource(new StringReader("")));
      r.parse(source);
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
    }
    return handler.result;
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
      budget.add(200 + 120L * atts.getLength());
      Frame f = new Frame(local(qName));
      for (int i = 0; i < atts.getLength(); i++) {
        String an = atts.getQName(i);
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
        if (!t.isBlank()) f.object.put(o.textKey(), t);
        value = f.object;
      }
      if (stack.isEmpty()) {
        ObjectNode root = j.objectNode();
        root.set(f.name, value);
        result = root;
        return;
      }
      Frame parent = stack.getLast();
      if (parent.object == null) parent.object = j.objectNode();
      String key = f.name;
      JsonNode existing = parent.object.get(key);
      if (existing == null) {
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
        ((ArrayNode) existing).add(value);
      } else {
        ArrayNode a = j.arrayNode();
        a.add(existing);
        a.add(value);
        parent.object.set(key, a);
      }
    }
  }
}
