// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.xml.sax.InputSource;
import tools.jackson.databind.JsonNode;

/**
 * The parser is set up once and kept for the next document: what is set on it stays secure and
 * correct after it is reset and used again, a parser that stopped part-way is not kept, and
 * parsers used at once by many threads give each document its own answer.
 */
class XmlReaderReuseTest {
  static final XmlReader.Options PLAIN = new XmlReader.Options("@", "#text", Set.of(), false);

  static JsonNode parse(String xml) throws NodeError {
    return XmlReader.parse(
        new InputSource(new StringReader(xml)), PLAIN, "the test", new WorkBudget(NodeMemory.UNCOUNTED.reserve(1)));
  }

  static String refusal(String xml) {
    try {
      parse(xml);
      return "ACCEPTED";
    } catch (NodeError e) {
      return e.getMessage();
    }
  }

  static String nested(int depth) {
    return "<a>".repeat(depth) + "</a>".repeat(depth);
  }

  @Test
  void aKeptParserGivesTheSameAnswersAndKeepsTheDepthLimitOfTheNode() throws Exception {
    String firstDeep = refusal(nested(Documents.MAX_DEPTH + 1)); // valid content past a limit
    assertThat(firstDeep).contains("nested deeper than");
    for (int i = 0; i < 40; i++) { // the same answers every time, on kept parsers
      assertThat(parse("<r><x a=\"1\">t</x></r>").toString())
          .isEqualTo("{\"r\":{\"x\":{\"@a\":\"1\",\"#text\":\"t\"}}}");
      assertThat(refusal(nested(Documents.MAX_DEPTH + 1))).isEqualTo(firstDeep);
      assertThat(refusal(nested(Documents.MAX_DEPTH))).isEqualTo("ACCEPTED"); // past the JDK's own cap of 100
    }
    parse("<a/>"); // a parser that finished a document is kept (those that stopped part-way are not)
    assertThat(XmlReader.kept()).as("parsers are kept, within the limit").isBetween(1, XmlReader.KEPT);
  }

  /** The DOCTYPE refusal is a setting of the parser the node makes: a reused parser must still refuse it. */
  @Test
  void aDocumentWithADoctypeIsRefusedAlsoByAReusedParser() throws Exception {
    String plain = "<!DOCTYPE a><a/>";
    String declared = "<!DOCTYPE a [<!ENTITY e \"x\">]><a>&e;</a>";
    String firstPlain = refusal(plain);
    String firstDeclared = refusal(declared);
    assertThat(firstPlain).contains("has a DOCTYPE");
    assertThat(firstDeclared).contains("has a DOCTYPE");
    for (int i = 0; i < 40; i++) { // a good document between them, so a kept parser is the one that refuses
      assertThat(parse("<r><x>t</x></r>").toString()).isEqualTo("{\"r\":{\"x\":\"t\"}}");
      assertThat(refusal(plain)).isEqualTo(firstPlain);
      assertThat(refusal(declared)).isEqualTo(firstDeclared);
    }
    parse("<a/>");
    assertThat(XmlReader.kept()).as("the parsers are being reused").isGreaterThan(0);
  }

  @Test
  void aParserThatStoppedPartWayIsNotKept() throws Exception {
    parse("<a/>");
    int before = XmlReader.kept();
    for (int i = 0; i < 5; i++) {
      refusal(nested(Documents.MAX_DEPTH + 1)); // refused inside the handler, past a limit
    }
    assertThat(XmlReader.kept()).as("none of those parsers went back").isLessThanOrEqualTo(before);
    parse("<a/>");
    assertThat(XmlReader.kept()).isGreaterThan(0);
  }

  @Test
  void parsersUsedAtOnceByManyThreadsGiveEachDocumentItsOwnAnswer() throws Exception {
    try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
      List<Future<String>> all = new ArrayList<>();
      for (int t = 0; t < 8; t++) {
        final int n = t;
        all.add(
            pool.submit(
                () -> {
                  for (int i = 0; i < 300; i++) {
                    String got = parse("<r><v>" + n + "-" + i + "</v></r>").toString();
                    if (!got.equals("{\"r\":{\"v\":\"" + n + "-" + i + "\"}}")) return "thread " + n + " round " + i + " got " + got;
                    if (!refusal(nested(Documents.MAX_DEPTH + 1)).contains("nested deeper than")) return "a limit was not applied";
                  }
                  return "ok";
                }));
      }
      for (Future<String> f : all) assertThat(f.get()).isEqualTo("ok");
    }
    assertThat(XmlReader.kept()).isLessThanOrEqualTo(XmlReader.KEPT);
  }

  @Test
  void aKeptParserHoldsNothingOfTheLastDocument() throws Exception {
    // the handler (and with it the result and the budget) is dropped when the parser goes back
    java.lang.ref.WeakReference<Object> ref = new java.lang.ref.WeakReference<>(parse("<a>" + "x".repeat(1_000_000) + "</a>"));
    for (int i = 0; i < 50 && ref.get() != null; i++) {
      System.gc();
      Thread.sleep(20);
    }
    assertThat(ref.get()).as("the document's result is not kept alive by a kept parser").isNull();
  }

  /** A document with many distinct names fills the parser's symbol table, which a reset does not empty: such a parser is not kept. */
  @Test
  void aParserThatReadAManyNamedDocumentIsNotKept() throws Exception {
    parse("<a/>"); // one parser is kept
    int before = XmlReader.kept();
    assertThat(before).isGreaterThan(0);
    StringBuilder many = new StringBuilder("<r>");
    for (int i = 0; i < XmlReader.MANY_NAMES + 50; i++) many.append("<n").append(i).append(" a").append(i).append("=\"1\"/>");
    many.append("</r>");
    assertThat(refusal(many.toString())).isEqualTo("ACCEPTED"); // it took a kept parser out and did not give it back
    assertThat(XmlReader.kept()).as("the parser that read many names was dropped").isEqualTo(before - 1);
    // the vocabulary of an ordinary document is far below the line: its parser goes back
    StringBuilder few = new StringBuilder("<r>");
    for (int i = 0; i < 200; i++) few.append("<n").append(i % 50).append("/>");
    few.append("</r>");
    assertThat(refusal(few.toString())).isEqualTo("ACCEPTED");
    assertThat(XmlReader.kept()).isEqualTo(before);
  }

  static String names(String prefix, int count) {
    StringBuilder b = new StringBuilder("<r>");
    for (int i = 0; i < count; i++) b.append('<').append(prefix).append(i).append("/>");
    return b.append("</r>").toString();
  }

  /** The symbol table adds up over a parser's whole life, so the count of names is the parser's, not the document's. */
  @Test
  void aParserThatHasReadManyNamesInAllItsDocumentsIsNotKept() throws Exception {
    XmlReader.clearKept();
    assertThat(refusal(names("a", 600))).isEqualTo("ACCEPTED"); // 600 names: under the line, kept
    assertThat(XmlReader.kept()).isEqualTo(1);
    assertThat(refusal(names("b", 600))).isEqualTo("ACCEPTED"); // 600 other names on the same parser: 1,200 in all
    assertThat(XmlReader.kept()).as("the parser's table is past the line: dropped").isEqualTo(0);
    // many small documents with the same few names never add up past the line
    for (int i = 0; i < 20; i++) parse(names("same", 40)); // 800 counted in all, 40 names in the table
    assertThat(XmlReader.kept()).isEqualTo(1);
    for (int i = 0; i < 5; i++) parse(names("same", 40)); // 1,000 counted in all
    assertThat(XmlReader.kept()).as("repeats are counted again: it errs towards dropping").isLessThanOrEqualTo(1);
    parse("<a/>");
    assertThat(XmlReader.kept()).isEqualTo(1);
  }
}
