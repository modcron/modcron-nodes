// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.StringReader;
import org.junit.jupiter.api.Test;

/**
 * XML and YAML parse at the smallest heap a server is supported with (128 MB), one node alone. A
 * document is counted before it is read, so the smallest elements and maps there are (the value
 * built is largest for its text) are refused in the node's own words before anything is built,
 * while records of a few fields of the same size are read. Never an exit. Each runs in a JVM of its
 * own with the heap, collector and options of the server image ({@link SmallHeapMain} checks them
 * with {@code ServerJvm.requireImageCollector()}).
 */
class DocumentsSmallHeapTest {
  static final String[] SMALL = {"xml-small-alone", "xml-small-attach-alone", "yaml-small-alone"};

  static boolean isXml(String kind) {
    return kind.startsWith("xml");
  }

  static String small(String kind, long bytes) {
    return isXml(kind) ? SmallHeapMain.xmlSmall(bytes) : SmallHeapMain.yamlSmall(bytes);
  }

  static String orders(String kind, long bytes) {
    return isXml(kind) ? SmallHeapMain.xmlOrders(bytes) : SmallHeapMain.yamlOrders(bytes);
  }

  /** What the node reserves for this document, by the same count it makes. */
  static long reserve(String kind, String doc) throws Exception {
    return Documents.reserve(
        isXml(kind)
            ? DocumentCount.xml(new StringReader(doc))
            : DocumentCount.yaml(new StringReader(doc)));
  }

  /** What the node says when the server cannot give the memory (plain ASCII: a byte a character). */
  static String words(String kind, String doc) throws Exception {
    return Documents.memoryWords(
        isXml(kind) ? "XML" : "YAML",
        kind.contains("-attach") ? "the attachment data" : "the text at payload",
        doc.length(),
        reserve(kind, doc));
  }

  /**
   * 3 MiB: orders (records of a few fields) are counted at less than half what the smallest
   * elements and maps are, and are read; the small elements are refused in the node's own words,
   * naming the document, its size and what it asked for.
   */
  @Test
  void threeMibOfRecordsIsReadAndOfSmallElementsIsRefusedInTheNodesOwnWordsAt128Mb()
      throws Exception {
    long bytes = 3L << 20;
    for (String kind : new String[] {"xml-orders-alone", "yaml-orders-alone"}) {
      String smallKind = isXml(kind) ? "xml-small-alone" : "yaml-small-alone";
      assertThat(2 * reserve(kind, orders(kind, bytes)))
          .as(kind + ": counted at less than half of the small elements")
          .isLessThan(reserve(smallKind, small(smallKind, bytes)));
      assertThat(SmallHeapTest.run(kind, bytes)).as(kind).containsExactly("read");
    }
    for (String kind : SMALL) refusedInTheNodesWords(kind, bytes);
  }

  /** 2 MiB of small elements, as text and as File Read's attachment: words, not an exit. */
  @Test
  void twoMibOfSmallElementsIsRefusedInWordsAt128Mb() throws Exception {
    for (String kind : SMALL)
      assertThat(SmallHeapTest.run(kind, 2L << 20))
          .as(kind)
          .singleElement()
          .satisfies(
              l ->
                  assertThat(l)
                      .startsWith("refused: ")
                      .contains("memory")
                      // whether the first reservation or a growth is refused, it says what asks for less
                      .contains("asks for less"));
  }

  static void refusedInTheNodesWords(String kind, long bytes) throws Exception {
    String words = words(kind, small(kind, bytes));
    assertThat(SmallHeapTest.run(kind, bytes))
        .as(kind + " " + bytes)
        .singleElement()
        .satisfies(
            l -> assertThat(l).startsWith("refused: ").contains("working memory").endsWith(words));
  }

  /** No needless refusals: half a MiB of small elements, and 1 MiB of other records, are read. */
  @Test
  void halfAMibOfSmallElementsAndOneMibOfRecordsAreReadAt128Mb() throws Exception {
    for (String kind : SMALL)
      assertThat(SmallHeapTest.run(kind, 1L << 19)).as(kind).containsExactly("read");
    for (String kind : new String[] {"xml-records-alone", "yaml-records-alone"})
      assertThat(SmallHeapTest.run(kind, 1L << 20)).as(kind).containsExactly("read");
  }
}
