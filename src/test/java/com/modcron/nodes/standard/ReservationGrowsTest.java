// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.Overloaded;
import java.io.StringReader;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.xml.sax.InputSource;
import tools.jackson.databind.JsonNode;

/**
 * Documents the count made before reading falls short of: the reservation grows while the value is
 * built, and a server that has no more room refuses in its own words.
 */
class ReservationGrowsTest {
  private static final XmlReader.Options PLAIN =
      new XmlReader.Options("@", "#text", Set.of(), false);

  /** A reservation that remembers what it was asked to grow by, and may refuse. */
  static final class Lease implements MemoryLease {
    final long first;
    long held;
    final boolean refuseGrowth;

    Lease(long bytes, boolean refuseGrowth) {
      this.first = bytes;
      this.held = bytes;
      this.refuseGrowth = refuseGrowth;
    }

    @Override
    public long bytes() {
      return held;
    }

    @Override
    public void grow(long more) {
      if (refuseGrowth) throw new Overloaded("no room for " + more + " more bytes");
      held += more;
    }

    @Override
    public Attachment attachment(String name, String contentType, byte[] bytes) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void close() {}
  }

  static Lease counted(long count, boolean refuseGrowth) {
    return new Lease(Documents.reserve(count), refuseGrowth);
  }

  static JsonNode xml(String doc, Lease lease) throws Exception {
    return XmlReader.parse(
        new InputSource(new StringReader(doc)), PLAIN, "the test", new WorkBudget(lease));
  }

  static List<JsonNode> yaml(String doc, Lease lease) throws Exception {
    return YamlReader.read(() -> new StringReader(doc), false, "the test", new WorkBudget(lease));
  }

  /** Thousands of distinct element names: each name is a string of its own, not shared. */
  static String distinctNames() {
    StringBuilder s = new StringBuilder("<r>");
    for (int i = 0; i < 60_000; i++) s.append("<n").append(i).append(">x</n").append(i).append('>');
    return s.append("</r>").toString();
  }

  /** Text beyond Latin-1: two bytes a character where the count reckons one. */
  static String wideText() {
    return "<r>" + "漢字 ".repeat(1 << 20) + "</r>";
  }

  /** One map, then the same map by alias many times: the value holds it each time. */
  static String aliases() {
    StringBuilder s = new StringBuilder("a: &m\n");
    for (int i = 0; i < 5_000; i++) s.append("  k").append(i).append(": v\n");
    for (int i = 0; i < 40; i++) s.append("b").append(i).append(": *m\n");
    return s.toString();
  }

  @Test
  void xmlOfThousandsOfDistinctNamesGrowsTheReservationWhileReading() throws Exception {
    String doc = distinctNames();
    Lease lease = counted(DocumentCount.xml(new StringReader(doc)), false);
    assertThat(xml(doc, lease).get("r").size()).isEqualTo(60_000);
    assertThat(lease.held).as("reserved after reading").isGreaterThan(lease.first);
  }

  @Test
  void xmlTextBeyondLatin1GrowsTheReservationWhileReading() throws Exception {
    String doc = wideText();
    Lease lease = counted(DocumentCount.xml(new StringReader(doc)), false);
    assertThat(xml(doc, lease).get("r").asString()).startsWith("漢字 漢字").hasSizeGreaterThan(3 << 19);
    assertThat(lease.held).as("reserved after reading").isGreaterThan(lease.first);
  }

  @Test
  void yamlAliasesExpandedGrowTheReservationWhileReading() throws Exception {
    String doc = aliases();
    Lease lease = counted(DocumentCount.yaml(new StringReader(doc)), false);
    JsonNode value = yaml(doc, lease).getFirst();
    assertThat(value.get("b39").size()).isEqualTo(5_000);
    assertThat(lease.held).as("reserved after reading").isGreaterThan(lease.first);
  }

  @Test
  void aBudgetWithAHintEndsARefusedGrowthWithIt() {
    String hint = "A smaller document asks for less.";
    for (String doc : List.of(distinctNames(), wideText()))
      assertThatThrownBy(
              () ->
                  XmlReader.parse(
                      new InputSource(new StringReader(doc)),
                      PLAIN,
                      "the test",
                      new WorkBudget(counted(DocumentCount.xml(new StringReader(doc)), true), hint)))
          .isInstanceOf(Overloaded.class)
          .hasMessageStartingWith("no room for ")
          .hasMessageEndingWith(hint);
    String doc = aliases();
    assertThatThrownBy(
            () ->
                YamlReader.read(
                    () -> new StringReader(doc),
                    false,
                    "the test",
                    new WorkBudget(counted(DocumentCount.yaml(new StringReader(doc)), true), hint)))
        .isInstanceOf(Overloaded.class)
        .hasMessageEndingWith(hint);
  }

  @Test
  void aServerWithNoMoreRoomRefusesInItsOwnWordsPartWay() {
    for (String doc : List.of(distinctNames(), wideText()))
      assertThatThrownBy(
              () -> xml(doc, counted(DocumentCount.xml(new StringReader(doc)), true)))
          .isInstanceOf(Overloaded.class)
          .hasMessageStartingWith("no room for ");
    String doc = aliases();
    assertThatThrownBy(() -> yaml(doc, counted(DocumentCount.yaml(new StringReader(doc)), true)))
        .isInstanceOf(Overloaded.class)
        .hasMessageStartingWith("no room for ");
  }
}
