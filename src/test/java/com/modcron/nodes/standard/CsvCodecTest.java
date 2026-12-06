// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The hand-written RFC 4180 reader and writer, and the counting decoder. */
class CsvCodecTest {
  static List<CsvReader.Row> read(String text, char delimiter, int quote, int limit)
      throws Exception {
    CsvReader r = new CsvReader(new StringReader(text), delimiter, quote, limit, "the test");
    List<CsvReader.Row> rows = new ArrayList<>();
    for (CsvReader.Row row; (row = r.read()) != null; ) rows.add(row);
    return rows;
  }

  static List<List<String>> fields(String text) throws Exception {
    return read(text, ',', '"', 1 << 20).stream().map(CsvReader.Row::fields).toList();
  }

  @Test
  void readsPlainRowsWithEveryLineEnd() throws Exception {
    assertThat(fields("a,b\r\nc,d\ne,f\rg,h"))
        .containsExactly(List.of("a", "b"), List.of("c", "d"), List.of("e", "f"), List.of("g", "h"));
    assertThat(fields("a,b\n")).containsExactly(List.of("a", "b"));
    assertThat(fields("")).isEmpty();
    assertThat(fields("a,,\n")).containsExactly(List.of("a", "", ""));
  }

  @Test
  void quotedFieldsHoldDelimitersDoubledQuotesAndLineEnds() throws Exception {
    var rows = read("\"a,1\",\"say \"\"hi\"\"\",\"x\r\ny\nz\rw\"\nnext,row\n", ',', '"', 1000);
    assertThat(rows.get(0).fields()).containsExactly("a,1", "say \"hi\"", "x\r\ny\nz\rw");
    assertThat(rows.get(0).quoted().cardinality()).isEqualTo(3);
    assertThat(rows.get(1).fields()).containsExactly("next", "row");
    assertThat(rows.get(1).line()).isEqualTo(5); // three line ends inside the quotes
  }

  @Test
  void blankLinesAreMarkedAndAQuotedEmptyFieldIsNot() throws Exception {
    var rows = read("a\n\n\"\"\n", ',', '"', 10);
    assertThat(rows).hasSize(3);
    assertThat(rows.get(1).blank()).isTrue();
    assertThat(rows.get(2).blank()).isFalse();
  }

  @Test
  void aByteOrderMarkIsDroppedAndAStrayQuoteIsText() throws Exception {
    assertThat(fields("\uFEFFname,size\n5\" disk,\"ab\"c\n"))
        .containsExactly(List.of("name", "size"), List.of("5\" disk", "abc"));
  }

  @Test
  void anUnclosedQuoteAtTheEndIsAnErrorInWords() {
    assertThatThrownBy(() -> fields("a,b\n1,\"open\n2,3\n"))
        .isInstanceOf(CsvReader.CsvError.class)
        .hasMessageContaining("Row 2 of the test opens a quote on line 2 that is never closed");
  }

  @Test
  void aFieldOverTheLimitNamesTheRow() {
    assertThatThrownBy(() -> read("a\n\"" + "x".repeat(50), ',', '"', 20))
        .isInstanceOf(CsvReader.CsvError.class)
        .hasMessageContaining("Row 2 of the test (from line 2)")
        .hasMessageContaining("field length limit of 20 characters")
        .hasMessageContaining("quote that is never closed");
  }

  @Test
  void withoutQuotingAQuoteIsText() throws Exception {
    assertThat(read("\"a\";b\n", ';', -1, 10).getFirst().fields()).containsExactly("\"a\"", "b");
  }

  @Test
  void writesQuotesOnlyWhenNeeded() throws Exception {
    StringBuilder sb = new StringBuilder();
    CsvWriter w = new CsvWriter(sb, ',', '"', "\r\n");
    w.row(List.of("plain", "a,b", "say \"hi\"", "two\nlines", " pad", ""), "row 1");
    w.row(List.of(""), "row 2");
    assertThat(sb.toString())
        .isEqualTo("plain,\"a,b\",\"say \"\"hi\"\"\",\"two\nlines\",\" pad\",\r\n\"\"\r\n");
  }

  @Test
  void withoutQuotingADelimiterInAFieldIsRefusedInWords() {
    CsvWriter w = new CsvWriter(new StringBuilder(), ';', -1, "\n");
    assertThatThrownBy(() -> w.row(List.of("ok", "a;b"), "row 7"))
        .isInstanceOf(CsvWriter.CsvError.class)
        .hasMessage(
            "Column 2 of row 7 contains the delimiter or a line end, which cannot be written with"
                + " Quote: none. Choose a quote character, or another delimiter.");
  }

  @Test
  void writeThenReadGivesTheSameFields() throws Exception {
    List<List<String>> rows =
        List.of(
            List.of("id", "text", "empty"),
            List.of("1", "a,\"b\"\r\nc", ""),
            List.of("2", " lead", "x"),
            List.of("3", "", ""));
    for (char d : new char[] {',', ';', '\t', '|'}) {
      StringBuilder sb = new StringBuilder();
      CsvWriter w = new CsvWriter(sb, d, '"', "\r\n");
      for (var r : rows) w.row(r, "a row");
      assertThat(read(sb.toString(), d, '"', 1000).stream().map(CsvReader.Row::fields).toList())
          .isEqualTo(rows);
    }
  }

  @Test
  void theDecoderReplacesAndCountsInvalidBytes() throws IOException {
    byte[] bytes = {'a', (byte) 0xC3, '(', 'b', (byte) 0xFF};
    var r =
        new TextDecoding.CountingReader(new ByteArrayInputStream(bytes), StandardCharsets.UTF_8);
    StringBuilder sb = new StringBuilder();
    char[] buf = new char[2];
    for (int n; (n = r.read(buf, 0, 2)) > 0; ) sb.append(buf, 0, n);
    assertThat(sb.toString()).isEqualTo("a\uFFFD(b\uFFFD");
    assertThat(r.replaced()).isEqualTo(2);
  }

  @Test
  void theDecoderReadsWindows1252AndUtf16() throws IOException {
    byte[] cp = {(byte) 0x80, ' ', (byte) 0xE9, (byte) 0xFC};
    assertThat(decode(cp, TextDecoding.WINDOWS_1252)).isEqualTo("€ éü");
    byte[] u16 = "\uFEFFhé".getBytes(StandardCharsets.UTF_16LE);
    assertThat(decode(u16, TextDecoding.UTF_16)).isEqualTo("hé");
    // a long input crosses the decoder's buffers
    String big = "äöü€".repeat(20_000);
    assertThat(decode(big.getBytes(StandardCharsets.UTF_8), null)).isEqualTo(big);
  }

  static String decode(byte[] bytes, String encoding) throws IOException {
    try (var r =
        new TextDecoding.CountingReader(
            new ByteArrayInputStream(bytes), TextDecoding.charset(encoding))) {
      StringBuilder sb = new StringBuilder();
      char[] buf = new char[4096];
      for (int n; (n = r.read(buf, 0, buf.length)) > 0; ) sb.append(buf, 0, n);
      return sb.toString();
    }
  }
}
