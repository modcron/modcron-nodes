// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;

/** CSV through the engine, with the sort of files people really have. */
class CsvTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  // ---------------------------------------------------------------- the real-world set

  /** Excel (German) "CSV UTF-8": a byte order mark, semicolons, decimal commas, CRLF. */
  static final String EXCEL_UTF8 =
      "\uFEFFKunde;Betrag;Datum\r\n"
          + "Müller GmbH;1.234,56;06.12.2026\r\n"
          + "\"Schmidt; Söhne\";99,00;01.01.2026\r\n";

  /** Excel (German) plain "CSV": Windows-1252, no byte order mark, semicolons and a euro sign. */
  static final String EXCEL_1252 = "Artikel;Preis\r\nKäse;3,50 €\r\nWürstchen;2,00 €\r\n";

  /** Google Sheets: commas, quotes only where needed, an empty last field, no final line end. */
  static final String SHEETS =
      "Name,Email,Signed up\r\n"
          + "Ada Lovelace,ada@example.com,2026-01-02\r\n"
          + "\"Doe, Jane\",jane@example.com,\r\n"
          + "Bob,bob@example.com,2026-02-03";

  /** A bank's export: quoted line ends of every kind inside a field, and doubled quotes. */
  static final String BANK =
      "Date,Description,Amount\r\n"
          + "2026-12-01,\"Transfer to \"\"Savings\"\"\",-100.00\r\n"
          + "2026-12-02,\"Card payment\r\nBakery \"\"Zum Korn\"\"\nBerlin\",-4.50\r\n";

  static final String RAGGED = "a,b,c\n1,2\n1,2,3,4\n\n5,6,7\n";

  NodeHarness parse(Map<String, ?> config) {
    return NodeHarness.of(Csv.class).config(config).start();
  }

  static Message withCsv(NodeHarness h, byte[] bytes) {
    return h.message("{}").withAttachment("data.csv", "text/csv", bytes);
  }

  static Map<String, Object> config(Object... kv) {
    return FileReadTest.config(kv);
  }

  static List<JsonNode> rows(FileReadTest.Page p) {
    return p.lines().stream().map(m -> m.payload().get("row")).toList();
  }

  static FileReadTest.Page page(NodeHarness h, Message in) {
    return FileReadTest.page(h, in);
  }

  @Test
  void excelUtf8WithAByteOrderMarkAndSemicolons() {
    try (var h = parse(config("delimiter", ";"))) {
      var p = page(h, withCsv(h, EXCEL_UTF8.getBytes(StandardCharsets.UTF_8)));
      assertThat(rows(p).toString())
          .isEqualTo(
              "[{\"Kunde\":\"Müller GmbH\",\"Betrag\":\"1.234,56\",\"Datum\":\"06.12.2026\"},"
                  + " {\"Kunde\":\"Schmidt; Söhne\",\"Betrag\":\"99,00\",\"Datum\":\"01.01.2026\"}]");
      assertThat(p.output()).isEqualTo("done");
      assertThat(p.page().payload().get("rows").asLong()).isEqualTo(2);
      assertThat(p.page().attachments()).as("the done message drops the CSV").isEmpty();
      assertThat(p.lines().getFirst().attachments()).as("so does each row").isEmpty();
    }
  }

  @Test
  void excelWindows1252() {
    try (var h = parse(config("delimiter", ";", "encoding", "Windows-1252"))) {
      var p = page(h, withCsv(h, EXCEL_1252.getBytes(Charset.forName("windows-1252"))));
      assertThat(rows(p).toString())
          .isEqualTo("[{\"Artikel\":\"Käse\",\"Preis\":\"3,50 €\"}, {\"Artikel\":\"Würstchen\",\"Preis\":\"2,00 €\"}]");
      assertThat(p.page().payload().get("replaced").asLong()).isZero();
    }
    // read as UTF-8 by mistake: the bad bytes are replaced and counted, not a failure
    try (var h = parse(config("delimiter", ";"))) {
      var p = page(h, withCsv(h, EXCEL_1252.getBytes(Charset.forName("windows-1252"))));
      assertThat(p.page().payload().get("replaced").asLong()).isEqualTo(4);
    }
  }

  @Test
  void googleSheetsExport() {
    try (var h = parse(config())) {
      var p = page(h, withCsv(h, SHEETS.getBytes(StandardCharsets.UTF_8)));
      assertThat(rows(p)).hasSize(3);
      assertThat(rows(p).get(1).toString())
          .isEqualTo("{\"Name\":\"Doe, Jane\",\"Email\":\"jane@example.com\",\"Signed up\":\"\"}");
      assertThat(rows(p).get(2).get("Signed up").asString()).isEqualTo("2026-02-03");
      assertThat(p.lines().get(2).payload().get("number").asLong()).isEqualTo(3);
      assertThat(p.lines().get(2).payload().get("line").asLong()).isEqualTo(4);
    }
  }

  @Test
  void aBankExportWithQuotedLineEndsAndDoubledQuotes() {
    try (var h = parse(config("types", "numbers-and-booleans"))) {
      var p = page(h, withCsv(h, BANK.getBytes(StandardCharsets.UTF_8)));
      assertThat(rows(p).get(0).get("Description").asString()).isEqualTo("Transfer to \"Savings\"");
      assertThat(rows(p).get(1).get("Description").asString())
          .isEqualTo("Card payment\r\nBakery \"Zum Korn\"\nBerlin");
      assertThat(rows(p).get(1).get("Amount").isNumber()).isTrue();
      assertThat(rows(p).get(1).get("Amount").asDouble()).isEqualTo(-4.5);
      assertThat(rows(p).get(0).get("Date").asString()).isEqualTo("2026-12-01");
    }
  }

  @Test
  void raggedRowsAreKeptAndCountedOrAnError() {
    try (var h = parse(config())) {
      var p = page(h, withCsv(h, RAGGED.getBytes(StandardCharsets.UTF_8)));
      assertThat(rows(p).toString())
          .isEqualTo(
              "[{\"a\":\"1\",\"b\":\"2\",\"c\":null}, {\"a\":\"1\",\"b\":\"2\",\"c\":\"3\",\"_extra\":[\"4\"]},"
                  + " {\"a\":\"5\",\"b\":\"6\",\"c\":\"7\"}]");
      assertThat(p.page().payload().get("ragged").asLong()).isEqualTo(2);
      assertThat(p.page().payload().get("skipped").asLong()).isEqualTo(1);
    }
    try (var h = parse(config("raggedRows", "error"))) {
      h.send(withCsv(h, RAGGED.getBytes(StandardCharsets.UTF_8)));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "Row 1 of the attachment data.csv (line 2) has 2 fields, not the 3 of the header:"
                  + " fix the file, or choose Ragged rows: keep.");
      h.expectNothing(java.time.Duration.ofMillis(100));
    }
  }

  @Test
  void anUnclosedQuoteAtTheEndIsAnErrorAndNothingIsSent() {
    try (var h = parse(config())) {
      h.send(withCsv(h, "a,b\n1,2\n3,\"open\n4,5\n".getBytes(StandardCharsets.UTF_8)));
      assertThat(h.nextError().error().what())
          .startsWith(
              "Row 3 of the attachment data.csv opens a quote on line 3 that is never closed: the"
                  + " file ends inside it.");
      assertThat(h.received("out")).isEmpty();
    }
  }

  @Test
  void anEmptyFileAndAHeaderOnlyFileAreDoneWithNoRows() {
    for (String text : List.of("", "a,b\r\n")) {
      try (var h = parse(config())) {
        var p = page(h, withCsv(h, text.getBytes(StandardCharsets.UTF_8)));
        assertThat(p.lines()).as(text).isEmpty();
        assertThat(p.output()).isEqualTo("done");
        assertThat(p.page().payload().get("rows").asLong()).isZero();
      }
    }
  }

  @Test
  void headerOffGivesArraysOrTheColumnsNamed() {
    byte[] b = "1,x\n2,y\n".getBytes(StandardCharsets.UTF_8);
    try (var h = parse(config("header", false))) {
      assertThat(rows(page(h, withCsv(h, b))).toString()).isEqualTo("[[\"1\",\"x\"], [\"2\",\"y\"]]");
    }
    try (var h = parse(config("header", false, "columns", List.of("id", "name")))) {
      assertThat(rows(page(h, withCsv(h, b))).getFirst().toString())
          .isEqualTo("{\"id\":\"1\",\"name\":\"x\"}");
    }
  }

  @Test
  void numbersAndBooleansOnlyWhereUnquotedAndLeadingZerosStayText() {
    String csv = "a,b,c,d,e,f,g\n42,-3.5,true,007,\"42\",1e3,0\n";
    try (var h = parse(config("types", "numbers-and-booleans"))) {
      JsonNode r = rows(page(h, withCsv(h, csv.getBytes(StandardCharsets.UTF_8)))).getFirst();
      assertThat(r.toString())
          .isEqualTo("{\"a\":42,\"b\":-3.5,\"c\":true,\"d\":\"007\",\"e\":\"42\",\"f\":1000.0,\"g\":0}");
    }
  }

  @Test
  void allRowsInOneMessageAndMoreThanTheLimitInWords() {
    try (var h = parse(config("emit", "all-rows"))) {
      h.send(withCsv(h, SHEETS.getBytes(StandardCharsets.UTF_8)));
      assertThat(h.next("out").payload().size()).isEqualTo(3);
      assertThat(h.next("done").payload().get("rows").asLong()).isEqualTo(3);
    }
    try (var h = parse(config("emit", "all-rows", "limit", 2))) {
      h.send(withCsv(h, SHEETS.getBytes(StandardCharsets.UTF_8)));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The CSV in the attachment data.csv has more than 2 rows: emit one message per row,"
                  + " or raise the limit (at most 100,000).");
    }
  }

  @Test
  void aFieldOverTheLimitNamesTheRow() {
    try (var h = parse(config("fieldLimit", 10))) {
      h.send(withCsv(h, "a\nshort\n\"long long long\"\n".getBytes(StandardCharsets.UTF_8)));
      assertThat(h.nextError().error().what())
          .startsWith(
              "Row 3 of the attachment data.csv (from line 3) has a field longer than this node's"
                  + " field length limit of 10 characters");
    }
  }

  @Test
  void textFromThePayloadToo() {
    try (var h = parse(config("inputFrom", "payload-text", "textPath", "payload.csv"))) {
      h.send("{\"csv\": \"x,y\\n1,2\\n\"}");
      assertThat(h.next("out").payload().get("row").toString()).isEqualTo("{\"x\":\"1\",\"y\":\"2\"}");
    }
    try (var h = parse(config())) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .startsWith("The message has no attachment to read as CSV: Input from is attachment.");
    }
  }

  /**
   * Pages go on from where the last one stopped (a character offset), not by parsing from the
   * start again: quoted line ends, blank lines and a header across page ends give the same rows as
   * reading all at once.
   */
  @Test
  void pagesResumeAtTheirOffsetAndGiveTheSameRowsAsOneReading() {
    String csv =
        "\uFEFF\nid,text\r\n1,\"a\r\nb\"\r\n\r\n2,plain\n3,\"x,\"\"y\"\"\"\n\n4,\"\n\"\n5,last";
    byte[] bytes = csv.getBytes(StandardCharsets.UTF_8);
    List<JsonNode> all;
    try (var h = parse(config("emit", "all-rows"))) {
      h.send(withCsv(h, bytes));
      all = new ArrayList<>();
      h.next("out").payload().forEach(all::add);
    }
    assertThat(all).hasSize(5);
    try (var h = parse(config("limit", 2))) {
      List<JsonNode> paged = new ArrayList<>();
      // a flow that reads pages from a given start names where the first starts: payload.next is 1
      var p = page(h, withCsv(h, bytes).withPayload(JSON.valueToTree(Map.of("next", 1))));
      int pages = 1;
      while (!p.page().payload().get("done").asBoolean()) {
        paged.addAll(rows(p));
        assertThat(p.page().payload().get("next").get("offset").asLong()).isPositive();
        // a flow reading pages from a given start feeds the next place in itself, with the CSV again
        p = page(h, withCsv(h, bytes).withPayload(p.page().payload()));
        pages++;
      }
      paged.addAll(rows(p));
      assertThat(pages).isEqualTo(3);
      assertThat(paged).isEqualTo(all);
      assertThat(p.page().payload().get("total").asLong()).isEqualTo(5);
      assertThat(p.lines().getFirst().payload().get("number").asLong()).isEqualTo(5);
    }
  }

  @Test
  void anotherAttachmentInTheMoreMessageIsAnErrorInWords() {
    try (var h = parse(config("limit", 1))) {
      var p = page(h, withCsv(h, SHEETS.getBytes(StandardCharsets.UTF_8)).withPayload(JSON.valueToTree(Map.of("next", 1))));
      Message changed =
          withCsv(h, new byte[0]).withPayload(p.page().payload()).withoutAttachment("data.csv")
              .withAttachment("data.csv", "text/csv", BANK.getBytes(StandardCharsets.UTF_8));
      h.send(changed);
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The CSV in the attachment data.csv is not the one the last page read, so its next"
                  + " page cannot be found: read it again from the first row (From empty).");
    }
  }

  // ---------------------------------------------------------------- write and round trips

  @Test
  void writesQuotesOnlyWhereNeededWithAHeaderFromTheFirstRow() {
    try (var h = NodeHarness.of(Csv.class).config(config("direction", "write")).start()) {
      h.send("[{\"name\":\"Doe, Jane\",\"n\":1,\"ok\":true,\"note\":null},{\"name\":\"Bob\",\"n\":2}]");
      assertThat(h.next("out").payload().asString())
          .isEqualTo("name,n,ok,note\r\n\"Doe, Jane\",1,true,\r\nBob,2,,\r\n");
    }
  }

  @Test
  void appendRowsAcrossMessagesWritesTheHeaderOnce() {
    try (var h =
        NodeHarness.of(Csv.class)
            .config(config("direction", "write", "appendRows", true, "lineEnd", "LF"))
            .start()) {
      h.send("{\"a\":1,\"b\":2}");
      assertThat(h.next("out").payload().asString()).isEqualTo("a,b\n1,2\n");
      h.send("{\"b\":4,\"a\":3}");
      assertThat(h.next("out").payload().asString()).isEqualTo("3,4\n");
    }
  }

  @Test
  void writesAnAttachmentInTheEncodingChosen() {
    try (var h =
        NodeHarness.of(Csv.class)
            .config(
                config(
                    "direction", "write", "outputTo", "attachment", "delimiter", ";",
                    "encoding", "Windows-1252"))
            .start()) {
      h.send("[{\"Artikel\":\"Käse\",\"Preis\":\"3,50 €\"}]");
      Message m = h.next("out");
      assertThat(m.payload().get("rows").asLong()).isEqualTo(1);
      assertThat(m.attachments().get("data.csv").copyBytes())
          .isEqualTo("Artikel;Preis\r\nKäse;3,50 €\r\n".getBytes(Charset.forName("windows-1252")));
    }
  }

  /**
   * Every sample read, written and read again gives the same rows (a ragged row's missing field,
   * null, comes back as an empty one).
   */
  @Test
  void parseWriteParseRoundTrips() {
    record Sample(String text, String delimiter) {}
    for (Sample s :
        List.of(
            new Sample(EXCEL_UTF8, ";"),
            new Sample(SHEETS, ","),
            new Sample(BANK, ","),
            new Sample(RAGGED, ","),
            new Sample("x\ty\n\" a \"\t\"\"\"q\"\"\"\n", "tab"))) {
      List<JsonNode> first;
      try (var h = parse(config("delimiter", s.delimiter(), "emit", "all-rows"))) {
        h.send(withCsv(h, s.text().getBytes(StandardCharsets.UTF_8)));
        first = new ArrayList<>();
        h.next("out").payload().forEach(first::add);
      }
      String written;
      try (var h =
          NodeHarness.of(Csv.class).config(config("direction", "write", "delimiter", s.delimiter())).start()) {
        ArrayNode a = JSON.createArrayNode();
        first.forEach(a::add);
        h.send(a, java.util.Set.of(), null);
        written = h.next("out").payload().asString();
      }
      try (var h = parse(config("delimiter", s.delimiter(), "emit", "all-rows"))) {
        h.send(withCsv(h, written.getBytes(StandardCharsets.UTF_8)));
        List<JsonNode> again = new ArrayList<>();
        h.next("out").payload().forEach(again::add);
        // a missing field of a ragged row (null) is written empty, so it reads back as ""
        assertThat(again.toString()).as(s.text()).isEqualTo(first.toString().replace("null", "\"\""));
      }
    }
  }

  // ---------------------------------------------------------------- with File Read

  @Test
  void fileReadThenCsvAtTheirDefaults(@TempDir Path area) throws Exception {
    Files.writeString(area.resolve("in.csv"), SHEETS);
    Message read;
    try (var h =
        NodeHarness.of(FileRead.class)
            .fileArea("files", area)
            .config(config("file", "files:in.csv"))
            .start()) {
      h.send("{}");
      read = h.next("out");
    }
    try (var h = NodeHarness.of(Csv.class).start()) {
      var p = page(h, read);
      assertThat(rows(p)).hasSize(3);
      assertThat(rows(p).getFirst().get("Name").asString()).isEqualTo("Ada Lovelace");
    }
  }

  static byte[] numbered(int rows) {
    StringBuilder sb = new StringBuilder("id,name\n");
    for (int i = 1; i <= rows; i++) sb.append(i).append(",n").append(i).append('\n');
    return sb.toString().getBytes(StandardCharsets.UTF_8);
  }

  @Test
  void aCsvAtTheLimitIsReadWholeEachRowOnce() {
    try (var h = parse(config("limit", 50))) {
      var p = page(h, withCsv(h, numbered(50)));
      assertThat(p.lines()).hasSize(50);
      assertThat(p.lines().stream().map(m -> m.payload().get("number").asInt()).toList())
          .isEqualTo(java.util.stream.IntStream.rangeClosed(1, 50).boxed().toList());
      assertThat(p.page().payload().get("done").asBoolean()).isTrue();
      assertThat(p.page().payload().get("total").asLong()).isEqualTo(50);
    }
  }

  @Test
  void aCsvOneRowOverTheLimitIsRefusedInWordsAndNothingIsSent() {
    try (var h = parse(config("limit", 50))) {
      h.send(withCsv(h, numbered(51)));
      assertThat(h.nextError().error().what())
          .startsWith(
              "The CSV in the attachment data.csv has more than one page of rows: this node reads up to"
                  + " its Limit of 50 rows, and the CSV has about 5")
          .contains("Raise Limit (at most 100,000; a page is also cut at about 4.0 MB as the inboxes count it)")
          .endsWith("or split the file. Nothing was sent.");
      assertThat(h.poll("out", java.time.Duration.ofMillis(100))).isNull();
      assertThat(h.poll("done", java.time.Duration.ofMillis(100))).isNull();
    }
  }

  @Test
  void aCsvWithMoreRowsThanTheCostOfAPageAllowsIsRefusedToo() {
    StringBuilder sb = new StringBuilder("a,b,c,d,e,f,g,h\n");
    String cell = "x".repeat(40);
    for (int i = 0; i < 6_000; i++) sb.append(String.join(",", java.util.Collections.nCopies(8, cell))).append('\n');
    try (var h = parse(config("limit", 100_000))) {
      h.send(withCsv(h, sb.toString().getBytes(StandardCharsets.UTF_8)));
      assertThat(h.nextError().error().what())
          .contains("has more rows than this node reads at once: a page is at most about 4.0 MB as the inboxes count it, which is about")
          .contains("rows of this file (it has about 6")
          .endsWith("and this build cannot raise that. Split the file. Nothing was sent.");
    }
  }

  @Test
  void aPageFromAGivenStartSaysWhereTheNextStartsAndIsNeverRefused() {
    try (var h = parse(config("limit", 20))) {
      var p = page(h, withCsv(h, numbered(50)).withPayload(JSON.valueToTree(Map.of("next", 1))));
      assertThat(p.lines()).hasSize(20);
      assertThat(p.page().payload().get("done").asBoolean()).isFalse();
      assertThat(p.page().payload().get("next").get("from").asLong()).isEqualTo(21);
    }
  }

  static CsvReader.Row row(String... fields) {
    return new CsvReader.Row(List.of(fields), new java.util.BitSet(), 2, false);
  }

  /** An all-rows row costs its object for the node and each engine copy, and its texts once. */
  @Test
  void anAllRowsRowCostsItsObjectInEveryCopyAndItsTextsOnceAtTheirWidth() {
    long latin1 = Csv.listRowBytes(row("abcdefgh", "x"), 2);
    long wide = Csv.listRowBytes(row("abcdefg\u20ac", "x"), 2);
    assertThat(wide - latin1).isEqualTo(8); // eight characters at two bytes, not one
    long one = Csv.listRowBytes(row("a"), 1);
    long two = Csv.listRowBytes(row("a", "a"), 2);
    assertThat(two - one).isEqualTo(Json.COPIES * 32 + 56 + 8); // an entry a copy, a text once
    // the 13th column doubles the map's table, in every copy
    long twelve =
        Csv.listRowBytes(row(java.util.Collections.nCopies(12, "a").toArray(String[]::new)), 12);
    long thirteen =
        Csv.listRowBytes(row(java.util.Collections.nCopies(13, "a").toArray(String[]::new)), 13);
    assertThat(thirteen - twelve).isGreaterThan(Json.COPIES * (32 + 4L * 16));
    // fields beyond the header's columns go in a list of their own
    assertThat(Csv.listRowBytes(row("a", "a"), 1)).isGreaterThan(two);
  }
}
