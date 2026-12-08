// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.node.Message;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CSV's line-in-row-out behind File Read (stream) → Stream Buffer: a CSV file of any size, a row per line. */
class CsvLineTest {
  @TempDir Path area;
  StreamFlows f;

  @AfterEach
  void stop() {
    if (f != null) f.close();
  }

  StreamFlows flow(Map<String, Object> csv) {
    Map<String, Object> c = new HashMap<>(Map.of("emit", "line-in-row-out"));
    c.putAll(csv);
    return new StreamFlows(area, null)
        .node("read", "file-read", Map.of("file", "files:{{payload.from}}", "readAs", "stream"))
        .node("buffer", "stream-buffer", Map.of())
        .node("csv", "csv", c)
        .sink("out")
        .sink("error")
        .wire("start", "out", "read")
        .pipe("read", "stream", "buffer", "in")
        .wire("buffer", "out", "csv")
        .wire("csv", "out", "out")
        .wire("csv", "error", "error")
        .wire("buffer", "error", "error")
        .wire("read", "error", "error");
  }

  static List<String> rows() {
    return StreamFlows.all("out").stream().map(m -> m.payload().get("row").toString()).toList();
  }

  @Test
  void eachLineBecomesARowNamedByTheHeaderLine() throws Exception {
    Files.writeString(area.resolve("in.csv"), "id,name,amount\r\n1,\"Ann, Jr\",3.5\r\n\r\n2,Bob,007\r\n");
    f = flow(Map.of("types", "numbers-and-booleans"));
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20));
    Thread.sleep(200);
    assertThat(rows())
        .containsExactly(
            "{\"id\":1,\"name\":\"Ann, Jr\",\"amount\":3.5}", "{\"id\":2,\"name\":\"Bob\",\"amount\":\"007\"}");
    Message second = StreamFlows.all("out").get(1);
    assertThat(second.payload().get("number").asLong()).isEqualTo(3);
    assertThat(second.payload().get("line").asLong()).isEqualTo(4);
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void twoFilesAtOnceEachKeepTheirOwnHeader() throws Exception {
    StringBuilder a = new StringBuilder("x,y\n");
    StringBuilder b = new StringBuilder("p,q,r\n");
    for (int i = 0; i < 2_000; i++) {
      a.append(i).append(',').append(i).append('\n');
      b.append(i).append(",b,b\n");
    }
    Files.writeString(area.resolve("a.csv"), a);
    Files.writeString(area.resolve("b.csv"), b);
    f = flow(Map.of());
    f.deploy();
    f.fire(Map.of("from", "a.csv"));
    f.fire(Map.of("from", "b.csv"));
    StreamFlows.awaitCount("out", 4_000, Duration.ofSeconds(30));
    assertThat(rows().stream().filter(r -> r.startsWith("{\"x\":"))).hasSize(2_000);
    assertThat(rows().stream().filter(r -> r.startsWith("{\"p\":"))).hasSize(2_000);
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void columnsNameTheRowsAndWithNeitherRowsAreArrays() throws Exception {
    Files.writeString(area.resolve("in.csv"), "1;a\n2;b\n");
    f = flow(Map.of("header", false, "columns", List.of("n", "s"), "delimiter", ";"));
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20));
    assertThat(rows()).containsExactly("{\"n\":\"1\",\"s\":\"a\"}", "{\"n\":\"2\",\"s\":\"b\"}");
    assertThat(StreamFlows.all("out").getFirst().payload().get("number").asLong()).isEqualTo(1);
    f.close();
    f = flow(Map.of("header", false, "delimiter", ";"));
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20));
    assertThat(rows()).containsExactly("[\"1\",\"a\"]", "[\"2\",\"b\"]");
  }

  @Test
  void aQuotedFieldHoldingALineEndIsRefusedInWordsAndTheOtherLinesGoOn() throws Exception {
    Files.writeString(area.resolve("in.csv"), "id,note\n1,\"two\nlines\"\n2,ok\n");
    f = flow(Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    StreamFlows.awaitCount("error", 2, Duration.ofSeconds(20));
    StreamFlows.awaitCount("out", 1, Duration.ofSeconds(20));
    Thread.sleep(200);
    List<Message> errors = StreamFlows.all("error");
    assertThat(errors.get(0).error().what())
        .isEqualTo(
            "Line 2 opens a quote that is not closed on the line. A quoted field holding a line end"
                + " cannot be read a line at a time: read this file as one page (File Read's"
                + " attachment, then CSV), or check the line's quotes, or choose Quote: none."
                + " The lines after it, up to the one that closes the quote, are left out with it.");
    assertThat(errors.get(1).error().what())
        .isEqualTo(
            "Line 3 belongs to the quoted field that line 2 opened and did not close, so it is not a"
                + " row of its own and is left out with it. Lines go on as a row once the quote is"
                + " closed.");
    assertThat(errors).hasSize(2);
    assertThat(rows()).containsExactly("{\"id\":\"2\",\"note\":\"ok\"}");
  }

  @Test
  void aLineThatClosesAQuotedFieldAndOpensAnotherKeepsTheQuoteOpenAndTheNextLineIsLeftOut() throws Exception {
    // line 3 has three quotes: the first closes the open field, the second is plain text inside an
    // unquoted field (5" pipe), the third opens a new quoted field: still open at its end
    Files.writeString(
        area.resolve("in.csv"), "id,note\n1,\"a\nb\",5\" pipe,\"c\nd\",x\n2,ok\n");
    f = flow(Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    StreamFlows.awaitCount("error", 3, Duration.ofSeconds(20));
    StreamFlows.awaitCount("out", 1, Duration.ofSeconds(20));
    Thread.sleep(200);
    List<Message> errors = StreamFlows.all("error");
    assertThat(errors).hasSize(3);
    assertThat(errors.get(0).error().what()).startsWith("Line 2 opens a quote that is not closed");
    assertThat(errors.get(1).error().what())
        .startsWith("Line 3 belongs to the quoted field that line 2 opened and did not close");
    assertThat(errors.get(2).error().what())
        .startsWith("Line 4 belongs to the quoted field that line 2 opened and did not close");
    assertThat(rows()).containsExactly("{\"id\":\"2\",\"note\":\"ok\"}");
  }

  @Test
  void withTrimSpacesAQuoteAfterSpacesOpensTheFieldAndTheLinesAreHeldBack() throws Exception {
    Files.writeString(area.resolve("in.csv"), "id,note\n1, \"a\nb\", \"c\nd\"\n2,ok\n");
    f = flow(Map.of("trimSpaces", true));
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    StreamFlows.awaitCount("error", 3, Duration.ofSeconds(20));
    StreamFlows.awaitCount("out", 1, Duration.ofSeconds(20));
    Thread.sleep(200);
    List<Message> errors = StreamFlows.all("error");
    assertThat(errors).hasSize(3);
    assertThat(errors.get(1).error().what()).startsWith("Line 3 belongs to the quoted field that line 2 opened");
    assertThat(errors.get(2).error().what()).startsWith("Line 4 belongs to the quoted field that line 2 opened");
    assertThat(rows()).containsExactly("{\"id\":\"2\",\"note\":\"ok\"}");
  }

  @Test
  void theQuotesOfALineAreReadInOrderNotCountedByOddOrEven() {
    // starts inside a quoted field
    assertThat(Csv.endsInsideQuotes("x\",5\" pipe,\"y", '"', ',', false, true)).isTrue(); // three quotes
    assertThat(Csv.endsInsideQuotes("x\",5\" pipe", '"', ',', false, true)).isFalse(); // two quotes
    assertThat(Csv.endsInsideQuotes("a\"\"b", '"', ',', false, true)).isTrue(); // doubled: still inside
    assertThat(Csv.endsInsideQuotes("a\"\"\"", '"', ',', false, true)).isFalse(); // doubled, then closes
    assertThat(Csv.endsInsideQuotes("end\",\"next\"", '"', ',', false, true)).isFalse();
    // starts outside
    assertThat(Csv.endsInsideQuotes("1,\"two", '"', ',', false, false)).isTrue();
    assertThat(Csv.endsInsideQuotes("1,5\" pipe", '"', ',', false, false)).isFalse();
    assertThat(Csv.endsInsideQuotes("\"a\",\"b\"", '"', ',', false, false)).isFalse();
    assertThat(Csv.endsInsideQuotes("a;\"b", '"', ';', false, false)).isTrue();
    assertThat(Csv.endsInsideQuotes("x\"y", -1, ',', false, true)).isFalse(); // Quote: none
    // Trim spaces: spaces before a field are dropped, so a quote after them opens it
    assertThat(Csv.endsInsideQuotes("b\", \"c", '"', ',', true, true)).isTrue();
    assertThat(Csv.endsInsideQuotes("b\", \"c", '"', ',', false, true)).isFalse(); // else plain text
    assertThat(Csv.endsInsideQuotes("a, \"b", '"', ',', true, false)).isTrue();
    assertThat(Csv.endsInsideQuotes("a, \"b\"", '"', ',', true, false)).isFalse();
  }

  @Test
  void aQuotedFieldOverSeveralLinesLeavesNoRowUntilItsQuoteCloses() throws Exception {
    Files.writeString(area.resolve("in.csv"), "id,note\n1,\"a\n\"\"b\"\"\nc\",x\n2,ok\n");
    f = flow(Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    StreamFlows.awaitCount("error", 3, Duration.ofSeconds(20));
    StreamFlows.awaitCount("out", 1, Duration.ofSeconds(20));
    Thread.sleep(200);
    assertThat(StreamFlows.all("error")).hasSize(3);
    assertThat(rows()).containsExactly("{\"id\":\"2\",\"note\":\"ok\"}");
  }

  @Test
  void raggedRowsErrorNamesTheLineAndEmptyLinesKeepGiveEmptyRows() throws Exception {
    Files.writeString(area.resolve("in.csv"), "a,b\n1\n\n");
    f = flow(Map.of("raggedRows", "error", "emptyLines", "keep"));
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    assertThat(StreamFlows.await("error", Duration.ofSeconds(20)).error().what())
        .isEqualTo("Line 2 has 1 fields, and the header 2 (Ragged rows: error).");
    StreamFlows.awaitCount("out", 1, Duration.ofSeconds(20));
    assertThat(rows()).containsExactly("{\"a\":\"\",\"b\":\"\"}");
  }

  @Test
  void aLineWithoutItsHeaderIsRefusedInWords() {
    var r = NodeTester.run(Csv.class, "{\"emit\":\"line-in-row-out\"}", "{\"text\":\"1,2\",\"index\":5}");
    assertThat(r.error()).startsWith("Line 6 came before its header line");
    r = NodeTester.run(Csv.class, "{\"emit\":\"line-in-row-out\"}", "{\"text\":\"1,2\"}");
    assertThat(r.error()).startsWith("The line has no index, so its header line cannot be found");
    r = NodeTester.run(Csv.class, "{\"emit\":\"line-in-row-out\",\"header\":false}", "\"1,2\"");
    assertThat(r.error()).isNull();
    assertThat(r.outputs().getFirst().message().payload().get("row").toString()).isEqualTo("[\"1\",\"2\"]");
  }
}
