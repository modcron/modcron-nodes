// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * A number with a very large exponent once became an exact decimal that Filter and List's sum wrote
 * out digit by digit, holding their worker.
 */
class NumberTextTest {

  static final JsonNodeFactory F = JsonNodeFactory.instance;

  @Test
  void csvKeepsTooLargeNumbersAsTextSaysSoOnceAndReadsTooSmallOnesAsZero() {
    String csv = "a,b,c,d,e,f,g\n1e400,-1e99999999,1e-99999999,1e9999999999,0e9999999999,1e308,3.5\n";
    try (var h =
        NodeHarness.of(Csv.class)
            .config(Map.of("types", "numbers-and-booleans", "emit", "all-rows"))
            .start()) {
      h.send(
          h.message("{}")
              .withAttachment("data.csv", "text/csv", csv.getBytes(StandardCharsets.UTF_8)));
      assertThat(h.next("out").payload().get(0).toString())
          .isEqualTo(
              "{\"a\":\"1e400\",\"b\":\"-1e99999999\",\"c\":0.0,"
                  + "\"d\":\"1e9999999999\",\"e\":0.0,\"f\":1.0E308,\"g\":3.5}");
      assertThat(h.log().stream().filter(l -> l.contains("Kept as text")))
          .singleElement()
          .asString()
          .contains("3 numbers, the first 1e400");
    }
  }

  @Test
  void judgesAVeryLongNumberAndShortensItInTheLogLine() {
    String digits = "1".repeat(1_000_000);
    assertThat(NumberText.fitsDouble(digits)).isFalse();
    assertThat(NumberText.fitsDouble("0." + digits)).isTrue();
    assertThat(NumberText.fitsDouble("0." + "0".repeat(1_000_000) + "1")).isTrue();
    assertThat(NumberText.keptAsText(1, digits)).endsWith(": 1 number, " + "1".repeat(40) + "...");
  }

  @Test
  void aNumberKeptInEveryMessageGivesOneLogLineAMinuteThatCountsTheRest() {
    try (var h =
        NodeHarness.of(Csv.class)
            .config(Map.of("types", "numbers-and-booleans", "emit", "all-rows"))
            .start()) {
      var csv =
          h.message("{}")
              .withAttachment("data.csv", "text/csv", "a\n1e400\n".getBytes(StandardCharsets.UTF_8));
      for (int i = 0; i < 100; i++) {
        h.send(csv);
        h.next("out");
      }
      assertThat(h.log().stream().filter(l -> l.contains("Kept as text"))).hasSize(1);
      h.advance(java.time.Duration.ofSeconds(61));
      h.send(csv);
      h.next("out");
      assertThat(h.log().stream().filter(l -> l.contains("Kept as text")))
          .hasSize(2)
          .last()
          .asString()
          .contains("1 number, 1e400 (and 99 more since the last line)");
      for (int i = 0; i < 3; i++) {
        h.send(csv);
        h.next("out");
      }
      h.advance(java.time.Duration.ofSeconds(61));
      h.send(csv);
      h.next("out");
      assertThat(h.log().stream().filter(l -> l.contains("Kept as text")))
          .hasSize(3)
          .last()
          .asString()
          .contains("(and 3 more since the last line)");
    }
  }

  @Test
  void csvReadingALineAtATimeSaysItKeptANumberAsText() {
    try (var h =
        NodeHarness.of(Csv.class)
            .config(
                Map.of(
                    "types", "numbers-and-booleans",
                    "emit", "line-in-row-out",
                    "header", false))
            .start()) {
      h.send("{\"text\":\"1e400\",\"index\":0}");
      assertThat(h.next("out").payload().get("row").toString()).isEqualTo("[\"1e400\"]");
      assertThat(h.log().stream().filter(l -> l.contains("Kept as text"))).hasSize(1);
    }
  }

  @Test
  void csvReadsMinusZeroAndATooSmallNegativeNumberAsPlainZero() {
    try (var h =
        NodeHarness.of(Csv.class)
            .config(Map.of("types", "numbers-and-booleans", "emit", "all-rows"))
            .start()) {
      h.send(
          h.message("{}")
              .withAttachment(
                  "data.csv", "text/csv", "a,b\n-0.0,-1e-400\n".getBytes(StandardCharsets.UTF_8)));
      assertThat(h.next("out").payload().get(0).toString()).isEqualTo("{\"a\":0.0,\"b\":0.0}");
    }
  }

  @Test
  void csvCountsATooLargeNumberInAFieldBeyondTheHeader() {
    try (var h =
        NodeHarness.of(Csv.class)
            .config(Map.of("types", "numbers-and-booleans", "emit", "all-rows"))
            .start()) {
      h.send(
          h.message("{}")
              .withAttachment(
                  "data.csv", "text/csv", "a\n1,1e400\n".getBytes(StandardCharsets.UTF_8)));
      h.next("out");
      assertThat(h.log().stream().filter(l -> l.contains("Kept as text")))
          .singleElement()
          .asString()
          .contains("1 number, 1e400");
    }
  }

  @Test
  void theLogLimitDoesNotHoldWhenTheClockGoesBack() {
    var host = new TestHost<>(FilterTest.config("changes", null, null, null));
    var kept = new NumberText.KeptLog();
    var now = java.time.Instant.parse("2026-01-01T12:00:00Z");
    kept.note(host.log(), now, 1, "1e400");
    kept.note(host.log(), now.minusSeconds(3600), 1, "1e400");
    assertThat(host.logLines).hasSize(2);
  }

  /** A zero's exponent says nothing of its size, and 1e308 is still a double. */
  @ParameterizedTest
  @ValueSource(strings = {"0e99999999", "1e308"})
  void filterAndListStillTakeTheDecimalsADoubleHolds(String decimal) {
    try (var h =
        NodeHarness.of(Filter.class)
            .config(Map.of("mode", "more-than", "valuePath", "payload.v", "amount", 0.5))
            .start()) {
      h.send(payload(h, value("1")));
      h.next("out");
      h.send(payload(h, value(decimal)));
      assertThat(h.next("out").payload().has("v")).isTrue();
    }
    try (var h =
        NodeHarness.of(ListNode.class)
            .config(
                Map.of(
                    "operation", "summarize",
                    "summaries", List.of(Map.of("field", "v", "operation", "sum", "name", "s"))))
            .start()) {
      h.send(h.message("{}").withPayload(F.arrayNode().add(value(decimal))));
      assertThat(h.next("out").payload().get("s").decimalValue())
          .isEqualByComparingTo(new BigDecimal(decimal));
    }
  }

  /** An infinity is not refused: the sum says infinity, as it did before. */
  @Test
  void listStillSumsAnInfinity() {
    try (var h =
        NodeHarness.of(ListNode.class)
            .config(
                Map.of(
                    "operation", "summarize",
                    "summaries", List.of(Map.of("field", "v", "operation", "sum", "name", "s"))))
            .start()) {
      var item = F.objectNode().put("v", Double.POSITIVE_INFINITY);
      h.send(h.message("{}").withPayload(F.arrayNode().add(item)));
      assertThat(h.next("out").payload().get("s").asDouble()).isEqualTo(Double.POSITIVE_INFINITY);
    }
  }

  static Message payload(NodeHarness h, ObjectNode p) {
    return h.message("{}").withPayload(p);
  }

  static ObjectNode value(String decimal) {
    return F.objectNode().set("v", F.numberNode(new BigDecimal(decimal)));
  }

  @Test
  void filterRefusesANumberItCannotSubtract() {
    try (var h =
        NodeHarness.of(Filter.class)
            .config(Map.of("mode", "more-than", "valuePath", "payload.v"))
            .start()) {
      h.send(payload(h, value("1")));
      assertThat(h.next("out").payload().get("v").intValue()).isEqualTo(1);
      h.send(payload(h, value("1e99999999")));
      assertThat(h.nextError().error().what()).contains("too large to compare");
      h.send(payload(h, F.objectNode().put("v", Double.POSITIVE_INFINITY)));
      assertThat(h.nextError().error().what()).contains("too large to compare");
      h.send(payload(h, value("2")));
      assertThat(h.next("out").payload().get("v").intValue()).isEqualTo(2);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"sum", "average"})
  void listRefusesANumberItCannotAdd(String operation) {
    try (var h =
        NodeHarness.of(ListNode.class)
            .config(
                Map.of(
                    "operation", "summarize",
                    "summaries", List.of(Map.of("field", "v", "operation", operation, "name", "s"))))
            .start()) {
      h.send(h.message("{}").withPayload(F.arrayNode().add(value("1")).add(value("1e99999999"))));
      assertThat(h.nextError().error().what())
          .contains("element 1", "too large to add up");
    }
  }

  @Test
  void filterAndListTakeADecimalTooSmallForADoubleAsZero() {
    try (var h =
        NodeHarness.of(Filter.class)
            .config(Map.of("mode", "more-than", "valuePath", "payload.v", "amount", 0.5))
            .start()) {
      h.send(payload(h, value("1")));
      h.next("out");
      h.send(payload(h, value("1e-99999999")));
      assertThat(h.next("out").payload().has("v")).isTrue();
    }
    try (var h =
        NodeHarness.of(ListNode.class)
            .config(
                Map.of(
                    "operation", "summarize",
                    "summaries", List.of(Map.of("field", "v", "operation", "sum", "name", "s"))))
            .start()) {
      h.send(h.message("{}").withPayload(F.arrayNode().add(value("1")).add(value("1e-99999999"))));
      assertThat(h.next("out").payload().get("s").intValue()).isEqualTo(1);
    }
  }

  @Test
  void listSumsAWholeNumberPastADoublesRange() {
    try (var h =
        NodeHarness.of(ListNode.class)
            .config(
                Map.of(
                    "operation", "summarize",
                    "summaries", List.of(Map.of("field", "v", "operation", "sum", "name", "s"))))
            .start()) {
      var big = java.math.BigInteger.TEN.pow(400);
      h.send(
          h.message("{}")
              .withPayload(F.arrayNode().add((ObjectNode) F.objectNode().set("v", F.numberNode(big)))));
      assertThat(h.next("out").payload().get("s").bigIntegerValue()).isEqualTo(big);
    }
  }
}
