// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

/**
 * A JSON number too large for a 64-bit float became the text "Infinity", its value lost. It stays
 * the text of its digits, and the node's log says so once a message. One too small is read as 0.
 */
class JsonNumberOutOfRangeTest {

  @ParameterizedTest
  @CsvSource({
    "1.5, 1.5",
    "1e308, 1.0E308",
    "5e-324, 4.9E-324",
    "0.0, 0.0",
    "-0.0, -0.0",
    "0e999999999, 0.0",
    "123456789012345678901234567890, 123456789012345678901234567890",
    "1e400, \"1e400\"",
    "-1e400, \"-1e400\"",
    "1E+999999999, \"1E+999999999\"",
    "1e-400, 0.0"
  })
  void httpInKeepsWhatTheSenderWrote(String sent, String written) {
    var host = new TestHost<>(new HttpIn.Config("/in", "POST", "accepted", null));
    new HttpIn().start(host);
    host.httpHandler.handle(
        TriggerJsonValueReserveTest.request("{\"x\":" + sent + "}", "application/json", true),
        new TestHost.Reply());
    var message = (Message) host.emitted.getFirst()[1];
    assertThat(Json.MAPPER.writeValueAsString(message.payload().path("body").path("x")))
        .isEqualTo(written);
    assertThat(host.logLines.stream().filter(l -> l.contains("Kept as text")).toList())
        .hasSize(written.startsWith("\"") ? 1 : 0);
  }

  /** At every place a value may stand, read from a text or from bytes: the same value. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "1e400",
        "[1e400]",
        "[1,1e400,2.5,[1e400],1e400]",
        "{\"a\":1e400,\"b\":[{\"c\":-1e400}],\"d\":1.5}",
        "[{\"a\":1e400},{\"a\":1}]"
      })
  void onlyTheNumberItselfBecomesText(String json) {
    JsonNode quoted = Json.MAPPER.readTree(json.replaceAll("-?1e400", "\"$0\""));
    assertThat(Json.MAPPER.readTree(json)).isEqualTo(quoted);
    byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
    assertThat(Json.MAPPER.readTree(bytes, 0, bytes.length)).isEqualTo(quoted);
  }

  @Test
  void oneLineAMessageAndNoneForABodyThatStaysText() {
    var host = new TestHost<>(new HttpIn.Config("/in", "POST", "accepted", null));
    new HttpIn().start(host);
    for (String body : List.of("[1e400,2e400,3e400]", "[1e400,"))
      host.httpHandler.handle(
          TriggerJsonValueReserveTest.request(body, "application/json", true),
          new TestHost.Reply());
    assertThat(host.emitted).hasSize(2);
    assertThat(host.logLines.stream().filter(l -> l.contains("Kept as text")).toList())
        .singleElement()
        .asString()
        .endsWith(NumberText.keptAsText(3, "1e400"));
  }

  /** A feed with such a number in every message does not fill the node's log. */
  @Test
  void manyMessagesInAMinuteWriteOneLine() {
    var host = new TestHost<>(new HttpIn.Config("/in", "POST", "accepted", null));
    new HttpIn().start(host);
    for (int i = 0; i < 5; i++)
      host.httpHandler.handle(
          TriggerJsonValueReserveTest.request("[1e400]", "application/json", true),
          new TestHost.Reply());
    assertThat(host.emitted).hasSize(5);
    assertThat(host.logLines.stream().filter(l -> l.contains("Kept as text")).toList()).hasSize(1);
  }

  /** Counted as the texts they become, or a list of them would take more than was asked for. */
  @Test
  void theCountOfAListOfThemIsThatOfTheirTexts() {
    String numbers = "[" + "1e400,".repeat(20_000) + "1]";
    long counted = Json.treeEstimate(numbers);
    assertThat(counted)
        .isGreaterThanOrEqualTo(Json.treeEstimate(numbers.replace("1e400", "\"1e400\"")) - 100);
    byte[] bytes = numbers.getBytes(StandardCharsets.UTF_8);
    assertThat(Json.estimateUtf8(bytes, 0, bytes.length).tree()).isEqualTo(counted);
  }
}
