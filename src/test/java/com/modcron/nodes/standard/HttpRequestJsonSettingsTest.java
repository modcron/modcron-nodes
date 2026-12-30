// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Outputs;
import com.modcron.node.Problem;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Read a JSON answer into a value, and Largest JSON answer: a JSON answer up to the setting is a
 * value at body; over it, the message goes to the error output with the answer as text at body
 * (the out message never changes shape); with the tickbox off, body is always text.
 */
class HttpRequestJsonSettingsTest {
  HttpServer server;
  String base;
  final HttpRequestNode node = new HttpRequestNode();

  /** A JSON list of about this many bytes. */
  static String json(int bytes) {
    StringBuilder b = new StringBuilder("[");
    for (int i = 0; b.length() < bytes - 20; i++) {
      b.append(i == 0 ? "" : ",").append("{\"i\":").append(i).append('}');
    }
    return b.append(']').toString();
  }

  @BeforeEach
  void start() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/json",
        ex -> {
          int n = Integer.parseInt(ex.getRequestURI().getQuery().substring(2));
          byte[] b = json(n).getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.createContext(
        "/deep",
        ex -> {
          ex.getRequestBody().readAllBytes();
          byte[] b = deep().getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.start();
    base = "http://127.0.0.1:" + server.getAddress().getPort();
  }

  /** A JSON answer nested three times deeper than any value may be. */
  static String deep() {
    int levels = 3 * Json.MAX_NESTING_DEPTH;
    return "[".repeat(levels) + "]".repeat(levels);
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  HttpRequestNode.Config config(int bytes, Boolean asValue, Double largestMb) {
    return new HttpRequestNode.Config(
        "GET", base + "/json?n=" + bytes, null, null, null, 10, null, null, null, null, null, null,
        null, null, null, asValue, largestMb);
  }

  Outputs call(HttpRequestNode.Config c) throws Exception {
    return node.onMessage(TestMessage.of("{}"), new TestHost<>(c));
  }

  @Test
  void aJsonAnswerUpToTheSettingIsAValue() throws Exception {
    var o = call(config(90_000, null, 0.1)).emissions().getFirst();
    assertThat(o.output()).isEqualTo("out");
    assertThat(o.message().payload().get("body").isArray()).isTrue();
  }

  @Test
  void aJsonAnswerOverTheSettingIsTextOnTheErrorOutputInWords() throws Exception {
    int bytes = 150_000;
    Outputs o = call(config(bytes, null, 0.1));
    assertThat(o.isError()).isTrue();
    assertThat(o.errorWhat())
        .contains("The server answered 200 with " + HttpRequestNode.mb(json(bytes).length()))
        .contains("more than Largest JSON answer (0.1 MB)")
        .contains("The GET request was carried out");
    assertThat(o.errorMessage().payload().get("body").asString()).isEqualTo(json(bytes));
  }

  @Test
  void withTheTickboxOffAJsonAnswerIsText() throws Exception {
    var o = call(config(150_000, false, 0.1)).emissions().getFirst();
    assertThat(o.output()).isEqualTo("out");
    assertThat(o.message().payload().get("body").asString()).isEqualTo(json(150_000));
  }

  /** Both ends of the range the help gives for a list of small records. */
  @Test
  void theHelpsRangeForSmallRecordsHoldsNumberedAndRepeatedOnes() {
    assertThat(HttpRequestNode.LARGEST_JSON_COST_TEXT).isEqualTo("about 37 to 46 times its size in memory");
    for (String records :
        new String[] {
          TransformSmallHeapMain.json(1_000_000),
          TransformSmallHeapMain.list(1_000_000, "{\"i\":1,\"v\":\"ab\"}")
        }) {
      assertThat(Math.round(Json.treeEstimate(records) / (double) records.length())).isBetween(37L, 47L);
    }
  }

  /** What is set aside before sending covers a list of small records as it is counted. */
  @Test
  void theFigureSetAsideCoversSmallRecords() {
    String records = TransformSmallHeapMain.json(1_000_000);
    assertThat(Json.typical(records.length())).isGreaterThanOrEqualTo(Json.treeEstimate(records));
  }

  /** The default, and the highest setting, is the limit on any answer: it turns none to text. */
  @Test
  void theDefaultIsTheLimitOnAnyAnswerAndTheFieldSaysIt() {
    assertThat(HttpRequestNode.largestJsonBytes(config(1, null, null)))
        .isEqualTo(HttpRequestNode.MAX_BODY_BYTES);
    assertThat(HttpRequestNode.largestJsonBytes(config(1, null, 10.0)))
        .isEqualTo(HttpRequestNode.MAX_BODY_BYTES);
    assertThat(Double.parseDouble(HttpRequestNode.DEFAULT_LARGEST_JSON_TEXT))
        .isEqualTo(HttpRequestNode.DEFAULT_LARGEST_JSON_MB);
  }

  /** What was a value before the setting came, with room, still is: 1 to 10 MB by default. */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints = {1_500_000, 5_000_000, 10_400_000})
  void aJsonAnswerOfOneToTenMbIsAValueByDefaultWhenThereIsRoom(int bytes) throws Exception {
    var o = call(config(bytes, null, null)).emissions().getFirst();
    assertThat(o.output()).isEqualTo("out");
    assertThat(o.message().payload().get("body").isArray()).isTrue();
  }

  @Test
  void theDraftRefusesASettingOutOfRangeAndNeverWarnsOnMemory() {
    assertThat(node.validate(config(1, null, 11.0), CapacityWarningTest.server(0)))
        .anySatisfy(p -> assertThat(p.severity()).isEqualTo(com.modcron.node.Severity.ERROR));
    assertThat(node.validate(config(1, null, 10.0), CapacityWarningTest.server(Sizes.MIB)))
        .noneMatch(p -> "largestJsonMb".equals(p.field()));
  }

  /** The request has been carried out: an answer too deep for a value is text, never dropped. */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"GET", "POST"})
  void aJsonAnswerNestedTooDeeplyIsTextOnTheErrorOutputInWords(String method) throws Exception {
    var c =
        new HttpRequestNode.Config(
            method, base + "/deep", null, null, null, 10, null, null, null, null, null, null, null,
            null, null, null, null);
    Outputs o = call(c);
    assertThat(o.isError()).isTrue();
    assertThat(o.errorWhat())
        .contains("The server answered 200 with " + HttpRequestNode.mb(deep().length()))
        .contains(Json.TOO_DEEP_TEXT)
        .contains("kept as text at body")
        .contains("The " + method + " request was carried out");
    assertThat(o.errorMessage().payload().get("body").asString()).isEqualTo(deep());
  }

  /** The request has been carried out: with no room for the value, the answer is text. */
  @Test
  void aJsonAnswerTheServerHasNoRoomForIsTextOnTheErrorOutputInWords() throws Exception {
    int bytes = 90_000;
    var host =
        new TestHost<>(config(bytes, null, null)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            return JsFunctionMemoryTest.only(Sizes.MIB, new long[] {0});
          }
        };
    WorkWait.asked = java.time.Duration.ZERO;
    Outputs o;
    try {
      o = node.onMessage(TestMessage.of("{}"), host);
    } finally {
      WorkWait.asked = WorkWait.WAIT;
    }
    assertThat(o.isError()).isTrue();
    assertThat(o.errorWhat())
        .contains("as a value needs " + Sizes.words(Json.treeEstimate(json(bytes))))
        .contains("kept as text at body")
        .contains("The GET request was carried out");
    assertThat(o.errorMessage().payload().get("body").asString()).isEqualTo(json(bytes));
  }
}
