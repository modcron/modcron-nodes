// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * JS Function's working memory for a message: the size it reserves is the message's JSON as it is
 * written, large returned texts come back apart and whole, and no room is said in words.
 */
class JsFunctionMemoryTest {
  static final Duration SOON = Duration.ofSeconds(30);

  static NodeHarness node(String code, long workMemory) {
    var b =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", code, "timeoutMillis", JsTestLimits.GENEROUS_MILLIS));
    if (workMemory > 0) b = b.workMemory(workMemory);
    return b.start();
  }

  static JsonNode json(String text) {
    return Json.MAPPER.readTree(text);
  }

  @Test
  void theSizeIsThatOfTheJsonAsWritten() {
    for (String text :
        new String[] {
          "null",
          "{}",
          "[]",
          "{\"a\":1,\"b\":[true,false,null,1.5,-3,12345678901234567890],\"c\":{\"d\":\"e\"}}",
          "{\"q\":\"a \\\"quoted\\\" \\\\ line\\nand\\ttab\\r\\b\\f \\u0001 \\u001f\"}",
          "{\"caf\\u00e9\":\"\\u00ff\"}",
          "[\"\\u20ac\",{\"x\":\"\\ud83d\\ude00\"}]",
          "{\"n\":1e300,\"m\":-0.0,\"big\":123456789012345678901234567890.5}"
        }) {
      JsonNode v = json(text);
      JsonSize size = JsonSize.of(v);
      assertThat(size.chars()).as(text).isEqualTo(Json.MAPPER.writeValueAsString(v).length());
      assertThat(size.chars()).as(text).isEqualTo(JsFunction.jsonText(v).length());
    }
    assertThat(JsonSize.of(json("{\"caf\\u00e9\":\"\\u00ff\"}")).latin1()).isTrue();
    assertThat(JsonSize.of(json("[\"\\u20ac\"]")).latin1()).isFalse();
    assertThat(JsonSize.of(json("{\"\\u20ac\":1}")).latin1()).isFalse();
    // an object, a list and their values
    assertThat(JsonSize.of(json("{\"a\":[1,2],\"b\":\"c\"}")).values()).isEqualTo(5);
  }

  @Test
  void theTextIsBuiltFromPiecesWhole() {
    ObjectNode v = Json.MAPPER.createObjectNode();
    v.put("t", "ab\u20ac".repeat(100_000));
    v.put("u", "x".repeat(LargeText.BUILD_PIECE * 3 + 7));
    assertThat(JsFunction.jsonText(v)).isEqualTo(Json.MAPPER.writeValueAsString(v));
  }

  @Test
  void largeTextsReturnedComeBackWholeAndInTheirPlaces() {
    String big = "line \u20ac \"q\" \\ \n".repeat(JsFunction.APART_FROM / 10);
    String ascii = "a".repeat(JsFunction.APART_FROM);
    String small = "b".repeat(JsFunction.APART_FROM - 1);
    String code =
        "message.payload.made = 'c'.repeat(70000);"
            + " message.payload.list = [message.payload.big, 1, [message.payload.ascii]];"
            + " return message;";
    try (NodeHarness h = node(code, 0)) {
      ObjectNode p = Json.MAPPER.createObjectNode();
      p.put("big", big);
      p.put("ascii", ascii);
      p.put("small", small);
      p.put("id", 12345678901234567L);
      p.putObject("deep").putArray("in").addObject().put("t", big);
      h.send(h.message("{}").withPayload(p));
      Message out = h.next("out", SOON);
      JsonNode q = out.payload();
      assertThat(q.get("big").asString()).isEqualTo(big);
      assertThat(q.get("ascii").asString()).isEqualTo(ascii);
      assertThat(q.get("small").asString()).isEqualTo(small);
      assertThat(q.get("id").asLong()).isEqualTo(12345678901234567L);
      assertThat(q.at("/deep/in/0/t").asString()).isEqualTo(big);
      assertThat(q.get("made").asString()).isEqualTo("c".repeat(70000));
      assertThat(q.at("/list/0").asString()).isEqualTo(big);
      assertThat(q.at("/list/1").asInt()).isEqualTo(1);
      assertThat(q.at("/list/2/0").asString()).isEqualTo(ascii);
    }
  }

  @Test
  void aLargeTextReturnedToSeveralOutputsComesBackWhole() {
    String big = "z".repeat(JsFunction.APART_FROM * 2);
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(
                Map.of(
                    "code",
                    "return [['a', message], ['b', {payload: {t: message.payload.t}}]];",
                    "outputNames",
                    java.util.List.of("a", "b"),
                    "timeoutMillis",
                    JsTestLimits.GENEROUS_MILLIS))
            .start()) {
      h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode().put("t", big)));
      assertThat(h.next("a", SOON).payload().get("t").asString()).isEqualTo(big);
      assertThat(h.next("b", SOON).payload().get("t").asString()).isEqualTo(big);
    }
  }

  /** Working memory of {@code bytes} in all: more is refused at once, in the server's words. */
  static NodeMemory only(long bytes, long[] inUse) {
    return new NodeMemory() {
      @Override
      public MemoryLease reserve(long n) throws Overloaded {
        return reserve(n, Duration.ZERO);
      }

      @Override
      public MemoryLease reserve(long n, Duration wait) throws Overloaded {
        if (inUse[0] + n > bytes) throw new Overloaded("No room: the server's working memory is held.");
        inUse[0] += n;
        long[] mine = {n};
        return new MemoryLease() {
          @Override
          public long bytes() {
            return mine[0];
          }

          @Override
          public void grow(long more) throws Overloaded {
            if (inUse[0] + more > bytes) throw new Overloaded("No room: the server's working memory is held.");
            inUse[0] += more;
            mine[0] += more;
          }

          @Override
          public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
            throw new UnsupportedOperationException();
          }

          @Override
          public void close() {
            inUse[0] -= mine[0];
            mine[0] = 0;
          }
        };
      }
    };
  }

  /** A limit for big arrays and buffers no test script comes near (MB). */
  static final int NO_BIG_ARRAYS_LIMIT = 1_000_000;

  static TestHost<JsFunction.Config> host(String code, long bytes, long[] inUse) {
    // the node's limit for big arrays out of the way: these tests are about the working memory
    return new TestHost<>(new JsFunction.Config(code, null, null, JsTestLimits.GENEROUS_MILLIS, NO_BIG_ARRAYS_LIMIT)) {
      @Override
      public NodeMemory memory() {
        return only(bytes, inUse);
      }
    };
  }

  @Test
  void aMessageThatNeedsMoreThanThereIsGoesToTheErrorOutputInWords() {
    long[] inUse = {0};
    ObjectNode p = Json.MAPPER.createObjectNode().put("t", "a".repeat(1 << 20));
    long need = JsFunction.workingMemory(JsonSize.of(p));
    var host = host("return message;", need - 1, inUse);
    assertThatThrownBy(() -> new JsFunction().onMessage((com.modcron.node.Message) TestMessage.of("{}").withPayload(p), host))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("JS Function cannot run the script on this message")
        .hasMessageContaining("characters of JSON and needs ").hasMessageContaining(" of working memory. No room")
        .hasMessageContaining("No room: the server's working memory is held.")
        .hasMessageEndingWith(JsFunction.MEMORY_HINT);
    assertThat(inUse[0]).isZero();
  }

  @Test
  void theReservationCoversTheMessageAndIsHeldForTheEnginesCopiesOfTheResult() throws Exception {
    long[] inUse = {0};
    ObjectNode p = Json.MAPPER.createObjectNode().put("t", "a".repeat(1 << 20));
    long need = JsFunction.workingMemory(JsonSize.of(p));
    var host = host("return message;", need + (64 << 10), inUse); // the payload and the message around it
    var out = new JsFunction().onMessage((com.modcron.node.Message) TestMessage.of("{}").withPayload(p), host);
    assertThat(out.emissions().getFirst().message().payload().get("t").asString()).hasSize(1 << 20);
    // not given back by the node: the engine copies the result under it, then the server gives it back
    // (the node counts the whole message it is given, a little more than its payload)
    assertThat(inUse[0]).isBetween(need, need + (64 << 10));
  }

  @Test
  void theEnginesCopiesOfAReturnedListOfManyObjectsAreCounted() throws Exception {
    int n = 50_000;
    String code =
        "return {payload: {list: Array.from({length: " + n + "}, function(_, i){ return {i: i}; })}};";
    StringBuilder b = new StringBuilder("{\"payload\":{\"list\":[");
    for (int i = 0; i < n; i++) b.append(i == 0 ? "" : ",").append("{\"i\":").append(i).append('}');
    String json = b.append("]}}").toString();
    long need = JsFunction.held(new JsFunction.Returned(json, List.of(), json.length(), 0));
    ObjectNode p = Json.MAPPER.createObjectNode();
    long given = JsFunction.workingMemory(JsonSize.of(p));
    // room to read it, not for the engine's copies too
    long[] inUse = {0};
    // its lists and objects are most of it, and two of their three copies are the engine's
    var tight = host(code, given + need * 2 / 3, inUse);
    assertThatThrownBy(() -> new JsFunction().onMessage((com.modcron.node.Message) TestMessage.of("{}").withPayload(p), tight))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("The script ran (any context it changed stays changed)")
        .hasMessageContaining("reading it and the engine's copies of it need ");
    assertThat(inUse[0]).isZero();
    // room for both
    var room = host(code, given + need + (64 << 10), inUse);
    var out = new JsFunction().onMessage((com.modcron.node.Message) TestMessage.of("{}").withPayload(p), room);
    assertThat(out.emissions().getFirst().message().payload().get("list").size()).isEqualTo(n);
    assertThat(inUse[0]).isGreaterThanOrEqualTo(need);
  }

  /**
   * A list of records with longer texts takes far less a character than one of tiny records: a
   * 4 MiB list of 51,600 records of two texts measured 49.8 MB with its text and the engine's two
   * copies (Serial, compressed pointers), and is asked for as such, not as tiny records (88 MiB,
   * which one worker alone at 128 MB could never be given).
   */
  @Test
  void aReturnedListOfRecordsWithLongerTextsIsAskedForByItsShapeNotItsLength() throws Exception {
    int n = 51_600;
    String code =
        "return {payload: Array.from({length: "
            + n
            + "}, function(_, i){ return {id: 'rec-' + String(i).padStart(8, '0'),"
            + " text: 'lorem ipsum dolor sit amet consectetur adipiscing ' + (i % 1000)}; })};";
    ObjectNode p = Json.MAPPER.createObjectNode();
    long given = JsFunction.workingMemory(JsonSize.of(p));
    long[] inUse = {0};
    var room = host(code, given + (56L << 20), inUse);
    var out = new JsFunction().onMessage((com.modcron.node.Message) TestMessage.of("{}").withPayload(p), room);
    assertThat(out.emissions().getFirst().message().payload().size()).isEqualTo(n);
    // what was asked for is within a little of what it measured (49.8 MB), never the 88 MiB
    assertThat(inUse[0]).isBetween(48_000_000L, 54_000_000L);
  }

  @Test
  void aReturnedMessageLargerThanThereIsRoomForSaysTheScriptRan() {
    long[] inUse = {0};
    String code = "context.node.set('ran', true); message.payload.t = 'x'.repeat(3000000); return message;";
    ObjectNode p = Json.MAPPER.createObjectNode();
    var host = host(code, 1L << 20, inUse);
    assertThatThrownBy(() -> new JsFunction().onMessage((com.modcron.node.Message) TestMessage.of("{}").withPayload(p), host))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith(
            "The script ran (any context it changed stays changed), but the message it returned is"
                + " too big for the server's working memory now: it is 3,000,")
        .hasMessageContaining("characters of JSON, and reading it and the engine's copies of it need ")
        .hasMessageContaining("more than the message given to it. No room: the server's working memory is held.")
        .hasMessageEndingWith(JsFunction.MEMORY_HINT);
    assertThat(host.context(com.modcron.node.Context.Level.NODE).get("ran").asBoolean()).isTrue();
    assertThat(inUse[0]).isZero();
  }

  @Test
  void aReturnedTextHandedBackApartCountsOnceAndJsonReadIntoAValueCountsItsValue() {
    String small = "{\"t\":\"mark\"}";
    long big = 3_000_000;
    // a large text handed back apart: held already and not read, so it counts once
    var apart = new JsFunction.Returned(small, List.of("x".repeat((int) big)), small.length() + big, big);
    assertThat(JsFunction.held(apart))
        .isEqualTo(
            LargeText.held(small.length(), false)
                + Json.treeEstimate(small) + Json.treeEstimate(small) / 32
                + big * 2)
        .isLessThan(big * 3);
    // JSON read into a value: its text, and the value with the engine's copies of its containers
    // as its shape decides
    String many = "[" + "1,".repeat(1000) + "1]";
    var read = new JsFunction.Returned(many, List.of(), many.length(), 0);
    assertThat(JsFunction.held(read))
        .isEqualTo(LargeText.held(many.length(), false) + Json.treeEstimate(many) + Json.treeEstimate(many) / 32);
  }

  @Test
  void aScriptBuildingALargeTextFromASmallMessageGivesAResult() throws Exception {
    long[] inUse = {0};
    int chars = 1 << 20;
    String code = "message.payload.t = '\u20ac'.repeat(" + chars + "); return message;";
    // room for the text once at 2 bytes a character and a little more, not for reading it as JSON
    var host = host(code, 2L * chars + (256 << 10), inUse);
    var out = new JsFunction().onMessage((com.modcron.node.Message) TestMessage.of("{}").withPayload(Json.MAPPER.createObjectNode()), host);
    assertThat(out.emissions().getFirst().message().payload().get("t").asString()).hasSize(chars);
    assertThat(inUse[0]).isLessThanOrEqualTo(2L * chars + (256 << 10)); // held for the engine's copies
  }

  @Test
  void thePreludeCountsAgainstTheCapAndHandsTextsBackApartFromTheSameSizes() {
    assertThat(JsFunction.PRELUDE)
        .contains("var BIG = " + JsFunction.APART_FROM + ";")
        .contains("var MAX = " + JsFunction.MAX_JSON_CHARS + ";");
  }

  @Test
  void manySmallValuesOverTheCapAreRefusedBeforeTheirJsonIsBuilt() {
    int each = 2048;
    long n = JsFunction.MAX_JSON_CHARS / each + 1;
    String code =
        "var out = []; for (var i = 0; i < " + n + "; i++) out.push({payload: {pad: 'x'.repeat("
            + each
            + ")}}); return out;";
    long[] inUse = {0};
    var host = host(code, 1L << 30, inUse);
    assertThatThrownBy(() -> new JsFunction().onMessage((com.modcron.node.Message) TestMessage.of("{}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessage(
            "The returned message is more than "
                + JsFunction.MAX_JSON_CHARS / 1_000_000
                + " million characters of JSON; a script takes at most "
                + JsFunction.MAX_JSON_CHARS / 1_000_000
                + " million");
    assertThat(inUse[0]).isZero();
  }

  @Test
  void aMessageThatFitsTheSmallestServerGivesAResult() {
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(
                Map.of(
                    "code",
                    "message.payload.n = message.payload.t.length; return message;",
                    "timeoutMillis",
                    JsTestLimits.GENEROUS_MILLIS))
            .smallestServer()
            .start()) {
      String text = "a".repeat(64 * 1024);
      h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode().put("t", text)));
      assertThat(h.next("out", SOON).payload().get("n").asInt()).isEqualTo(text.length());
    }
  }
}
