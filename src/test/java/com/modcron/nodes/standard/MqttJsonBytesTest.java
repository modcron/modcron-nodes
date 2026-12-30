package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.MqttJsonValueRoomTest.host;
import static com.modcron.nodes.standard.MqttJsonValueRoomTest.records;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.nodes.standard.MqttJsonValueRoomTest.Memory;
import com.modcron.nodes.standard.MqttJsonValueRoomTest.ReadLease;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * MQTT In parses a large body read as JSON from its bytes (64 K characters and more): the bytes go
 * that way only where the parser reads them as it reads the text, and a parse from the bytes that
 * fails gives back what it asked for. Every body here is large enough for the bytes' way.
 */
class MqttJsonBytesTest {

  private static MqttShared.Incoming incoming(byte[] body, com.modcron.node.MemoryLease work) {
    return new MqttShared.Incoming("plant/a", body, 0, false, false, work);
  }

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static JsonNode payload(TestHost<MqttIn.Config> h) {
    assertThat(h.emitted).hasSize(1);
    return ((Message) h.emitted.get(0)[1]).payload().get("payload");
  }

  /**
   * A byte-order mark before the JSON, read as 'json': the parser would skip it in the bytes but
   * refuses it in a text, so the body is not JSON and is passed on as text, as before. The mark is
   * beyond Latin-1, so room for the text is asked for, and none for a value.
   */
  @Test
  void aByteOrderMarkBeforeJsonIsPassedAsTextAsBefore() {
    String text = "\uFEFF" + records(100_000);
    var memory = new Memory();
    var h = host("json", 0, memory);
    assertThat(new MqttIn().receive(h, "json", incoming(utf8(text), null))).isEqualTo(MqttShared.Delivery.TAKEN);
    assertThat(payload(h).isString()).isTrue();
    assertThat(payload(h).asString()).isEqualTo(text);
    assertThat(String.join("\n", h.logLines)).contains("is not JSON; passed as text");
    assertThat(memory.asked)
        .as("the text counted, no value")
        .containsExactly(new LargeText.Measure(text.length(), true).building());
    assertThat(memory.givenBack).isEqualTo(memory.asked);
  }

  /**
   * A zero byte in the first four makes the parser read bytes as UTF-16 or UTF-32: such a body
   * goes the text's way, where it is not JSON and is passed on as text, counted as the text counts
   * and all given back.
   */
  @Test
  void aZeroByteInTheFirstFourGoesTheTextsWayAndIsPassedAsText() {
    String body = records(100_000);
    for (int k = 0; k < 4; k++) {
      String text = body.substring(0, k) + "\u0000" + body.substring(k);
      var memory = new Memory();
      var h = host("json", 0, memory);
      assertThat(new MqttIn().receive(h, "json", incoming(utf8(text), null)))
          .as("zero at " + k)
          .isEqualTo(MqttShared.Delivery.TAKEN);
      assertThat(payload(h).asString()).as("zero at " + k).isEqualTo(text);
      long asked = text.length() < Json.RESERVE_FROM || !MqttIn.startsAsJson(text) ? 0 : Json.treeNeed(text);
      assertThat(memory.asked.stream().mapToLong(Long::longValue).sum())
          .as("zero at %d: counted as the text counts", k)
          .isEqualTo(asked);
      assertThat(memory.givenBack).as("zero at " + k).isEqualTo(memory.asked);
    }
  }

  /**
   * JSON written as UTF-16 is valid UTF-8 byte for byte (its zero bytes are characters), and the
   * parser reading bytes would detect UTF-16 by the zero bytes and read a value: as text it is
   * not JSON, so it is passed on as text, as before.
   */
  @Test
  void jsonWrittenAsUtf16IsNotReadFromTheBytesAndIsPassedAsText() {
    for (var cs : new java.nio.charset.Charset[] {StandardCharsets.UTF_16LE, StandardCharsets.UTF_16BE}) {
      byte[] b = records(70_000).getBytes(cs);
      assertThat(Json.MAPPER.readTree(b).isArray()).as(cs + ": the parser would read it from bytes").isTrue();
      String text = new String(b, StandardCharsets.UTF_8);
      var h = host("json", 0, new Memory());
      assertThat(new MqttIn().receive(h, "json", incoming(b, null))).as(cs.name()).isEqualTo(MqttShared.Delivery.TAKEN);
      assertThat(payload(h).isString()).as(cs.name()).isTrue();
      assertThat(payload(h).asString()).isEqualTo(text);
    }
  }

  /**
   * In 'auto', white space around the JSON beyond JSON's own (an ideographic space before, a line
   * separator after) is stripped by code point, as String.strip strips it, and the rest is parsed
   * from the bytes: the read's reservation grows by the value's need less the room it held for
   * the text.
   */
  @Test
  void autoStripsWhiteSpaceByCodePointAndParsesTheRestFromTheBytes() {
    String json = records(100_000);
    String text = "\u3000 " + json + " \u2028";
    byte[] b = utf8(text);
    byte[] inner = utf8(json);
    var work = new ReadLease();
    var h = host("auto", 0, new Memory());
    assertThat(new MqttIn().receive(h, "auto", incoming(b, work))).isEqualTo(MqttShared.Delivery.TAKEN);
    assertThat(payload(h).isArray()).isTrue();
    assertThat(payload(h).size()).isEqualTo(Json.MAPPER.readTree(json).size());
    assertThat(work.grown)
        .containsExactly(Json.treeNeedUtf8(inner, 0, inner.length, json.length()) - b.length);
  }

  /**
   * In 'auto', only an object or a list is read as JSON: a large text that starts as another JSON
   * value (a quoted text, a number) stays text, with nothing counted.
   */
  @Test
  void autoReadsOnlyAnObjectOrAListAsJson() {
    for (String text :
        new String[] {"\"" + "x".repeat(100_000) + "\"", "12345" + " ".repeat(100_000), "  \"" + "y".repeat(100_000) + "\""}) {
      var work = new ReadLease();
      var memory = new Memory();
      var h = host("auto", 0, memory);
      assertThat(new MqttIn().receive(h, "auto", incoming(utf8(text), work))).isEqualTo(MqttShared.Delivery.TAKEN);
      assertThat(payload(h).isString()).as(text.substring(0, 8)).isTrue();
      assertThat(payload(h).asString()).isEqualTo(text);
      assertThat(work.grown).as("nothing counted").isEmpty();
      assertThat(memory.asked).isEmpty();
    }
  }

  /**
   * A body that is not UTF-8 is not text: never parsed from the bytes and nothing counted for a
   * value; it is passed on as binary, as before.
   */
  @Test
  void aBodyThatIsNotUtf8IsNotParsedFromTheBytes() {
    byte[] b = utf8("{\"d\":\"" + "x".repeat(100_000) + "\"}");
    b[50] = (byte) 0xFF;
    for (String as : new String[] {"auto", "json"}) {
      var memory = new Memory();
      var h = host(as, 0, memory);
      new MqttIn().receive(h, as, incoming(b, null));
      assertThat(memory.asked).as(as + ": nothing counted for a value").isEmpty();
      if (!h.emitted.isEmpty()) {
        assertThat(payload(h)).as(as + ": not a value").isNull();
      }
    }
  }

  /** JSON nested deeper than the mapper reads, parsed from the bytes in 'auto': dropped, as from the text. */
  @Test
  void jsonNestedTooDeepFromTheBytesIsDroppedAsFromTheText() {
    int deep = Json.MAX_NESTING_DEPTH + 5;
    // large once stripped, so it is parsed from the bytes: a long text inside the lists
    String text = "[".repeat(deep) + "\"" + "x".repeat(100_000) + "\"" + "]".repeat(deep);
    var memory = new Memory();
    var h = host("auto", 0, memory);
    assertThat(new MqttIn().receive(h, "auto", incoming(utf8(text), null))).isEqualTo(MqttShared.Delivery.DROPPED);
    assertThat(h.emitted).isEmpty();
    assertThat(memory.givenBack).isEqualTo(memory.asked);
  }

  /**
   * A large body read as 'json' whose parse from the bytes fails inside a text (it is cut short):
   * passed on as text, and what was asked for the value is given back.
   */
  @Test
  void aParseFromTheBytesThatFailsGivesBackWhatItAskedFor() {
    String text = "{\"a\":[1,2,3],\"d\":\"" + "x".repeat(100_000);
    var memory = new Memory();
    var h = host("json", 0, memory);
    assertThat(new MqttIn().receive(h, "json", incoming(utf8(text), null))).isEqualTo(MqttShared.Delivery.TAKEN);
    assertThat(payload(h).asString()).isEqualTo(text);
    assertThat(memory.asked).as("asked before the parse").hasSize(1);
    assertThat(memory.givenBack).as("given back when it failed").isEqualTo(memory.asked);
  }
}
