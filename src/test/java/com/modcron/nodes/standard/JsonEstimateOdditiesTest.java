// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * A JSON text the mapper reads into a value is counted as that value at every door that reads
 * outside JSON (HTTP In, HTTP Stream In, WebSocket In, MQTT In), whatever is around it: the count is
 * made from the very text the door parses, with the same mapper, so "the count gives up but the
 * parse succeeds" cannot happen. Fuzzed over what a sender can put around or inside the JSON: a
 * byte-order mark (as a character, and as UTF-8 bytes turned into text as the doors turn them),
 * JSON's own whitespace, the whitespace {@link String#strip} takes and JSON does not (WebSocket In
 * strips its message), comments (the mapper takes none), trailing text, duplicate names, nesting up
 * to the limit and one past it, long numbers, escapes. A text the mapper refuses costs no more than
 * what the parse builds before it stops: nothing new is refused for a text passed on as text.
 */
class JsonEstimateOdditiesTest {

  /** Characters {@link String#strip} takes that JSON's whitespace does not. */
  static final String[] STRIPPED_ONLY = {
    "\u000B", "\u000C", "\u001C", "\u001D", "\u001E", "\u001F", "\u1680", "\u2000", "\u2006",
    "\u2008", "\u200A", "\u2028", "\u2029", "\u205F", "\u3000"
  };

  /** The byte-order mark as a door turns the UTF-8 bytes of a message into text. */
  static final String BOM_FROM_BYTES =
      MqttIn.utf8(new byte[] {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF});

  static final String[] PREFIXES = prefixes();
  static final String[] SUFFIXES = {
    "", " \n", "\u000B", "\u3000", "\uFEFF", "/* c */", "// c", " x", " 1", ",", "]"
  };

  private static String[] prefixes() {
    List<String> p = new ArrayList<>(List.of("", " \t\r\n", "\uFEFF", BOM_FROM_BYTES, "\uFEFF ",
        " \uFEFF", "/* c */", "// c\n", "#", "\u00A0", "\u0000"));
    p.addAll(Arrays.asList(STRIPPED_ONLY));
    p.add("\u000B \u3000\n");
    return p.toArray(String[]::new);
  }

  /** How each door reads a text it was sent, and so what it must count. */
  enum Door {
    HTTP_IN,
    WEBSOCKET_IN_AUTO,
    WEBSOCKET_IN_JSON,
    MQTT_IN_AUTO,
    MQTT_IN_JSON;

    /** The text this door parses, or null when it does not read this text as JSON. */
    String read(String sent) {
      return switch (this) {
        case HTTP_IN -> sent; // HTTP Stream In parses a whole body as HTTP In does
        case WEBSOCKET_IN_AUTO, WEBSOCKET_IN_JSON -> {
          String mode = this == WEBSOCKET_IN_AUTO ? "auto" : "json";
          String read = WebSocketIn.readText(sent, mode);
          yield WebSocketIn.readsAsJson(read, mode) ? read : null;
        }
        case MQTT_IN_AUTO -> { // MqttIn.describe: stripped, read as JSON when it looks like it
          String read = sent.strip();
          yield read.startsWith("{") || read.startsWith("[") ? read : null;
        }
        case MQTT_IN_JSON -> sent;
      };
    }

    /** What this door asks for before it parses {@code read}, as its code asks. */
    long asks(String read) {
      if (this == MQTT_IN_AUTO || this == MQTT_IN_JSON) {
        // counted when large and it starts as JSON, else parsed uncounted: MqttIn.parseBytes from
        // the bytes (the whole need, as at QoS 1 and 2 with no read's reservation to grow), the
        // text's way (MqttIn.parseCounted) for a zero byte in the first four
        if (read.length() < Json.RESERVE_FROM || !MqttIn.startsAsJson(read)) return 0;
        if (read.substring(0, 4).indexOf('\u0000') >= 0) return Json.treeNeed(read);
        byte[] b = read.getBytes(StandardCharsets.UTF_8);
        return Json.treeNeedUtf8(b, 0, b.length, read.length());
      }
      return Json.treeNeed(read);
    }

    /** What 0.17.3 asked for the same text (WebSocket In counted the text as it came). */
    long askedBefore(String sent) {
      if (this == MQTT_IN_AUTO || this == MQTT_IN_JSON) { // the value alone, from the text it parsed
        String read = read(sent);
        return read == null || read.length() < Json.RESERVE_FROM || !MqttIn.startsAsJson(read) ? 0 : Json.treeEstimate(read);
      }
      return read(sent) == null ? 0 : Json.treeNeed(sent);
    }
  }

  static boolean parses(String text) {
    try {
      Json.MAPPER.readTree(text);
      return true;
    } catch (RuntimeException e) {
      return false;
    }
  }

  /** A random JSON value of about {@code chars} characters, with the oddities a parser takes. */
  static String body(Random r, int chars) {
    StringBuilder b = new StringBuilder(chars + 1024).append('[');
    for (int n = 0; b.length() < chars; n++) {
      if (n > 0) b.append(',');
      value(r, b, 1 + r.nextInt(3), 1);
    }
    return b.append(']').toString();
  }

  /** One value at {@code level} lists or objects deep, {@code depth} more allowed. */
  private static void value(Random r, StringBuilder b, int depth, int level) {
    switch (r.nextInt(depth > 0 ? 12 : 8)) {
      case 0 -> b.append(r.nextInt(100));
      case 1 -> b.append(r.nextLong());
      case 2 -> b.append("1".repeat(20 + r.nextInt(980))); // a BigInteger, up to the mapper's limit
      case 3 -> b.append(r.nextInt(1_000_000)).append('.').append(r.nextInt(1000)).append(r.nextBoolean() ? "e300" : "");
      case 4 -> b.append('"').append("ab".repeat(r.nextInt(20))).append('"');
      case 5 -> b.append("\"\\u4e2d\\n\\\"\\ud83d\\ude00\u20ac\""); // escapes, a pair, a wide one
      case 6 -> b.append(r.nextBoolean() ? "true" : "null");
      case 7 -> b.append("{}");
      case 8 -> { // duplicate names: the value keeps the last
        b.append("{\"a\":");
        value(r, b, depth - 1, level + 1);
        b.append(",\"a\":");
        value(r, b, depth - 1, level + 1);
        b.append('}');
      }
      case 9 -> { // as deep as the mapper reads, or nearly
        int d = Json.MAX_NESTING_DEPTH - level - r.nextInt(3);
        b.append("[".repeat(d)).append(r.nextInt(9)).append("]".repeat(d));
      }
      case 10 -> {
        b.append("{\"i\":").append(r.nextInt(10)).append(",\"v\":");
        value(r, b, depth - 1, level + 1);
        b.append('}');
      }
      default -> {
        b.append(" [ ");
        value(r, b, depth - 1, level + 1);
        b.append(" , ");
        value(r, b, depth - 1, level + 1);
        b.append(" ] ");
      }
    }
  }

  /**
   * Every text a door parses into a value is counted as that value (at least as the body alone
   * counts, the measured test below holds that to the real value); every text it does not is
   * counted no higher than 0.17.3 counted it, or than what the parse builds before it stops.
   */
  @Test
  void everyTextADoorParsesIsCountedAsItsValueAndNoTextItRefusesIsCountedHigher() {
    Random r = new Random(0x0dd17e5L);
    int checked = 0;
    int parsedAround = 0;
    for (int round = 0; round < 6; round++) {
      String body = body(r, (int) HttpIn.PARSE_RESERVE_FROM + r.nextInt(64 * 1024));
      assertThat(parses(body)).as("the body alone is JSON").isTrue();
      long value = Json.treeEstimate(body);
      for (String prefix : PREFIXES) {
        for (String suffix : SUFFIXES) {
          String sent = prefix + body + suffix;
          for (Door door : Door.values()) {
            String read = door.read(sent);
            String what = door + " " + show(prefix) + "…" + show(suffix);
            checked++;
            if (read != null && parses(read)) {
              if (!prefix.isEmpty() || !suffix.isEmpty()) parsedAround++;
              assertThat(door.asks(read)).as(what + ": parsed, so counted as the value").isGreaterThanOrEqualTo(value);
            } else {
              long asks = read == null ? 0 : door.asks(read);
              long before = door.askedBefore(sent);
              assertThat(asks)
                  .as(what + ": not a value, so no more than before or than the parse builds")
                  .isLessThanOrEqualTo(Math.max(before, value + 1024));
            }
          }
        }
      }
    }
    assertThat(checked).isEqualTo(6 * PREFIXES.length * SUFFIXES.length * Door.values().length);
    assertThat(parsedAround).as("oddities the doors do parse are in the set").isGreaterThan(100);
  }

  /**
   * A byte-order mark is not JSON to the mapper reading a text, to the count and the parse alike:
   * the text stays text at every door, with nothing asked for a value. (Read from bytes, the mapper
   * would skip it; no door parses bytes, and the doors keep the mark when they make the text.)
   */
  @Test
  void aByteOrderMarkIsNotJsonToTheCountOrTheParseAndTheTextStaysText() {
    String body = TriggerJsonSmallHeapMain.json("records", 128 * 1024);
    for (String sent : new String[] {"\uFEFF" + body, BOM_FROM_BYTES + body}) {
      assertThat(sent.charAt(0)).isEqualTo('\uFEFF');
      assertThat(parses(sent)).isFalse();
      assertThat(Json.treeEstimate(sent)).isEqualTo(64); // stops at once, as the parse does
      for (Door door : Door.values()) {
        String read = door.read(sent);
        assertThat(read == null || !parses(read)).as(door + " parses no value").isTrue();
      }
    }
    // the mapper does skip it in bytes: a door that ever parses bytes must count bytes the same way
    assertThat(Json.MAPPER.readTree(("\uFEFF" + body).getBytes(StandardCharsets.UTF_8)).size())
        .isEqualTo(Json.MAPPER.readTree(body).size());
  }

  /** The heap in use after the collector has run, as near as a test can tell. */
  private static long used() {
    Runtime rt = Runtime.getRuntime();
    for (int i = 0; i < 4; i++) System.gc();
    return rt.totalMemory() - rt.freeMemory();
  }

  /** What the value read from {@code text} holds, measured: the least of three reads. */
  private static long measured(String text) {
    long least = Long.MAX_VALUE;
    for (int i = 0; i < 3; i++) {
      long before = used();
      Object value = Json.MAPPER.readTree(text);
      long held = used() - before;
      if (value.hashCode() == 42) held++; // keeps the value reachable until measured
      least = Math.min(least, held);
    }
    return least;
  }

  /**
   * The count against the value as measured, for each shape the fuzz draws from, sent with each
   * kind of thing around it that a door still parses: never under half of it (measured, JDK 27: 0.67
   * for one long text, the parser's buffer counted with it; 1.2 to 4.5 for the others, the count
   * holding the engine's copies of lists and objects).
   */
  @Test
  void theCountIsAtLeastHalfOfTheValueAsMeasuredWhateverIsAroundIt() {
    int size = 2 << 20;
    String[] shapes = {
      TriggerJsonSmallHeapMain.json("records", size),
      TriggerJsonSmallHeapMain.json("text", size),
      TransformSmallHeapMain.list(size, "[[1]]"),
      TransformSmallHeapMain.list(size, "{}"),
      TransformSmallHeapMain.list(size, "\"ab\""),
      TransformSmallHeapMain.list(size, "1".repeat(999)),
      TransformSmallHeapMain.list(size, "1.5e300"),
      TransformSmallHeapMain.list(size, "{\"a\":1,\"a\":2,\"a\":3}"),
      TransformSmallHeapMain.list(size, "[".repeat(198) + "1" + "]".repeat(198)),
      TransformSmallHeapMain.list(size, "\"\\u4e2d\\u4e2d\""),
      body(new Random(7), size)
    };
    String[] around = {"", " \n", "\u000B", "\u3000 ", "\u001C"};
    for (String shape : shapes) {
      long real = measured(shape);
      for (String a : around) {
        String sent = a + shape + a;
        for (Door door : Door.values()) {
          String read = door.read(sent);
          if (read == null || !parses(read)) continue;
          assertThat(door.asks(read))
              .as(door + " " + show(a) + " " + shape.substring(0, 12) + "… measured " + real)
              .isGreaterThanOrEqualTo(real / 2);
        }
      }
    }
  }

  private static String show(String s) {
    StringBuilder b = new StringBuilder();
    for (char c : s.toCharArray()) {
      b.append(c >= 0x20 && c < 0x7F ? String.valueOf(c) : String.format("\\u%04X", (int) c));
    }
    return b.toString();
  }
}
