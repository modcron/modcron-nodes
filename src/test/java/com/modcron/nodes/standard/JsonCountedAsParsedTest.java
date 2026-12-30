// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * The one rule, at each door that reads outside JSON: the working memory asked for a value is
 * counted from exactly the text the door parses. Sent with things around the JSON that the door may
 * or may not take off before it parses (JSON's whitespace, whitespace only {@link String#strip}
 * takes, a byte-order mark as a character and as UTF-8 bytes): when the door makes a value, it asked
 * for that value's count, once; when it passes the text on as text, it asked for no value (at most
 * the count of a text the scan stopped in at its first character, as the parse did).
 */
class JsonCountedAsParsedTest {
  static final String RECORDS = TriggerJsonValueReserveTest.RECORDS;
  static final long VALUE = Json.treeEstimate(RECORDS);
  static final JsonNode PARSED = Json.MAPPER.readTree(RECORDS);

  /** What goes around the records: the same before and after. */
  static List<String> around() {
    List<String> a = new ArrayList<>(List.of(" \t\r\n", "\uFEFF", JsonEstimateOdditiesTest.BOM_FROM_BYTES));
    a.addAll(List.of(JsonEstimateOdditiesTest.STRIPPED_ONLY));
    return a;
  }

  private final List<Runnable> stops = new ArrayList<>();

  @AfterEach
  void stop() {
    stops.forEach(Runnable::run);
  }

  /** The door's asks for one text and the payload it made of it. */
  private static void assertCountedAsParsed(String door, String a, List<Long> asked, JsonNode made) {
    String what = door + String.format(", U+%04X around the records", (int) a.charAt(0));
    assertThat(made).as(what + ": made something").isNotNull();
    if (made.isString()) {
      assertThat(asked).as(what + ": passed on as text, so no value asked for").allMatch(b -> b <= 64);
    } else {
      assertThat(made).as(what + ": the value of the records").isEqualTo(PARSED);
      assertThat(asked).as(what + ": parsed, so asked for exactly its count").containsExactly(VALUE);
    }
  }

  private static List<Long> bytes(TriggerJsonValueReserveTest.Recording memory) {
    return memory.asked.stream().map(TriggerJsonValueReserveTest.Recording.Ask::bytes).toList();
  }

  private static JsonNode last(TestHost<?> host, String field) {
    return ((Message) host.emitted.getLast()[1]).payload().get(field);
  }

  @Test
  void httpInCountsExactlyTheTextItParses() {
    int values = 0;
    for (String a : around()) {
      var memory = new TriggerJsonValueReserveTest.Recording();
      var host = TriggerJsonValueReserveTest.httpIn(memory);
      host.httpHandler.handle(
          TriggerJsonValueReserveTest.request(a + RECORDS + a, "application/json", true),
          new TestHost.Reply());
      JsonNode made = last(host, "body");
      assertCountedAsParsed("HTTP In", a, bytes(memory), made);
      if (!made.isString()) values++;
    }
    assertThat(values).as("JSON's own whitespace is parsed").isEqualTo(1);
  }

  @Test
  void httpStreamInCountsExactlyTheTextItParses() {
    int values = 0;
    for (String a : around()) {
      var memory = new TriggerJsonValueReserveTest.Recording();
      var host =
          new TestHost<>(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null)) {
            @Override
            public com.modcron.node.NodeMemory memory() {
              return memory;
            }
          };
      var node = new HttpStreamIn();
      node.start(host);
      stops.add(() -> node.stop(host));
      host.httpHandler.handle(
          TriggerJsonValueReserveTest.request(a + RECORDS + a, "application/json", true),
          new TestHost.Reply());
      JsonNode made = host.held.getLast().request().payload().get("body");
      assertCountedAsParsed("HTTP Stream In", a, bytes(memory), made);
      if (!made.isString()) values++;
    }
    assertThat(values).as("JSON's own whitespace is parsed").isEqualTo(1);
  }

  @Test
  void webSocketInCountsExactlyTheTextItParses() {
    for (String textAs : new String[] {null, "json"}) {
      int values = 0;
      for (String a : around()) {
        var memory = new TriggerJsonValueReserveTest.Recording();
        var node = new WebSocketIn();
        var host =
            new TestHost<>(TriggerJsonValueReserveTest.listen(textAs, null)) {
              @Override
              public com.modcron.node.NodeMemory memory() {
                return memory;
              }
            };
        node.start(host);
        stops.add(() -> node.stop(host));
        host.wsHandler.text(new WebSocketBusyTest.Client(), a + RECORDS + a);
        JsonNode made = last(host, "payload");
        assertCountedAsParsed("WebSocket In, Text as " + textAs, a, bytes(memory), made);
        if (!made.isString()) values++;
      }
      // it strips the message first: JSON's whitespace and what only strip takes are parsed
      assertThat(values).as("Text as " + textAs).isEqualTo(1 + JsonEstimateOdditiesTest.STRIPPED_ONLY.length);
    }
  }

  @Test
  void mqttInCountsExactlyTheTextItParses() {
    for (String as : new String[] {"json", "auto"}) {
      int values = 0;
      for (String a : around()) {
        var memory = new MqttJsonValueRoomTest.Memory();
        var host = MqttJsonValueRoomTest.host(as, 0, memory);
        new MqttIn().receive(host, as, MqttJsonValueRoomTest.incoming(a + RECORDS + a, 0));
        JsonNode made = last(host, "payload");
        List<Long> asked = new ArrayList<>(memory.asked);
        if (made.isString()) {
          // a large text that is not all ASCII has its own room asked for (MqttTextRoomTest)
          String text = made.asString();
          asked.remove((Long) new LargeText.Measure(text.length(), LargeText.wide(text)).building());
        }
        assertCountedAsParsed("MQTT In, as " + as, a, asked, made);
        if (!made.isString()) values++;
      }
      // auto strips the message first, as WebSocket In does; json parses it as it came
      assertThat(values)
          .as("as " + as)
          .isEqualTo(as.equals("auto") ? 1 + JsonEstimateOdditiesTest.STRIPPED_ONLY.length : 1);
    }
  }
}
