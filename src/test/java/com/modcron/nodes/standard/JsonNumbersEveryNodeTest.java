// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;

/**
 * Every node that reads JSON from outside keeps a number too large for a 64-bit float as the text
 * of its digits and says so in its log: one line a minute, the next counting what came in between.
 */
class JsonNumbersEveryNodeTest {

  /** A node of its own, at one place where it reads JSON: what the flow gets for this text. */
  interface Reader {
    JsonNode read(String json) throws Exception;
  }

  /** One such place; {@link #host} has what its node logs. */
  abstract static class Place {
    TestHost<?> host;

    abstract Reader start() throws Exception;

    void stop() {}

    <C extends Record> TestHost<C> on(C config) {
      var h = new TestHost<>(config);
      host = h;
      return h;
    }

    JsonNode emitted(String field) {
      return ((Message) host.emitted.getLast()[1]).payload().get(field);
    }
  }

  private static final Instant NOON = Instant.parse("2026-12-05T12:00:00Z");

  private static final String SMALL = "[1e400,-1e400,1.5]";

  /** Over the size from which a node reserves memory for the value and may read the bytes. */
  private static final String LARGE = "[1e400,-1e400,\"" + "x".repeat(100_000) + "\"]";

  static Stream<Named<Place>> places() {
    return Stream.of(
        Named.of("HTTP In", new Place() {
          @Override
          Reader start() {
            var h = on(new HttpIn.Config("/in", "POST", "accepted", null));
            new HttpIn().start(h);
            return json -> {
              h.httpHandler.handle(
                  TriggerJsonValueReserveTest.request(json, "application/json", true),
                  new TestHost.Reply());
              return emitted("body");
            };
          }
        }),
        Named.of("HTTP Stream In", new Place() {
          private final HttpStreamIn node = new HttpStreamIn();

          @Override
          Reader start() {
            var h = on(new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null));
            node.start(h);
            return json -> {
              h.httpHandler.handle(
                  TriggerJsonValueReserveTest.request(json, "application/json", true),
                  new TestHost.Reply());
              return h.held.getLast().request().payload().get("body");
            };
          }

          @Override
          @SuppressWarnings("unchecked")
          void stop() {
            node.stop((TestHost<HttpStreamIn.Config>) host);
          }
        }),
        webSocketIn("auto"),
        webSocketIn("json"),
        mqttIn("auto"),
        mqttIn("json"),
        Named.of("Transform", new Place() {
          @Override
          Reader start() {
            var h = on(new Transform.Config("json-parse", "payload.v", null, null, null));
            var node = new Transform();
            return json ->
                AttachmentFromLeaseTest.only(node.onMessage(withText(json), h)).payload().get("v");
          }
        }),
        Named.of("Attachments", new Place() {
          @Override
          Reader start() {
            var h =
                on(
                    FactsTest.JSON.convertValue(
                        Map.of(
                            "operation", "to-payload", "name", "a", "as", "json", "into", "payload.v"),
                        Attachments.Config.class));
            var node = new Attachments();
            return json -> {
              var in =
                  TestMessage.of("{}")
                      .withAttachment("a", "application/json", json.getBytes(StandardCharsets.UTF_8));
              return AttachmentFromLeaseTest.only(node.onMessage(in, h)).payload().get("v");
            };
          }
        }),
        Named.of("HTTP Request", new Place() {
          private HttpServer server;
          private volatile String answer;

          @Override
          Reader start() throws Exception {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext(
                "/",
                ex -> {
                  byte[] b = answer.getBytes(StandardCharsets.UTF_8);
                  ex.getResponseHeaders().add("Content-Type", "application/json");
                  ex.sendResponseHeaders(200, b.length);
                  ex.getResponseBody().write(b);
                  ex.close();
                });
            server.start();
            var h =
                on(
                    new HttpRequestNode.Config(
                        "GET", "http://127.0.0.1:" + server.getAddress().getPort() + "/", null, null,
                        null, 10, null, null, null, null, null, null, null, null, null, null, null));
            var node = new HttpRequestNode();
            return json -> {
              answer = json;
              return AttachmentFromLeaseTest.only(node.onMessage(TestMessage.of("{}"), h))
                  .payload()
                  .get("body");
            };
          }

          @Override
          void stop() {
            server.stop(0);
          }
        }));
  }

  private static Message withText(String json) {
    return TestMessage.of("{\"v\":" + TestMessage.JSON.writeValueAsString(json) + "}");
  }

  private static Named<Place> webSocketIn(String as) {
    return Named.of("WebSocket In, Text as " + as, new Place() {
      private final WebSocketIn node = new WebSocketIn();

      @Override
      Reader start() {
        var h = on(TriggerJsonValueReserveTest.listen(as, null));
        node.start(h);
        return json -> {
          h.wsHandler.text(new WebSocketBusyTest.Client(), json);
          return emitted("payload");
        };
      }

      @Override
      @SuppressWarnings("unchecked")
      void stop() {
        node.stop((TestHost<WebSocketIn.Config>) host);
      }
    });
  }

  private static Named<Place> mqttIn(String as) {
    return Named.of("MQTT In, Payload as " + as, new Place() {
      @Override
      Reader start() {
        var h = on(new MqttIn.Config(null, "plant/a", 0, as, null));
        var node = new MqttIn();
        return json -> {
          node.receive(h, as, MqttJsonValueRoomTest.incoming(json, 0));
          return emitted("payload");
        };
      }
    });
  }

  @ParameterizedTest
  @MethodSource("places")
  void keepsTheDigitsAndLogsOnceAMinute(Place place) throws Exception {
    Reader node = place.start();
    try {
      place.host.clock = Clock.fixed(NOON, ZoneOffset.UTC);
      for (String json : List.of(SMALL, LARGE)) {
        JsonNode value = node.read(json);
        assertThat(value.isArray()).as("read as a value").isTrue();
        assertThat(value.get(0).isString()).as("the number is a text").isTrue();
        assertThat(value.get(0).asString()).isEqualTo("1e400");
        assertThat(value.get(1).asString()).isEqualTo("-1e400");
      }
      String line = "warn: Kept as text, too large for a decimal value: 2 numbers, the first 1e400";
      assertThat(kept(place)).as("two reads in one minute").containsExactly(line);
      place.host.clock = Clock.fixed(NOON.plus(Duration.ofMinutes(1)), ZoneOffset.UTC);
      node.read(SMALL.replace("1e400", "2e400"));
      assertThat(kept(place))
          .containsExactly(
              line, line.replace("1e400", "2e400") + " (and 2 more since the last line)");
    } finally {
      place.stop();
    }
  }

  /** MQTT In reads a large body from its bytes, but one of few enough characters from its text. */
  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"auto", "json"})
  void mqttInLogsForALargeBodyItReadsFromItsText(String as) {
    String json = "[1e400,\"" + "\u00e9".repeat(40_000) + "\"]"; // two bytes a character
    byte[] body = json.getBytes(StandardCharsets.UTF_8);
    assertThat((long) body.length).isGreaterThan(Json.RESERVE_FROM);
    assertThat((long) json.length()).isLessThan(Json.RESERVE_FROM);
    var host = new TestHost<>(new MqttIn.Config(null, "plant/a", 0, as, null));
    new MqttIn().receive(host, as, new MqttShared.Incoming("plant/a", body, 0, false, false));
    JsonNode value = ((Message) host.emitted.getLast()[1]).payload().get("payload");
    assertThat(value.isArray()).isTrue();
    assertThat(value.get(0).asString()).isEqualTo("1e400");
    assertThat(host.logLines.stream().filter(l -> l.contains("Kept as text"))).hasSize(1);
  }

  private static List<String> kept(Place place) {
    return place.host.logLines.stream().filter(l -> l.contains("Kept as text")).toList();
  }
}
