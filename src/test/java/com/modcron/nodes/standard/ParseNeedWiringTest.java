// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import java.net.http.HttpHeaders;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Transform json-parse and HTTP Request ask for what the parser holds while it reads a long text. */
class ParseNeedWiringTest {
  private static final String JSON = "{\"t\":\"" + "a".repeat(100_000) + "\"}";

  private final List<Long> asked = new ArrayList<>();

  private final NodeMemory memory =
      new NodeMemory() {
        @Override
        public MemoryLease reserve(long bytes) {
          asked.add(bytes);
          return new UnpackingCountTest.Recording(Long.MAX_VALUE);
        }

        @Override
        public MemoryLease reserve(long bytes, Duration wait) {
          return reserve(bytes);
        }
      };

  private static long need() {
    Json.Estimate e = Json.estimate(JSON);
    assertThat(Json.parseTransient(e)).isPositive();
    return e.tree() + Json.parseTransient(e);
  }

  private <C extends Record> TestHost<C> host(C config) {
    return new TestHost<>(config) {
      @Override
      public NodeMemory memory() {
        return memory;
      }
    };
  }

  @Test
  void transformJsonParseAsksForTheParsersShareToo() throws Exception {
    var config =
        Configs.build(
            Transform.Config.class,
            Map.of("operation", "json-parse", "sourcePath", "payload.text", "targetPath", "payload.text"));
    var payload = Json.MAPPER.createObjectNode().put("text", JSON);
    new Transform().onMessage(TestMessage.of(payload.toString()), host(config));
    assertThat(asked).containsExactly(need());
  }

  @Test
  void httpRequestAsksForTheParsersShareToo() throws Exception {
    var config =
        Configs.build(HttpRequestNode.Config.class, Map.of("method", "GET", "url", "http://localhost/"));
    HttpHeaders headers =
        HttpHeaders.of(Map.of("content-type", List.of("application/json")), (a, b) -> true);
    HttpResponse<?> response =
        (HttpResponse<?>)
            java.lang.reflect.Proxy.newProxyInstance(
                HttpResponse.class.getClassLoader(),
                new Class<?>[] {HttpResponse.class},
                (proxy, method, args) -> method.getName().equals("headers") ? headers : 200);
    new HttpRequestNode().result(
        TestMessage.of("{}"), response, JSON, config, host(config), "GET", false, true,
        new HttpRequestNode.AsText[] {null});
    assertThat(asked).containsExactly(need());
  }

  /** A streamed body's call cannot wait, so it asks for the value alone: the parser's share is left out. */
  @Test
  void httpRequestThatCannotWaitAsksForTheValueAlone() throws Exception {
    var config =
        Configs.build(HttpRequestNode.Config.class, Map.of("method", "GET", "url", "http://localhost/"));
    HttpHeaders headers =
        HttpHeaders.of(Map.of("content-type", List.of("application/json")), (a, b) -> true);
    HttpResponse<?> response =
        (HttpResponse<?>)
            java.lang.reflect.Proxy.newProxyInstance(
                HttpResponse.class.getClassLoader(),
                new Class<?>[] {HttpResponse.class},
                (proxy, method, args) -> method.getName().equals("headers") ? headers : 200);
    new HttpRequestNode().result(
        TestMessage.of("{}"), response, JSON, config, host(config), "POST", false, false,
        new HttpRequestNode.AsText[] {null});
    assertThat(asked).containsExactly(Json.treeEstimate(JSON));
  }

  /** With no room at once the answer stays text, and the node says so with the figure it asked for. */
  @Test
  void httpRequestThatCannotWaitAndHasNoRoomSaysTheAnswerIsText() throws Exception {
    var config =
        Configs.build(HttpRequestNode.Config.class, Map.of("method", "GET", "url", "http://localhost/"));
    HttpHeaders headers =
        HttpHeaders.of(Map.of("content-type", List.of("application/json")), (a, b) -> true);
    HttpResponse<?> response =
        (HttpResponse<?>)
            java.lang.reflect.Proxy.newProxyInstance(
                HttpResponse.class.getClassLoader(),
                new Class<?>[] {HttpResponse.class},
                (proxy, method, args) -> method.getName().equals("headers") ? headers : 200);
    var full =
        new TestHost<>(config) {
          @Override
          public NodeMemory memory() {
            return new NodeMemory() {
              @Override
              public MemoryLease reserve(long bytes) {
                throw new com.modcron.node.Overloaded("No room now.");
              }

              @Override
              public MemoryLease reserve(long bytes, Duration wait) {
                return reserve(bytes);
              }
            };
          }
        };
    HttpRequestNode.AsText[] why = {null};
    var out =
        new HttpRequestNode().result(
            TestMessage.of("{}"), response, JSON, config, full, "POST", false, false, why);
    assertThat(why[0]).isEqualTo(HttpRequestNode.AsText.NO_ROOM_AT_ONCE);
    assertThat(out.payload().get("body").asString()).isEqualTo(JSON);
    assertThat(why[0].words(response, JSON, JSON.length(), "POST"))
        .contains("as a value needs " + Sizes.words(Json.treeEstimate(JSON)) + " of working memory");
    assertThat(Sizes.words(Json.treeEstimate(JSON))).isNotEqualTo(Sizes.words(Json.parseNeed(JSON)));
  }
}
