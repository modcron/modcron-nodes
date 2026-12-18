// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.spi.HttpListener;
import com.modcron.engine.stores.StoreRef;
import com.modcron.node.HttpHandler;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.PendingReply;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * The example docs/examples/callers-need-a-key.json loads, passes the draft check and works as its
 * README says: an admin adds a caller, the caller is let in with its record on payload.caller, a
 * caller without a key gets 401.
 */
class CallerKeysExampleTest {
  static final JsonMapper JSON = JsonMapper.builder().build();
  static final Path BUNDLE = Path.of("docs/examples/callers-need-a-key.json");

  /** The flows' HTTP listener, with the test as the client. */
  static final class Listener implements HttpListener {
    final Map<String, HttpHandler> routes = new ConcurrentHashMap<>();

    @Override
    public com.modcron.node.Registration register(Route route, HttpHandler handler) {
      routes.put(route.method() + " " + route.path(), handler);
      return () -> routes.remove(route.method() + " " + route.path(), handler);
    }

    HttpReply request(String method, String path, Map<String, List<String>> headers, String body)
        throws Exception {
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      String at = method + " " + path;
      while (!routes.containsKey(at) && System.nanoTime() < end) Thread.sleep(10);
      HttpHandler handler = routes.get(at);
      assertThat(handler).as("a listener on " + at).isNotNull();
      var answer = new CompletableFuture<HttpReply>();
      var done = new AtomicBoolean();
      handler.handle(
          new HttpRequest(
              method, path, Map.of(), headers, "application/json",
              body.getBytes(StandardCharsets.UTF_8)),
          new PendingReply() {
            public boolean send(HttpReply r) {
              if (!done.compareAndSet(false, true)) return false;
              answer.complete(r);
              return true;
            }

            public boolean isOpen() {
              return !done.get();
            }
          });
      return answer.get(60, TimeUnit.SECONDS);
    }
  }

  Engine engine;

  @AfterEach
  void stop() {
    if (engine != null) engine.close();
  }

  static String text(HttpReply r) {
    return new String(r.body(), StandardCharsets.UTF_8);
  }

  @Test
  void theExampleLoadsAndAnAdminAddsACallerWhoIsThenLetIn() throws Exception {
    JsonNode bundle = JSON.readTree(Files.readString(BUNDLE));
    assertThat(bundle.path("modcron").asString()).isEqualTo("flow/1");
    ObjectNode flowJson = (ObjectNode) bundle.get("flow").deepCopy();
    flowJson.put("namespaceId", "default");
    // a first script start may be slow on a busy test machine: only the test gives it longer
    for (JsonNode n : flowJson.withArray("nodes"))
      if (n.path("type").asString().equals("js-function"))
        ((ObjectNode) n.get("config")).put("timeoutMillis", JsTestLimits.GENEROUS_MILLIS);
    Flow flow = JSON.treeToValue(flowJson, Flow.class);

    Listener listener = new Listener();
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(HttpIn.class, JsFunction.class)
            .httpListener(listener)
            .build();
    engine.start();
    engine.configure().putFlow(flow);
    assertThat(
            engine.configure().check().problems().stream()
                .filter(p -> p.severity().name().equals("ERROR"))
                .toList())
        .isEmpty();
    engine.configure().deploy("test");

    // the first admin, added by hand (Settings › Stores in the server)
    String ns = "default";
    engine
        .stores()
        .store(StoreRef.parse("admins", ns), true)
        .put("admin-key-0123456789abcdef", JSON.readTree("{\"name\":\"Ops\"}"));

    String callerKey = "caller-key-0123456789abcdef";
    String add = "{\"key\":\"" + callerKey + "\",\"name\":\"Shop\",\"plan\":\"gold\"}";
    // without an admin key: 401, nothing added
    HttpReply refused = listener.request("POST", "/callers", Map.of(), add);
    assertThat(refused.status()).isEqualTo(401);
    assertThat(refused.headers().get("WWW-Authenticate")).isEqualTo("Bearer");
    // with one: added
    HttpReply added =
        listener.request(
            "POST",
            "/callers",
            Map.of("authorization", List.of("Bearer admin-key-0123456789abcdef")),
            add);
    assertThat(added.status()).as(text(added)).isEqualTo(200);
    assertThat(text(added)).contains("\"added\":\"Shop\"");
    // a key too short is refused in words
    HttpReply shortKey =
        listener.request(
            "POST",
            "/callers",
            Map.of("authorization", List.of("Bearer admin-key-0123456789abcdef")),
            "{\"key\":\"short\"}");
    assertThat(shortKey.status()).isEqualTo(400);

    // the new caller is let in, its record on payload.caller
    HttpReply orders =
        listener.request("GET", "/orders", Map.of("x-api-key", List.of(callerKey)), "");
    assertThat(orders.status()).as(text(orders)).isEqualTo(200);
    assertThat(JSON.readTree(text(orders)).toString()).isEqualTo("{\"hello\":\"Shop\",\"plan\":\"gold\"}");
    // anyone else is not
    assertThat(listener.request("GET", "/orders", Map.of(), "").status()).isEqualTo(401);
    assertThat(
            listener
                .request("GET", "/orders", Map.of("x-api-key", List.of("caller-key-unknown-000000")), "")
                .status())
        .isEqualTo(401);
  }
}
