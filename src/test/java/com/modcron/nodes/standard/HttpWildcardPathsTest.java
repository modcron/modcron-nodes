// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.DraftInvalid;
import com.modcron.node.HttpReply;
import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Wildcard paths ({@code /api/*}) on HTTP In and HTTP Stream In: the rest on the message, which
 * node a request reaches, the paths refused, the clashes refused, and a proxy of a sub-path.
 */
class HttpWildcardPathsTest {
  StreamInRig rig;

  @AfterEach
  void stop() throws Exception {
    if (rig != null) rig.close();
  }

  static NodeHarness httpIn(String path) {
    return NodeHarness.of(HttpIn.class)
        .config(Map.of("path", path, "method", "GET", "reply", "accepted"))
        .start();
  }

  static String rest(NodeHarness h) {
    var p = h.next("out", Duration.ofSeconds(5)).payload();
    return p.has("pathRest") ? p.get("pathRest").asString() : null;
  }

  // ---- the rest on the message

  @Test
  void theRestHasItsLeadingSlashAndIsEmptyForTheBasePath() {
    try (NodeHarness h = httpIn("/api/*")) {
      assertThat(h.http("GET", "/api", "").status()).isEqualTo(202);
      assertThat(rest(h)).isEqualTo("");
      h.http("GET", "/api/orders/7", "");
      assertThat(rest(h)).isEqualTo("/orders/7");
    }
  }

  @Test
  void aTrailingSlashIsKept() {
    try (NodeHarness h = httpIn("/api/*")) {
      h.http("GET", "/api/", "");
      assertThat(rest(h)).isEqualTo("/");
      h.http("GET", "/api/orders/", "");
      assertThat(rest(h)).isEqualTo("/orders/");
    }
  }

  @Test
  void theRestKeepsItsEncodingThePathIsDecodedAndTheUrlComesWithIt() {
    try (NodeHarness h = httpIn("/api/*")) {
      h.http("GET", "/api/a%20b/c%3F?x=1", "");
      var p = h.next("out", Duration.ofSeconds(5)).payload();
      assertThat(p.get("pathRest").asString()).isEqualTo("/a%20b/c%3F");
      assertThat(p.get("path").asString()).isEqualTo("/api/a b/c?");
      assertThat(p.get("url").asString()).endsWith("/api/a%20b/c%3F?x=1");
      assertThat(p.get("query").get("x").asString()).isEqualTo("1");
    }
  }

  @Test
  void anExactPathCarriesNoRest() {
    try (NodeHarness h = httpIn("/api")) {
      h.http("GET", "/api", "");
      assertThat(rest(h)).isNull();
      assertThat(h.http("GET", "/api/x", "").status()).isEqualTo(404);
    }
  }

  @Test
  void anEncodedSlashIsRefused() {
    try (NodeHarness h = httpIn("/api/*")) {
      HttpReply r = h.http("GET", "/api/a%2Fb", "");
      assertThat(r.status()).isEqualTo(400);
      assertThat(h.poll("out", Duration.ofMillis(200))).isNull();
    }
  }

  @Test
  void aDotDotSegmentIsRefusedNeverNormalised() {
    try (NodeHarness h = httpIn("/api/*")) {
      for (String p :
          List.of(
              "/api/../secret", "/api/%2E%2E/secret", "/api/x/..", "/api/%2e%2e", "/api//x",
              "/api/./x")) {
        HttpReply r = h.http("GET", p, "");
        assertThat(r.status()).as(p).isEqualTo(400);
        assertThat(new String(r.body(), java.nio.charset.StandardCharsets.UTF_8))
            .contains("'..'");
      }
      assertThat(h.poll("out", Duration.ofMillis(200))).isNull();
    }
  }

  // ---- which node a request reaches (a real engine and a listener on a socket)

  StreamInRig in(String id, String path, String method) {
    return rig.node(id, "http-in", Map.of("path", path, "method", method, "reply", "accepted"))
        .sink(id + "-got")
        .wire(id, "out", id + "-got");
  }

  int get(String path) throws Exception {
    return rig.client
        .send(
            HttpRequest.newBuilder(URI.create(rig.listener.base() + path)).build(),
            HttpResponse.BodyHandlers.discarding())
        .statusCode();
  }

  static Message got(String node) throws InterruptedException {
    Message m = FilePagesFlowTest.Sink.of(node + "-got").poll(10, TimeUnit.SECONDS);
    assertThat(m).as("a message from " + node).isNotNull();
    return m;
  }

  static void nothing(String... nodes) {
    for (String n : nodes) assertThat(FilePagesFlowTest.Sink.of(n + "-got")).as(n).isEmpty();
  }

  @Test
  void anExactPathWinsOverAWildcardAndALongerPrefixOverAShorterOne() throws Exception {
    rig = new StreamInRig(null, null);
    in("all", "/*", "GET");
    in("api", "/api/*", "GET");
    in("orders", "/api/orders/*", "GET");
    in("special", "/api/orders/special", "GET");
    rig.deploy();

    assertThat(get("/api/orders/special")).isEqualTo(202);
    assertThat(got("special").payload().has("pathRest")).isFalse();
    nothing("all", "api", "orders");

    get("/api/orders/7");
    assertThat(got("orders").payload().get("pathRest").asString()).isEqualTo("/7");
    get("/api/orders");
    assertThat(got("orders").payload().get("pathRest").asString()).isEqualTo("");
    get("/api/other");
    assertThat(got("api").payload().get("pathRest").asString()).isEqualTo("/other");
    get("/apis"); // whole segments only: not under /api
    assertThat(got("all").payload().get("pathRest").asString()).isEqualTo("/apis");
    nothing("all", "api", "orders", "special");
  }

  @Test
  void theSameWildcardTwiceIsRefusedAtDeployInWords() throws Exception {
    rig = new StreamInRig(null, null);
    in("a", "/api/*", "GET");
    in("b", "/api/*/", "ANY");
    rig.engine.configure().putFlow(rig.flow());
    assertThatThrownBy(() -> rig.engine.configure().deploy("test"))
        .isInstanceOf(DraftInvalid.class)
        .satisfies(
            e ->
                assertThat(((DraftInvalid) e).problems().toString())
                    .contains("/api/*", "already used by another HTTP In node"));
  }

  @Test
  void httpStreamInProxiesASubPath() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxy(
            Map.of("path", "/p/*"),
            Map.of("url", rig.up, "pathFrom", "payload.pathRest"))
        .deploy();
    HttpResponse<InputStream> r =
        rig.client.send(
            HttpRequest.newBuilder(URI.create(rig.listener.base() + "/p/sized"))
                .timeout(Duration.ofSeconds(60))
                .build(),
            HttpResponse.BodyHandlers.ofInputStream());
    assertThat(r.statusCode()).isEqualTo(200);
    assertThat(r.headers().firstValue("content-length")).hasValue(Integer.toString(1 << 20));
    assertThat(StreamInRig.readAll(r.body())[0]).isEqualTo(Integer.toString(1 << 20));
  }

  // ---- the draft check

  static List<Problem> streamIn(String path, String method, Map<String, List<tools.jackson.databind.JsonNode>> others) {
    return new HttpStreamIn()
        .validate(new HttpStreamIn.Config(path, method, 30), HttpStreamInTest.draft(others, false));
  }

  static List<Problem> httpIn(String path, String method, Map<String, List<tools.jackson.databind.JsonNode>> others) {
    return new HttpIn()
        .validate(
            new HttpIn.Config(path, method, "accepted", 30), HttpStreamInTest.draft(others, false));
  }

  static tools.jackson.databind.JsonNode json(String s) {
    return HttpStreamInTest.json(s);
  }

  @Test
  void theSameWildcardOnHttpInAndHttpStreamInClashes() {
    var in = Map.of("http-in", List.of(json("{\"path\":\"/api/*\",\"method\":\"GET\"}")));
    assertThat(streamIn("/api/*", "GET", in))
        .singleElement()
        .satisfies(p -> assertThat(p.message()).contains("/api/*", "another HTTP In node", "GET"));
    var stream = Map.of("http-stream-in", List.of(json("{\"path\":\"api/*/\"}")));
    assertThat(httpIn("/api/*", "ANY", stream))
        .singleElement()
        .satisfies(p -> assertThat(p.message()).contains("another HTTP Stream In node"));
  }

  @Test
  void anExactPathAndAWildcardOrTwoPrefixesDoNotClash() {
    var in = Map.of("http-in", List.of(json("{\"path\":\"/api\",\"method\":\"GET\"}"),
        json("{\"path\":\"/api/orders/*\",\"method\":\"GET\"}")));
    assertThat(streamIn("/api/*", "GET", in)).isEmpty();
    assertThat(httpIn("/*", "GET", in)).isEmpty();
  }

  @Test
  void aWebSocketInPathHasNoWildcard() {
    var d = HttpStreamInTest.draft(Map.of(), false);
    assertThat(
            new WebSocketIn()
                .validate(
                    new WebSocketIn.Config("listen", "/live/*", null, null, null, null, null, null),
                    d))
        .singleElement()
        .satisfies(p -> assertThat(p.message()).contains("no wildcard", "exact path"));
    assertThat(
            new WebSocketIn()
                .validate(
                    new WebSocketIn.Config("listen", "/live", null, null, null, null, null, null),
                    d))
        .isEmpty();
  }

  @Test
  void aStarAnywhereButTheEndOrADotSegmentIsRefused() {
    for (String p : List.of("/api*", "/a/*/b", "/*/x", "/a/**")) {
      assertThat(httpIn(p, "GET", Map.of()))
          .as(p)
          .singleElement()
          .satisfies(x -> assertThat(x.message()).contains("may only end the path"));
    }
    for (String p : List.of("/a/../b/*", "/a//b", "/./a")) {
      assertThat(streamIn(p, "GET", Map.of()))
          .as(p)
          .singleElement()
          .satisfies(x -> assertThat(x.message()).contains("'..'"));
    }
    assertThat(httpIn("/a/*", "GET", Map.of())).isEmpty();
    assertThat(httpIn("/*", "GET", Map.of())).isEmpty();
    assertThat(httpIn("/", "GET", Map.of())).isEmpty();
    assertThat(httpIn("/a/", "GET", Map.of())).as("a trailing slash is no empty segment").isEmpty();
  }
}
