// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * HTTP Request taking its method, path, query and headers from the message, as HTTP In and HTTP
 * Stream In put them: against our own server on this machine, which answers with what it received.
 */
class HttpRequestFromMessageTest {
  HttpServer server;
  String base;
  final List<String> seen = java.util.Collections.synchronizedList(new ArrayList<>());
  final AtomicInteger hits = new AtomicInteger();
  final HttpRequestNode node = new HttpRequestNode();

  @BeforeEach
  void start() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        ex -> {
          var h = ex.getRequestHeaders();
          StringBuilder sb = new StringBuilder();
          sb.append(ex.getRequestMethod()).append(' ').append(ex.getRequestURI().getRawPath());
          sb.append('|').append(ex.getRequestURI().getRawQuery());
          sb.append("|body=").append(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          for (String name : new java.util.TreeSet<>(h.keySet())) {
            sb.append('|').append(name.toLowerCase()).append('=').append(String.join(",", h.get(name)));
          }
          seen.add(sb.toString());
          boolean head = ex.getRequestMethod().equals("HEAD");
          ex.sendResponseHeaders(200, head ? -1 : 0);
          if (!head) ex.getResponseBody().close();
          ex.close();
        });
    server.createContext(
        "/dies",
        ex -> {
          hits.incrementAndGet();
          ex.getRequestBody().readAllBytes();
          ex.getHttpContext(); // no answer: the connection is closed under the caller
          ex.close();
        });
    server.start();
    base = "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  static HttpRequestNode.Config cfg(
      String method, String url, String body, String pathFrom, String queryFrom, String headersFrom) {
    return new HttpRequestNode.Config(
        method, url, null, body, null, 5, null, null, null, null, null, pathFrom, queryFrom, headersFrom);
  }

  String call(HttpRequestNode.Config c, String json) throws Exception {
    Outputs o = node.onMessage(TestMessage.of(json), new TestHost<>(c));
    assertThat(o.isError()).as(String.valueOf(o.errorWhat())).isFalse();
    assertThat(seen).isNotEmpty();
    return seen.getLast() + "|";
  }

  @ParameterizedTest
  @ValueSource(strings = {"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"})
  void theMethodComesFromThePayloadByDefault(String method) throws Exception {
    String line =
        call(
            cfg(HttpRequestNode.FROM_MESSAGE, base + "/echo", "{{payload.body}}", null, null, null),
            "{\"method\":\"" + method + "\",\"body\":\"hi\"}");
    assertThat(line).startsWith(method + " /echo|");
    boolean hasBody = !method.equals("GET") && !method.equals("HEAD");
    assertThat(line).contains(hasBody ? "|body=hi|" : "|body=|");
  }

  @Test
  void aMethodInLowerCaseIsAccepted() throws Exception {
    assertThat(call(cfg(HttpRequestNode.FROM_MESSAGE, base + "/echo", null, null, null, null), "{\"method\":\" delete \"}"))
        .startsWith("DELETE /echo|");
  }

  @Test
  void theMethodPathCanBeAnother() throws Exception {
    var c =
        new HttpRequestNode.Config(
            HttpRequestNode.FROM_MESSAGE, base + "/echo", null, null, null, 5, null, null, null, null,
            "payload.how", null, null, null);
    assertThat(call(c, "{\"method\":\"GET\",\"how\":\"PUT\"}")).startsWith("PUT /echo|");
  }

  @Test
  void aFixedMethodIsNotReadFromTheMessage() throws Exception {
    assertThat(call(cfg("GET", base + "/echo", null, null, null, null), "{\"method\":\"DELETE\"}"))
        .startsWith("GET /echo|");
  }

  @ParameterizedTest
  @ValueSource(strings = {"FETCH", "TRACE", "CONNECT", "GET /x", ""})
  void aMethodThatIsNotKnownIsRefusedInWordsAndNothingIsSent(String method) {
    assertThatThrownBy(
            () ->
                node.onMessage(
                    TestMessage.of("{\"method\":\"" + method + "\"}"),
                    new TestHost<>(cfg(HttpRequestNode.FROM_MESSAGE, base + "/echo", null, null, null, null))))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("payload.method")
        .hasMessageContaining("which this node does not send")
        .hasMessageContaining("GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS");
    assertThat(seen).isEmpty();
  }

  @Test
  void aMissingOrNotTextMethodIsRefusedInWords() {
    var host = new TestHost<>(cfg(HttpRequestNode.FROM_MESSAGE, base + "/echo", null, null, null, null));
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessage("The message has no method at payload.method.");
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"method\":5}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessage("The method at payload.method is not text.");
    assertThat(seen).isEmpty();
  }

  @Test
  void aLongUnknownMethodIsQuotedShort() {
    assertThatThrownBy(
            () ->
                node.onMessage(
                    TestMessage.of("{\"method\":\"" + "X".repeat(500) + "\"}"),
                    new TestHost<>(cfg(HttpRequestNode.FROM_MESSAGE, base + "/echo", null, null, null, null))))
        .hasMessageNotContaining("X".repeat(100));
  }

  @Test
  void headersPassThroughAndHopByHopOnesAreDropped() throws Exception {
    String json =
        "{\"method\":\"POST\",\"body\":\"x\",\"headers\":{"
            + "\"x-trace\":\"abc\",\"accept\":\"text/plain\",\"cookie\":\"a=1; b=2\","
            + "\"x-many\":[\"1\",\"2\"],\"x-num\":7,"
            + "\"connection\":\"close\",\"keep-alive\":\"timeout=5\",\"transfer-encoding\":\"chunked\","
            + "\"te\":\"trailers\",\"trailer\":\"x\",\"upgrade\":\"websocket\",\"proxy-authorization\":\"Basic zz\","
            + "\"proxy-connection\":\"close\",\"host\":\"elsewhere\",\"content-length\":\"999\","
            + "\"expect\":\"100-continue\",\"accept-encoding\":\"gzip\"}}";
    String line = call(cfg(HttpRequestNode.FROM_MESSAGE, base + "/echo", "{{payload.body}}", null, null, "payload.headers"), json);
    assertThat(line)
        .contains("|x-trace=abc|", "|accept=text/plain|", "|cookie=a=1; b=2|", "|x-many=1,2|", "|x-num=7");
    for (String gone :
        List.of("keep-alive", "transfer-encoding", "te=", "trailer", "proxy-", "accept-encoding", "expect")) {
      assertThat(line).as(gone).doesNotContain("|" + gone);
    }
    // the client's own Connection and Upgrade (for HTTP/2) are not the message's
    assertThat(line)
        .doesNotContain("connection=close")
        .doesNotContain("websocket")
        .doesNotContain("elsewhere")
        .doesNotContain("100-continue")
        .doesNotContain("Basic zz")
        .doesNotContain("gzip");
    assertThat(line).contains("|host=127.0.0.1:").contains("|content-length=1|");
  }

  @Test
  void headersAreNotTakenUnlessAskedFor() throws Exception {
    String line = call(cfg("GET", base + "/echo", null, null, null, null), "{\"headers\":{\"x-trace\":\"abc\"}}");
    assertThat(line).doesNotContain("x-trace");
  }

  @Test
  void aHeaderSetInTheSettingsOrTheBearerTokenReplacesTheOneFromTheMessage() throws Exception {
    var c =
        new HttpRequestNode.Config(
            "GET", base + "/echo", Map.of("X-Trace", "mine"), null, "tok", 5, null, null, null, null,
            null, null, null, "payload.headers");
    var host = new TestHost<>(c);
    host.secrets.put("tok", "s3cret");
    node.onMessage(
        TestMessage.of("{\"headers\":{\"x-trace\":\"theirs\",\"authorization\":\"Bearer theirs\"}}"), host);
    String line = seen.getLast() + "|";
    assertThat(line).contains("|x-trace=mine|").contains("|authorization=Bearer s3cret|");
    assertThat(line).doesNotContain("theirs");
  }

  @Test
  void headersThatAreNotAnObjectOrNotTextAreRefusedInWords() {
    var host = new TestHost<>(cfg("GET", base + "/echo", null, null, null, "payload.headers"));
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"headers\":\"x\"}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessage("The headers at payload.headers are not an object of names and values.");
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"headers\":{\"x\":{\"a\":1}}}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessage("The header 'x' at payload.headers is not text.");
    assertThat(seen).isEmpty();
  }

  @Test
  void aMessageWithNoHeadersSendsNone() throws Exception {
    assertThat(call(cfg("GET", base + "/echo", null, null, null, "payload.headers"), "{}")).startsWith("GET /echo|");
  }

  @Test
  void theQueryAndThePathAreAddedEncoded() throws Exception {
    String line =
        call(
            cfg("GET", base + "/echo?fixed=1", null, "payload.path", "payload.query", null),
            "{\"path\":\"\",\"query\":{\"q\":\"a b&c\",\"n\":3,\"tag\":[\"x\",\"y\"]}}");
    assertThat(line).startsWith("GET /echo|fixed=1&q=a%20b%26c&n=3&tag=x&tag=y|");
  }

  @Test
  void thePathIsAddedToTheEndOfTheUrlsPathPartByPart() throws Exception {
    var c = cfg("GET", base + "/v1/", null, "payload.path", null, null);
    assertThat(call(c, "{\"path\":\"/a b/c d/\"}")).startsWith("GET /v1/a%20b/c%20d/|");
    assertThat(call(c, "{\"path\":\"/\"}")).startsWith("GET /v1/|");
    assertThat(call(c, "{\"path\":\"/é%C3%A9\"}")).startsWith("GET /v1/%C3%A9%C3%A9|");
    assertThat(call(c, "{\"path\":\"/a%20b/c\"}")).startsWith("GET /v1/a%20b/c|");
    assertThat(call(c, "{\"path\":\"/100%/x\"}")).startsWith("GET /v1/100%25/x|");
    assertThat(call(c, "{\"path\":\"/a:b@c,d;e=f\"}")).startsWith("GET /v1/a:b@c,d;e=f|");
  }

  @ParameterizedTest
  @ValueSource(strings = {"/../x", "/a/../b", "/./a", "/a/..", "/%2e%2E/x", "/a/%2E", "/a%2F..%2Fb", "/a%2f/b", "/a%5c..", "/%5C"})
  void aPathThatCouldLeaveTheUrlsPathIsRefusedInWords(String path) {
    assertThatThrownBy(
            () ->
                node.onMessage(
                    TestMessage.of("{\"path\":\"" + path + "\"}"),
                    new TestHost<>(cfg("GET", base + "/v1", null, "payload.path", null, null))))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("which is refused");
    assertThat(seen).isEmpty();
  }

  @Test
  void aQueryThatIsNotAnObjectIsRefusedInWords() {
    assertThatThrownBy(
            () ->
                node.onMessage(
                    TestMessage.of("{\"query\":\"a=b\"}"),
                    new TestHost<>(cfg("GET", base + "/", null, null, "payload.query", null))))
        .hasMessage("The query at payload.query is not an object of names and values.");
  }

  @Test
  void aRequestThatMayHaveBeenReceivedIsNeverSentAgain() throws Exception {
    for (String method : List.of("POST", "PATCH", "PUT", "DELETE")) {
      hits.set(0);
      var host = new TestHost<>(cfg(HttpRequestNode.FROM_MESSAGE, base + "/dies", "x", null, null, null));
      assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"method\":\"" + method + "\"}"), host))
          .isInstanceOf(NodeError.class)
          .hasMessageContaining("The call failed");
      Thread.sleep(300);
      assertThat(hits.get()).as(method + " sent once").isEqualTo(1);
    }
  }

  @Test
  void aPostThatMayHaveBeenReceivedSaysSo() {
    var host = new TestHost<>(cfg(HttpRequestNode.FROM_MESSAGE, base + "/dies", "x", null, null, null));
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"method\":\"POST\"}"), host))
        .hasMessageContaining("may or may not have been carried out");
  }

  @Test
  void theDraftCheckKnowsTheChoiceAndTheMethods() {
    var draft = TestHost.draft(false, false, java.util.Set.of());
    assertThat(node.validate(cfg(HttpRequestNode.FROM_MESSAGE, "http://x", null, null, null, null), draft)).isEmpty();
    assertThat(node.validate(cfg("OPTIONS", "http://x", null, null, null, null), draft)).isEmpty();
    assertThat(node.validate(cfg("FETCH", "http://x", null, null, null, null), draft)).hasSize(1);
    assertThat(node.validate(cfg("GET", "http://x", null, "payload.path", "payload..q", "payload.headers"), draft))
        .singleElement()
        .satisfies(p -> assertThat(p.field()).isEqualTo("queryFrom"));
  }
}
