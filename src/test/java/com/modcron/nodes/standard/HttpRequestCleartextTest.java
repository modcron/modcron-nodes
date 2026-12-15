// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Outputs;
import java.io.InputStream;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP Request to a plain http:// address speaks HTTP/1.1 and never offers an upgrade, so a server
 * that closes the connection on an upgrade offer (Node.js servers that listen for upgrades, such as
 * Node-RED) answers: a call answered as a message, an answer as a stream, a body from a stream
 * answered as a message or as a stream. https:// is left to agree on its version (HTTP/2 where the
 * server offers it).
 */
class HttpRequestCleartextTest {
  UpgradeClosingServer server;
  StreamInRig rig;
  final HttpRequestNode node = new HttpRequestNode();

  @BeforeEach
  void start() throws Exception {
    server = new UpgradeClosingServer();
  }

  @AfterEach
  void stop() throws Exception {
    if (rig != null) rig.close();
    server.close();
  }

  static HttpRequestNode.Config config(String method, String url, String body, String answerAs) {
    return new HttpRequestNode.Config(
        method, url, Map.of(), body, null, 10, null, null, null, answerAs);
  }

  @Test
  void aGetToPlainHttpIsAnsweredByAServerThatClosesOnAnUpgradeOffer() throws Exception {
    Outputs o =
        node.onMessage(
            TestMessage.of("{}"),
            new TestHost<>(config("GET", server.base() + "/webhooks/a", null, null)));
    assertThat(o.isError()).isFalse();
    var p = o.emissions().getFirst().message().payload();
    assertThat(p.get("status").asInt()).isEqualTo(200);
    assertThat(p.get("body").asString()).startsWith("HTTP/1.1 0 ");
    assertThat(server.closedOnUpgrade.get()).isZero();
    assertThat(server.answered).containsExactly("GET /webhooks/a HTTP/1.1");
  }

  @Test
  void aPostToPlainHttpIsAnsweredByAServerThatClosesOnAnUpgradeOffer() throws Exception {
    Outputs o =
        node.onMessage(
            TestMessage.of("{\"id\":7}"),
            new TestHost<>(config("POST", server.base() + "/webhooks/b", "{\"id\":{{payload.id}}}", null)));
    assertThat(o.isError()).isFalse();
    var p = o.emissions().getFirst().message().payload();
    assertThat(p.get("status").asInt()).isEqualTo(200);
    assertThat(p.get("body").asString()).startsWith("HTTP/1.1 8 ");
    assertThat(server.closedOnUpgrade.get()).isZero();
    assertThat(server.answered).containsExactly("POST /webhooks/b HTTP/1.1");
  }

  @Test
  void anAnswerAsAStreamFromPlainHttpComesFromAServerThatClosesOnAnUpgradeOffer() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxy(Map.of(), Map.of("url", server.base() + "{{{payload.headers.x-up}}}")).deploy();
    HttpResponse<InputStream> r = rig.get("/c");
    assertThat(r.statusCode()).isEqualTo(200);
    assertThat(new String(r.body().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8))
        .startsWith("HTTP/1.1 0 ");
    assertThat(server.closedOnUpgrade.get()).isZero();
    assertThat(server.answered).containsExactly("GET /c HTTP/1.1");
  }

  @Test
  void aBodyFromAStreamToPlainHttpIsAnsweredByAServerThatClosesOnAnUpgradeOffer() throws Exception {
    rig = new StreamInRig(null, null);
    rig.node("h", "http-stream-in", Map.of("path", "/up", "method", "POST", "bodyAs", "stream"))
        .node("send", "http-request", Map.of("url", server.base() + "/sink", "method", "POST"))
        .node("say", "stream", Map.of("contentFrom", "payload-text", "textPath", "payload.body"))
        .sink("done")
        .sink("error")
        .wire("h", "done", "done")
        .wire("send", "out", "say")
        .wire("send", "error", "error")
        .pipe("h", "body", "send", "body")
        .pipe("say", "stream", "h", "reply")
        .deploy();
    long n = 1L << 20;
    String[] r = rig.post(n);
    assertThat(r[0]).isEqualTo("200");
    assertThat(r[1]).isEqualTo("HTTP/1.1 " + n + " " + StreamInRig.randomSha(n));
    assertThat(server.closedOnUpgrade.get()).isZero();
    assertThat(server.answered).containsExactly("POST /sink HTTP/1.1");
  }

  @Test
  void aBodyFromAStreamAnsweredAsAStreamFromPlainHttpToo() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/sink", Map.of(), true, Map.of("url", server.base() + "/sink")).deploy();
    long n = 1L << 20;
    String[] r = rig.post(n);
    assertThat(r[0]).isEqualTo("200");
    assertThat(r[1]).isEqualTo("HTTP/1.1 " + n + " " + StreamInRig.randomSha(n));
    assertThat(server.closedOnUpgrade.get()).isZero();
    assertThat(server.answered).containsExactly("POST /sink HTTP/1.1");
  }

  @Test
  void plainHttpIsAskedForAsHttp11AndHttpsIsLeftToAgreeOnItsVersion() throws Exception {
    var host = new TestHost<>(config("GET", "http://example.invalid/", null, null));
    for (String url : new String[] {"http://example.invalid/a", "HTTP://example.invalid/b"}) {
      var p = HttpRequestNode.prepare(TestMessage.of("{}"), config("GET", url, null, null), host, false);
      assertThat(p.builder().build().version()).as(url).hasValue(HttpClient.Version.HTTP_1_1);
    }
    for (String url : new String[] {"https://example.invalid/a", "HTTPS://example.invalid/b"}) {
      var p = HttpRequestNode.prepare(TestMessage.of("{}"), config("GET", url, null, null), host, false);
      // not forced: the client's own (HTTP/2 by default), agreed in the TLS handshake (ALPN)
      assertThat(p.builder().build().version()).as(url).isEmpty();
    }
  }
}
