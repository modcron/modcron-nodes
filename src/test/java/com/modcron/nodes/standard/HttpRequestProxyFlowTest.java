// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * The proxy, on a real engine against our own upstream: HTTP Stream In (any method) → HTTP Request
 * (method, path, query and headers from the message, the answer as a stream) → the stream reply.
 * What the upstream received is what the client sent, minus the headers that belong to one
 * connection.
 */
class HttpRequestProxyFlowTest {
  StreamInRig rig;

  @AfterEach
  void stop() throws Exception {
    if (rig != null) rig.close();
  }

  void deploy() throws Exception {
    rig = new StreamInRig(null, null);
    rig.node("h", "http-stream-in", Map.of("path", "/p", "method", "ANY", "waitSeconds", 60))
        .node(
            "send",
            "http-request",
            Map.of(
                "url", rig.up + "/seen",
                "method", "From the message",
                "body", "{{payload.body}}",
                "pathFrom", "payload.path",
                "queryFrom", "payload.query",
                "headersFrom", "payload.headers",
                "answerAs", "stream"))
        .sink("done")
        .sink("error")
        .wire("h", "out", "send")
        .wire("h", "done", "done")
        .wire("send", "error", "error")
        .pipe("send", "stream", "h", "reply")
        .deploy();
  }

  JsonNode ask(String method, String body, String... headers) throws Exception {
    var b =
        HttpRequest.newBuilder(URI.create(rig.listener.base() + "/p?q=a%20b&n=1"))
            .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body))
            .timeout(Duration.ofSeconds(30));
    for (int i = 0; i < headers.length; i += 2) b.header(headers[i], headers[i + 1]);
    HttpResponse<String> r = rig.client.send(b.build(), HttpResponse.BodyHandlers.ofString());
    assertThat(r.statusCode()).isEqualTo(200);
    assertThat(r.headers().firstValue("x-upstream")).hasValue("yes");
    return Json.MAPPER.readTree(r.body());
  }

  @Test
  void theMethodQueryAndHeadersArriveAsTheClientSentThem() throws Exception {
    deploy();
    for (String method : new String[] {"GET", "POST", "PUT", "PATCH", "DELETE"}) {
      boolean hasBody = !method.equals("GET");
      JsonNode seen =
          ask(method, hasBody ? "{\"a\":1}" : null, "X-Trace", "abc", "Accept", "application/json", "Keep-Alive", "timeout=5");
      assertThat(seen.get("method").asString()).as(method).isEqualTo(method);
      assertThat(seen.get("query").asString().split("&")).containsExactlyInAnyOrder("q=a%20b", "n=1");
      assertThat(seen.get("path").asString()).isEqualTo("/seen/p");
      assertThat(seen.get("body").asString()).isEqualTo(hasBody ? "{\"a\":1}" : "");
      JsonNode h = seen.get("headers");
      assertThat(h.get("x-trace").asString()).isEqualTo("abc");
      assertThat(h.get("accept").asString()).isEqualTo("application/json");
      assertThat(h.has("keep-alive")).as("hop-by-hop dropped").isFalse();
      assertThat(h.get("host").asString()).isEqualTo(rig.up.substring("http://".length()));
    }
  }

  @Test
  void aMethodThisNodeDoesNotSendIsAnErrorInWordsAndTheSenderIsAnswered() throws Exception {
    deploy();
    long t0 = System.nanoTime();
    var r =
        rig.client.send(
            HttpRequest.newBuilder(URI.create(rig.listener.base() + "/p"))
                .method("TRACE", HttpRequest.BodyPublishers.noBody())
                .timeout(Duration.ofSeconds(30))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    // the node that feeds the reply failed before it made a stream: the sender is told 502 at once,
    // not left to wait out the time (its wait here is 60 s)
    assertThat(r.statusCode()).isEqualTo(502);
    assertThat((System.nanoTime() - t0) / 1_000_000).as("answered at once, not after the wait").isLessThan(30_000);
    assertThat(HttpRequestStreamBodyFlowTest.await("error").error().what())
        .contains("'TRACE', which this node does not send");
  }
}
