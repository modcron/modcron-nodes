package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A base address from a namespace variable: {@code
 * {{vars.baseUrl}}/…} deploys with no problem and calls that base, its own path kept; a variable
 * after the path starts is encoded like any value.
 */
class HttpRequestVariablesTest {
  HttpServer server;
  String base;

  @BeforeEach
  void start() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        ex -> {
          byte[] b =
              ("{\"uri\":\"" + ex.getRequestURI().getRawPath() + "?" + ex.getRequestURI().getRawQuery() + "\"}")
                  .getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.start();
    base = "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  String call(String baseUrl) throws Exception {
    try (NodeHarness h =
        NodeHarness.of(HttpRequestNode.class)
            .config(Map.of("method", "GET", "url", "{{vars.baseUrl}}/items/{{payload.id}}?q={{vars.q}}"))
            .variable("baseUrl", baseUrl)
            .variable("q", "two words&x=1")
            .start()) { // fails with the draft problems if the check refuses the URL
      h.send("{\"id\":\"a b\"}");
      return h.next("out").payload().path("body").path("uri").asString();
    }
  }

  @Test
  void aBaseAddressFromAVariableIsCalledAsItIs() throws Exception {
    assertThat(call(base)).isEqualTo("/items/a%20b?q=two%20words%26x%3D1");
  }

  @Test
  void aBaseWithItsOwnPathKeepsIt() throws Exception {
    assertThat(call(base + "/api/v2")).isEqualTo("/api/v2/items/a%20b?q=two%20words%26x%3D1");
  }
}
