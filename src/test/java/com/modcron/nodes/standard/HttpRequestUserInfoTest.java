// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.modcron.node.Configs;
import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * User info in HTTP Request's URL ({@code https://me:pw@host}, a secret in it too) is sent as Basic
 * authentication, never in the address: the HTTP client would drop it, sending no credentials. The
 * node's words show {@code ‹name and password›} in its place. An Authorization of the node's own wins, and a
 * redirect to another host carries no credentials on.
 */
class HttpRequestUserInfoTest {
  static final String PASSWORD = "p@ss:w/rd ä+1";

  record Seen(String host, String path, String auth) {}

  HttpServer server;
  int port;
  final List<Seen> seen = new CopyOnWriteArrayList<>();
  final HttpRequestNode node = new HttpRequestNode();

  @BeforeEach
  void start() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    port = server.getAddress().getPort();
    server.createContext(
        "/",
        ex -> {
          String path = ex.getRequestURI().getPath();
          seen.add(new Seen(ex.getRequestHeaders().getFirst("Host"), path, ex.getRequestHeaders().getFirst("Authorization")));
          String to =
              switch (path) {
                case "/same" -> "http://127.0.0.1:" + port + "/end";
                case "/other" -> "http://localhost:" + port + "/end"; // another host, the same server
                default -> null;
              };
          if (to != null) {
            ex.getResponseHeaders().add("Location", to);
            ex.sendResponseHeaders(302, -1);
          } else {
            byte[] b = "{}".getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(200, b.length);
            ex.getResponseBody().write(b);
          }
          ex.close();
        });
    server.start();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  TestHost<HttpRequestNode.Config> host(Map<String, ?> values) {
    Map<String, Object> v = new LinkedHashMap<>(values);
    v.putIfAbsent("method", "GET");
    v.putIfAbsent("timeoutSeconds", 5);
    return new TestHost<>(Configs.build(HttpRequestNode.Config.class, v));
  }

  static TestMessage message() {
    return TestMessage.of("{}").withSecret("pw", PASSWORD).withSecret("api", "k3y-abc");
  }

  static String basic(String user, String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }

  String url(String path) {
    return "http://me:{{secrets.pw}}@127.0.0.1:" + port + path;
  }

  @Test
  void userInfoIsSentAsBasicAuthenticationAndShownNowhere() throws Exception {
    var host = host(Map.of("url", url("/a")));
    Outputs out = node.onMessage(message(), host);
    assertThat(seen).hasSize(1);
    assertThat(seen.get(0).auth()).isEqualTo(basic("me", PASSWORD));
    assertThat(SecretSweep.whereShown(host, out, null, PASSWORD)).isEmpty();
    // and a user info written in the URL itself, no secret in it
    var plain = host(Map.of("url", "http://ann:op%20en@127.0.0.1:" + port + "/b"));
    node.onMessage(message(), plain);
    assertThat(seen.get(1).auth()).isEqualTo(basic("ann", "op en"));
  }

  /** Decoded as an address means it: a '+' stays a plus (not a space), %3A %40 %25 as ':' '@' '%'. */
  @Test
  void theNameAndPasswordAreDecodedExactly() throws Exception {
    node.onMessage(message(), host(Map.of("url", "http://m+e:a+b%3Ac%40d%25e@127.0.0.1:" + port + "/x")));
    assertThat(seen.get(0).auth()).isEqualTo(basic("m+e", "a+b:c@d%e"));
  }

  /** An '@' after the address's host (in the path or query) is not taken for the end of a name and password. */
  @Test
  void anAtSignInThePathOrQueryIsNotPartOfTheNameAndPassword() throws Exception {
    node.onMessage(message(), host(Map.of("url", "http://me:pw@127.0.0.1:" + port + "/p@x?q=a@b")));
    assertThat(seen.get(0).path()).isEqualTo("/p@x");
    assertThat(seen.get(0).auth()).isEqualTo(basic("me", "pw"));
    // two raw '@' before the host: no address the client takes; refused in words that show neither part
    var odd = host(Map.of("url", "http://a@b:pw7@127.0.0.1:" + port + "/p@x"));
    NodeError e = catchThrowableOfType(NodeError.class, () -> node.onMessage(message(), odd));
    assertThat(e).isNotNull();
    assertThat(e.getMessage()).doesNotContain("pw7").doesNotContain("a@b").contains("‹name and password›@127.0.0.1");
    assertThat(e.getCause()).isNull();
    assertThat(seen).hasSize(1);
  }

  @Test
  void theNodesWordsShowTheUrlWithoutItsUserInfo() {
    var host = host(Map.of("url", "{{{payload.scheme}}}://me:{{secrets.pw}}@127.0.0.1:" + port + "/c"));
    var m = message().withPayload(TestMessage.JSON.readTree("{\"scheme\":\"ftp\"}"));
    NodeError e = catchThrowableOfType(NodeError.class, () -> node.onMessage(m, host));
    assertThat(e).isNotNull();
    assertThat(e.getMessage()).doesNotContain("me:").contains("://‹name and password›@127.0.0.1");
    assertThat(SecretSweep.whereShown(host, null, e, PASSWORD)).isEmpty();
    var ok = host(Map.of("url", url("/d")));
    HttpRequestNode.Prepared p = catchNothing(ok);
    assertThat(p.shownUrl()).isEqualTo("http://‹name and password›@127.0.0.1:" + port + "/d");
    assertThat(p.url()).isEqualTo("http://127.0.0.1:" + port + "/d");
  }

  private static HttpRequestNode.Prepared catchNothing(TestHost<HttpRequestNode.Config> host) {
    try {
      return HttpRequestNode.prepare(message(), host.config(), host, false);
    } catch (NodeError e) {
      throw new AssertionError(e);
    }
  }

  @Test
  void anAuthorizationOfTheNodesOwnWins() throws Exception {
    node.onMessage(message(), host(Map.of("url", url("/e"), "headers", Map.of("Authorization", "Token abc"))));
    assertThat(seen.get(0).auth()).isEqualTo("Token abc");
    var bearer = host(Map.of("url", url("/f"), "bearerSecret", "tok"));
    bearer.secrets.put("tok", "t0ken");
    node.onMessage(message(), bearer);
    assertThat(seen.get(1).auth()).isEqualTo("Bearer t0ken");
  }

  /**
   * Whatever gives the Authorization (a header written in Headers, one with a secret in it, the
   * Bearer token secret, user info), a redirect to another host carries none on; the same host
   * keeps it. The HTTP client does this itself (it drops Authorization when the origin changes):
   * pinned here, so a client that did otherwise is seen.
   */
  @Test
  void noAuthorizationFromAnySourceGoesOnToAnotherHost() throws Exception {
    List<TestHost<HttpRequestNode.Config>> hosts =
        List.of(
            host(Map.of("url", "http://127.0.0.1:" + port + "/other", "headers", Map.of("Authorization", "Token abc"))),
            host(Map.of("url", "http://127.0.0.1:" + port + "/other", "headers", Map.of("Authorization", "Bearer {{secrets.api}}"))),
            host(Map.of("url", "http://127.0.0.1:" + port + "/other", "bearerSecret", "tok")),
            host(Map.of("url", url("/other"))));
    hosts.get(2).secrets.put("tok", "t0ken");
    for (var h : hosts) node.onMessage(message(), h);
    assertThat(seen).hasSize(8);
    for (int i = 0; i < 8; i += 2) {
      assertThat(seen.get(i).auth()).as("first request %d", i / 2).isNotNull();
      assertThat(seen.get(i + 1).host()).startsWith("localhost");
      assertThat(seen.get(i + 1).auth()).as("after the redirect %d", i / 2).isNull();
    }
  }

  /** The HTTP client keeps it on a redirect to the same host and drops it for another: pinned. */
  @Test
  void aRedirectToAnotherHostCarriesNoCredentials() throws Exception {
    node.onMessage(message(), host(Map.of("url", url("/same"))));
    node.onMessage(message(), host(Map.of("url", url("/other"))));
    assertThat(seen).extracting(Seen::path).containsExactly("/same", "/end", "/other", "/end");
    assertThat(seen.get(1).auth()).isEqualTo(basic("me", PASSWORD));
    assertThat(seen.get(3).host()).startsWith("localhost");
    assertThat(seen.get(3).auth()).isNull();
  }
}
