// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import com.modcron.testing.TestProxy;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP Request in a real engine, on the client the host gives: a server with a self-signed
 * certificate made here is refused in core's words with the option off, reached with it on (the
 * engine's warning, log line and running mark then appear), and calls go through the server's
 * outbound proxy, signing in.
 */
class HttpRequestTlsTest {
  static com.sun.net.httpserver.HttpsServer https;
  static HttpServer plain;
  static final AtomicReference<String> plainSawProxyAuth = new AtomicReference<>();

  @BeforeAll
  static void servers() throws Exception {
    https = SelfSigned.https();
    plain = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    plain.createContext(
        "/",
        ex -> {
          plainSawProxyAuth.set(ex.getRequestHeaders().getFirst("Proxy-Authorization"));
          byte[] b = "{\"plain\":true}".getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    plain.start();
  }

  @AfterAll
  static void stop() {
    https.stop(0);
    plain.stop(0);
  }

  static String secure() {
    return "https://127.0.0.1:" + https.getAddress().getPort() + "/";
  }

  static Map<String, Object> config(String method, String url, boolean skip) {
    return Map.of("method", method, "url", url, "timeoutSeconds", 5, "skipTlsChecks", skip);
  }

  /**
   * The plugin shares one client per trust while any node holds it, built with the outbound proxy
   * of the engine that made it. A node an earlier test in this JVM left started keeps that client
   * (and its proxy, closed by now) alive, so these tests, which use a proxy of their own, start from
   * no shared client.
   */
  @BeforeEach
  void noSharedClientFromAnEarlierTest() {
    synchronized (HttpRequestNode.POOLS) {
      HttpRequestNode.POOLS.values().forEach(p -> p.client.shutdownNow());
      HttpRequestNode.POOLS.clear();
    }
  }

  @Test
  void withTheOptionOffAnUntrustedCertificateIsRefusedInCoresWords() throws Exception {
    for (String method : new String[] {"GET", "POST"}) {
      try (NodeHarness h =
          NodeHarness.of(HttpRequestNode.class).config(config(method, secure(), false)).start()) {
        h.send("{\"id\":1}");
        var e = h.nextError();
        // core's sentence, whole; and the request never left, so no "may have happened"
        assertThat(e.error().what())
            .isEqualTo("The call failed: " + SelfSigned.untrusted("127.0.0.1"));
        assertThat(e.payload().get("id").asInt()).isEqualTo(1);
        assertThat(SelfSigned.warnings(h)).isEmpty();
        assertThat(SelfSigned.markedRunning(h)).isFalse();
        assertThat(h.log()).noneMatch(l -> l.contains("does not check the server's certificate"));
      }
    }
  }

  @Test
  void withTheOptionOnItWorksAndTheEngineSaysSo() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(HttpRequestNode.class).config(config("GET", secure(), true)).start()) {
      h.send("{}");
      var out = h.next("out");
      assertThat(out.payload().get("status").asInt()).isEqualTo(200);
      assertThat(out.payload().get("body").get("secure").asBoolean()).isTrue();
      String line = SelfSigned.skipsLine("HTTP Request");
      assertThat(SelfSigned.warnings(h)).containsExactly(line);
      assertThat(h.log()).containsOnlyOnce(line);
      assertThat(SelfSigned.markedRunning(h)).isTrue();
    }
  }

  @Test
  void callsGoThroughTheServersProxyAndSignIn() throws Exception {
    try (TestProxy proxy = TestProxy.start().signIn("svc", "pw");
        NodeHarness h =
            NodeHarness.of(HttpRequestNode.class)
                .proxy(proxy.url(), "svc", "pw")
                .config(
                    config(
                        "GET",
                        "http://api.example.test:" + plain.getAddress().getPort() + "/x",
                        false))
                .start()) {
      h.send("{}");
      var out = h.next("out");
      assertThat(out.payload().get("body").get("plain").asBoolean()).isTrue();
      assertThat(proxy.asked())
          .singleElement()
          .satisfies(a -> {
            assertThat(a.target()).isEqualTo("api.example.test:" + plain.getAddress().getPort());
            assertThat(a.proxyAuthorization()).startsWith("Basic ");
          });
      // the proxy's sign-in goes to the proxy only
      assertThat(plainSawProxyAuth.get()).isNull();
    }
  }

  /**
   * The shared client is made for one outbound proxy: a node started with another proxy (the
   * setting changed) gets its own client and its calls go through the new proxy, while the first
   * node, still started, is not disturbed.
   */
  @Test
  void aChangedOutboundProxyGetsANewClientWhileTheOldOneIsStillHeld() throws Exception {
    String url = "http://api.example.test:" + plain.getAddress().getPort() + "/x";
    try (TestProxy first = TestProxy.start().signIn("svc", "pw");
        TestProxy second = TestProxy.start().signIn("svc", "pw");
        NodeHarness a =
            NodeHarness.of(HttpRequestNode.class)
                .proxy(first.url(), "svc", "pw")
                .config(config("GET", url, false))
                .start()) {
      a.send("{}");
      assertThat(a.next("out").payload().get("body").get("plain").asBoolean()).isTrue();
      assertThat(first.asked()).hasSize(1);
      try (NodeHarness b =
          NodeHarness.of(HttpRequestNode.class)
              .proxy(second.url(), "svc", "pw")
              .config(config("GET", url, false))
              .start()) {
        b.send("{}");
        assertThat(b.next("out").payload().get("body").get("plain").asBoolean()).isTrue();
        assertThat(second.asked()).as("the new proxy was used").hasSize(1);
        assertThat(first.asked()).as("not the old one").hasSize(1);
      }
    }
  }

  @Test
  void anUnverifiedCallTunnelsThroughTheProxyAndSignsIn() throws Exception {
    try (TestProxy proxy = TestProxy.start().signIn("svc", "pw");
        NodeHarness h =
            NodeHarness.of(HttpRequestNode.class)
                .proxy(proxy.url(), "svc", "pw")
                .config(
                    config(
                        "GET",
                        "https://device.test:" + https.getAddress().getPort() + "/",
                        true))
                .start()) {
      h.send("{}");
      assertThat(h.next("out").payload().get("body").get("secure").asBoolean()).isTrue();
      assertThat(proxy.asked())
          .singleElement()
          .satisfies(a -> {
            assertThat(a.method()).isEqualTo("CONNECT");
            assertThat(a.proxyAuthorization()).startsWith("Basic ");
          });
    }
  }

  @Test
  void aProxyWantingASignInItDidNotGetIsAnErrorInWordsNotA407Answer() throws Exception {
    try (TestProxy proxy = TestProxy.start().signIn("svc", "pw");
        NodeHarness h =
            NodeHarness.of(HttpRequestNode.class)
                .proxy(proxy.url())
                .config(
                    Map.of(
                        "method",
                        "GET",
                        "url",
                        "http://api.example.test:" + plain.getAddress().getPort() + "/x",
                        "timeoutSeconds",
                        5,
                        // even with every status treated as normal: a 407 is the proxy's
                        "anyStatusIsNormal",
                        true))
                .start()) {
      h.send("{}");
      var e = h.nextError();
      assertThat(e.error().what())
          .startsWith("The call failed: ")
          .contains("wants a sign-in (407)")
          .doesNotContain(proxy.url())
          .doesNotContain("svc");
      assertThat(e.payload().has("status")).isFalse();
    }
  }
}
