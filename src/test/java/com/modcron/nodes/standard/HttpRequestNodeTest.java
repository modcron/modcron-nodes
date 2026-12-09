// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HttpRequestNodeTest {
  HttpServer server;
  String base;
  final AtomicReference<String> seenAuth = new AtomicReference<>();
  final AtomicReference<String> seenBody = new AtomicReference<>();
  final AtomicReference<String> seenType = new AtomicReference<>();
  final AtomicReference<String> seenUri = new AtomicReference<>();
  final HttpRequestNode node = new HttpRequestNode();

  @BeforeEach
  void start() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/json",
        ex -> {
          seenAuth.set(ex.getRequestHeaders().getFirst("Authorization"));
          seenType.set(ex.getRequestHeaders().getFirst("Content-Type"));
          seenBody.set(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          byte[] b = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.createContext(
        "/cookies",
        ex -> {
          ex.getResponseHeaders().add("Set-Cookie", "a=1; Expires=Wed, 09 Jun 2027 10:18:14 GMT");
          ex.getResponseHeaders().add("Set-Cookie", "b=2; Expires=Thu, 10 Jun 2027 10:18:14 GMT");
          ex.getResponseHeaders().add("X-Once", "one, still one");
          ex.getResponseHeaders().add("X-Twice", "1");
          ex.getResponseHeaders().add("X-Twice", "2");
          ex.sendResponseHeaders(200, -1);
          ex.close();
        });
    server.createContext(
        "/onecookie",
        ex -> {
          ex.getResponseHeaders().add("Set-Cookie", "a=1");
          ex.sendResponseHeaders(200, -1);
          ex.close();
        });
    server.createContext(
        "/echo",
        ex -> {
          seenUri.set(ex.getRequestURI().getRawPath() + "|" + ex.getRequestURI().getRawQuery());
          ex.sendResponseHeaders(200, -1);
          ex.close();
        });
    server.createContext(
        "/missing",
        ex -> {
          byte[] b = "nope".getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(404, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.createContext(
        "/slow",
        ex -> {
          try {
            Thread.sleep(3000);
          } catch (InterruptedException ignored) {
          }
          ex.sendResponseHeaders(200, -1);
          ex.close();
        });
    server.createContext(
        "/huge",
        ex -> {
          ex.sendResponseHeaders(200, 0);
          byte[] chunk = new byte[1024 * 1024];
          try {
            for (int i = 0; i < 12; i++) ex.getResponseBody().write(chunk);
          } catch (java.io.IOException ignored) {
          }
          ex.close();
        });
    server.start();
    base = "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  HttpRequestNode.Config config(
      String method,
      String url,
      String body,
      String secret,
      Boolean any,
      Integer t,
      String resultPath) {
    return new HttpRequestNode.Config(
        method, url, Map.of("X-Id", "{{payload.id}}"), body, secret, t, any, resultPath, null, null);
  }

  @Test
  void callsAndWritesTheAnswerIntoThePayload() throws Exception {
    var host =
        new TestHost<>(
            config(
                "POST",
                base + "/json?i={{payload.id}}",
                "{\"id\":{{payload.id}}}",
                "tok",
                null,
                5,
                null));
    host.secrets.put("tok", "s3cret");
    Outputs o = node.onMessage(TestMessage.of("{\"id\":42}"), host);
    var out = o.emissions().getFirst();
    assertThat(out.output()).isEqualTo("out");
    assertThat(out.message().payload().get("status").asInt()).isEqualTo(200);
    assertThat(out.message().payload().get("body").get("ok").asBoolean()).isTrue();
    assertThat(seenAuth.get()).isEqualTo("Bearer s3cret");
    assertThat(seenBody.get()).isEqualTo("{\"id\":42}");
    assertThat(seenType.get()).isEqualTo("application/json");
  }

  @Test
  void setCookieIsAlwaysAListWhoseValuesKeepTheirCommasAndOtherHeadersAreText() throws Exception {
    var host = new TestHost<>(config("GET", base + "/cookies", null, null, null, 5, null));
    var headers = node.onMessage(TestMessage.of("{}"), host).emissions().getFirst().message().payload().get("headers");
    assertThat(headers.get("set-cookie").isArray()).isTrue();
    assertThat(headers.get("set-cookie").size()).isEqualTo(2);
    assertThat(headers.get("set-cookie").get(0).asString())
        .isEqualTo("a=1; Expires=Wed, 09 Jun 2027 10:18:14 GMT");
    assertThat(headers.get("set-cookie").get(1).asString())
        .isEqualTo("b=2; Expires=Thu, 10 Jun 2027 10:18:14 GMT");
    assertThat(headers.get("x-once").asString()).isEqualTo("one, still one");
    assertThat(headers.get("x-twice").asString()).isEqualTo("1, 2");
  }

  @Test
  void aSingleSetCookieIsStillAList() throws Exception {
    var host = new TestHost<>(config("GET", base + "/onecookie", null, null, null, 5, null));
    var headers = node.onMessage(TestMessage.of("{}"), host).emissions().getFirst().message().payload().get("headers");
    assertThat(headers.get("set-cookie").isArray()).isTrue();
    assertThat(headers.get("set-cookie").size()).isEqualTo(1);
  }

  @Test
  void resultPathKeepsTheRestOfThePayload() throws Exception {
    var host = new TestHost<>(config("GET", base + "/json", null, null, null, 5, "payload.answer"));
    Outputs o = node.onMessage(TestMessage.of("{\"id\":1}"), host);
    var p = o.emissions().getFirst().message().payload();
    assertThat(p.get("id").asInt()).isEqualTo(1);
    assertThat(p.get("answer").get("status").asInt()).isEqualTo(200);
  }

  @Test
  void non2xxGoesToTheErrorOutputUnlessAllowed() throws Exception {
    Outputs o =
        node.onMessage(
            TestMessage.of("{\"id\":1}"),
            new TestHost<>(config("GET", base + "/missing", null, null, null, 5, null)));
    assertThat(o.isError()).isTrue();
    assertThat(o.errorWhat()).contains("404");
    assertThat(o.errorMessage().payload().get("body").asString()).isEqualTo("nope");
    Outputs ok =
        node.onMessage(
            TestMessage.of("{\"id\":1}"),
            new TestHost<>(config("GET", base + "/missing", null, null, true, 5, null)));
    assertThat(ok.isError()).isFalse();
    assertThat(ok.emissions().getFirst().message().payload().get("status").asInt()).isEqualTo(404);
  }

  @Test
  void failuresAreNodeErrors() {
    assertThatThrownBy(() ->
            node.onMessage(
                TestMessage.of("{\"id\":1}"),
                new TestHost<>(config("GET", base + "/slow", null, null, null, 1, null))))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("longer than 1 seconds");
    assertThatThrownBy(() ->
            node.onMessage(
                TestMessage.of("{\"id\":1}"),
                new TestHost<>(config("GET", "ftp://x", null, null, null, 1, null))))
        .isInstanceOf(NodeError.class);
    assertThatThrownBy(() ->
            node.onMessage(
                TestMessage.of("{\"id\":1}"),
                new TestHost<>(config("GET", base + "/json", null, "missing", null, 1, null))))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("Secret not found");
    assertThatThrownBy(() ->
            node.onMessage(
                TestMessage.of("{\"id\":1}"),
                new TestHost<>(config("GET", "http://127.0.0.1:1/", null, null, null, 2, null))))
        .isInstanceOf(NodeError.class);
  }

  @Test
  void aRequestThatIsNotSafeToRepeatIsSentOnceAndSaysItMayHaveHappened() throws Exception {
    var hits = new java.util.concurrent.atomic.AtomicInteger();
    server.createContext(
        "/counted",
        ex -> {
          hits.incrementAndGet();
          try {
            Thread.sleep(1500);
          } catch (InterruptedException ignored) {
          }
          ex.sendResponseHeaders(200, -1);
          ex.close();
        });
    for (String method : new String[] {"POST", "PATCH"}) {
      assertThatThrownBy(() ->
              node.onMessage(
                  TestMessage.of("{\"id\":1}"),
                  new TestHost<>(config(method, base + "/counted", null, null, null, 1, null))))
          .isInstanceOf(NodeError.class)
          .hasMessageContaining("may or may not have been carried out")
          .hasMessageContaining("not repeated");
    }
    // The server handles one request at a time: wait for both, then check no repeat came.
    long end = System.currentTimeMillis() + 5000;
    while (hits.get() < 2 && System.currentTimeMillis() < end) {
      Thread.sleep(50);
    }
    Thread.sleep(500);
    assertThat(hits.get()).isEqualTo(2);
    // A GET is safe to repeat: no such words. A refused connection never reached a server.
    assertThatThrownBy(() ->
            node.onMessage(
                TestMessage.of("{}"),
                new TestHost<>(config("GET", base + "/slow", null, null, null, 1, null))))
        .hasMessageNotContaining("may or may not");
    assertThatThrownBy(() ->
            node.onMessage(
                TestMessage.of("{}"),
                new TestHost<>(config("POST", "http://127.0.0.1:1/", null, null, null, 2, null))))
        .hasMessageNotContaining("may or may not");
  }

  @Test
  void anAnswerOverTheSizeLimitIsAnError() {
    assertThatThrownBy(() ->
            node.onMessage(
                TestMessage.of("{\"id\":1}"),
                new TestHost<>(config("GET", base + "/huge", null, null, null, 10, null))))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("larger than the limit");
  }

  @Test
  void validates() {
    var draft = TestHost.draft(false, false, Set.of());
    assertThat(node.validate(config("GET", "", null, null, null, 5, null), draft)).hasSize(1);
    assertThat(
            node.validate(
                config("GET", "example.com", null, "nosecret", null, 0, "history[-1]"), draft))
        .hasSize(4);
    assertThat(
            node.validate(
                config("GET", "https://example.com/{{payload.id}}", null, null, null, 5, null),
                draft))
        .isEmpty();
    assertThat(HttpRequestNode.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe())
        .isFalse();
  }

  private String called(String urlTemplate, String json) throws Exception {
    seenUri.set(null);
    node.onMessage(
        TestMessage.of(json),
        new TestHost<>(config("GET", urlTemplate, null, null, null, 5, null)));
    return seenUri.get();
  }

  @Test
  void valuesInThePathAndQueryAreUrlEncoded() throws Exception {
    assertThat(called(base + "/echo/{{payload.v}}", "{\"v\":\"New York\"}"))
        .isEqualTo("/echo/New%20York|null");
    assertThat(called(base + "/echo?q={{payload.v}}&n=1", "{\"v\":\"a&b=c\"}"))
        .isEqualTo("/echo|q=a%26b%3Dc&n=1");
    assertThat(called(base + "/echo/{{payload.v}}", "{\"v\":\"a/b\"}"))
        .isEqualTo("/echo/a%2Fb|null");
    assertThat(called(base + "/echo/{{payload.v}}", "{\"v\":\"café\"}"))
        .isEqualTo("/echo/caf%C3%A9|null");
  }

  @Test
  void aFieldThatIsOnlyAPlaceholderIsInsertedAsItIs() throws Exception {
    assertThat(called("{{payload.url}}", "{\"url\":\"" + base + "/echo?a=1&b=2\"}"))
        .isEqualTo("/echo|a=1&b=2");
  }

  @Test
  void triplePlaceholdersInsertRaw() throws Exception {
    assertThat(
            called(
                "{{{payload.base}}}/echo/{{{payload.v}}}",
                "{\"base\":\"" + base + "\",\"v\":\"a/b\"}"))
        .isEqualTo("/echo/a/b|null");
  }

  @Test
  void aDoublePlaceholderInTheHostGoesToTheErrorOutput() {
    var host = new TestHost<>(config("GET", "http://{{payload.h}}/x", null, null, null, 5, null));
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"h\":\"127.0.0.1\"}"), host))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("{{payload.h}}")
        .hasMessageContaining("{{{payload.h}}}");
  }

  @Test
  void validateReportsAPlaceholderInTheHost() {
    var draft = TestHost.draft(false, false, Set.of());
    var problems =
        node.validate(config("GET", "https://{{payload.h}}/x", null, null, null, 5, null), draft);
    assertThat(problems).hasSize(1);
    assertThat(problems.getFirst().field()).isEqualTo("url");
    assertThat(problems.getFirst().message()).contains("{{{payload.h}}}");
    assertThat(
            node.validate(
                config("GET", "https://{{{payload.h}}}/x", null, null, null, 5, null), draft))
        .isEmpty();
  }

  /** An https server with a self-signed certificate, made with keytool. */
  com.sun.net.httpserver.HttpsServer selfSignedServer() throws Exception {
    java.nio.file.Path dir = java.nio.file.Files.createTempDirectory("modcron-tls");
    java.nio.file.Path store = dir.resolve("keys.p12");
    Process p =
        new ProcessBuilder(
                System.getProperty("java.home") + "/bin/keytool",
                "-genkeypair",
                "-alias",
                "t",
                "-keyalg",
                "RSA",
                "-keysize",
                "2048",
                "-dname",
                "CN=not-localhost.invalid",
                "-validity",
                "2",
                "-storetype",
                "PKCS12",
                "-keystore",
                store.toString(),
                "-storepass",
                "changeit")
            .redirectErrorStream(true)
            .start();
    p.getInputStream().readAllBytes();
    assertThat(p.waitFor()).isZero();
    java.security.KeyStore ks = java.security.KeyStore.getInstance("PKCS12");
    try (var in = java.nio.file.Files.newInputStream(store)) {
      ks.load(in, "changeit".toCharArray());
    }
    var kmf = javax.net.ssl.KeyManagerFactory.getInstance("SunX509");
    kmf.init(ks, "changeit".toCharArray());
    var ctx = javax.net.ssl.SSLContext.getInstance("TLS");
    ctx.init(kmf.getKeyManagers(), null, null);
    var https = com.sun.net.httpserver.HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    https.setHttpsConfigurator(new com.sun.net.httpserver.HttpsConfigurator(ctx));
    https.createContext(
        "/",
        ex -> {
          byte[] b = "{\"secure\":true}".getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    https.start();
    return https;
  }

  @Test
  void certificateChecksAreOnByDefaultAndCanBeTurnedOff() throws Exception {
    var https = selfSignedServer();
    try {
      String url = "https://127.0.0.1:" + https.getAddress().getPort() + "/";
      var strict = new HttpRequestNode.Config("GET", url, null, null, null, 5, null, null, null, null);
      assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(strict)))
          .isInstanceOf(NodeError.class)
          .hasMessageContaining("The call failed");

      var loose = new HttpRequestNode.Config("GET", url, null, null, null, 5, null, null, true, null);
      Outputs ok = node.onMessage(TestMessage.of("{}"), new TestHost<>(loose));
      assertThat(ok.isError()).isFalse();
      assertThat(
              ok.emissions().getFirst().message().payload().get("body").get("secure").asBoolean())
          .isTrue();
      // the engine warns (HttpRequestTlsTest), from the type's word; the node itself no longer
      assertThat(node.skipsTlsChecks(loose, null)).isTrue();
      assertThat(node.skipsTlsChecks(strict, null)).isFalse();
      assertThat(node.validate(loose, TestHost.draft(false, false, Set.of())))
          .noneMatch(p -> p.field().equals("skipTlsChecks"));
    } finally {
      https.stop(0);
    }
  }

  @Test
  void theTlsOptionSaysWhatItDoesThatItIsOffByDefaultAndTheRisk() throws Exception {
    com.modcron.node.Field field = null;
    for (var c : HttpRequestNode.Config.class.getRecordComponents()) {
      if (c.getName().equals("skipTlsChecks")) {
        field = c.getAnnotation(com.modcron.node.Field.class);
      }
    }
    assertThat(field.label()).isEqualTo("Don't check the server's certificate");
    assertThat(field.defaultValue()).isEqualTo("false");
    assertThat(field.help())
        .contains("Off (the default)")
        .contains("not checked at all")
        .contains("Anyone on the network path could then read or change");
  }

  static long httpClientWorkers() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().matches("HttpClient-.*-Worker.*"))
        .count();
  }

  @Test
  void aBurstOfParallelRequestsDoesNotGrowThePlatformThreads() throws Exception {
    long before = httpClientWorkers();
    var https = selfSignedServer();
    try {
      String secure = "https://127.0.0.1:" + https.getAddress().getPort() + "/";
      var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
      var calls = new java.util.ArrayList<java.util.concurrent.Future<Boolean>>();
      for (int i = 0; i < 200; i++) {
        var config =
            i % 4 == 0
                ? new HttpRequestNode.Config("GET", secure, null, null, null, 10, null, null, true, null)
                : config("GET", base + "/json", null, null, null, 10, null);
        calls.add(
            pool.submit(() ->
                !node.onMessage(TestMessage.of("{\"id\":1}"), new TestHost<>(config)).isError()));
      }
      for (var call : calls) {
        assertThat(call.get()).isTrue();
      }
      pool.shutdown();
    } finally {
      https.stop(0);
    }
    assertThat(httpClientWorkers()).isLessThanOrEqualTo(before);
  }

  static long selectorThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(Thread::isAlive)
        .filter(t -> t.getName().matches("HttpClient-\\d+-SelectorManager"))
        .count();
  }

  /**
   * The users of each pool now. The pools are static and shared by every test in the JVM, so a test
   * looks at what its own nodes changed (before and after), never at the whole map.
   */
  static java.util.Map<HttpRequestNode.PoolKey, Integer> usersNow() {
    synchronized (HttpRequestNode.POOLS) {
      var m = new java.util.HashMap<HttpRequestNode.PoolKey, Integer>();
      HttpRequestNode.POOLS.forEach((k, p) -> m.put(k, p.users));
      return m;
    }
  }

  /** What this test's nodes added to each pool: users now less users before, for the pools that grew. */
  static java.util.Map<HttpRequestNode.PoolKey, Integer> added(
      java.util.Map<HttpRequestNode.PoolKey, Integer> before) {
    var now = usersNow();
    var m = new java.util.HashMap<HttpRequestNode.PoolKey, Integer>();
    now.forEach(
        (k, u) -> {
          int d = u - before.getOrDefault(k, 0);
          if (d != 0) m.put(k, d);
        });
    return m;
  }

  /**
   * The pool objects this test's nodes MADE: those whose key was not in the map before. A pool of a
   * key that was there before may be held by another test too, and rightly stays; for those the
   * users check ({@link #added}) is the one. A known limit: a leak of a pool whose key another test
   * already held cannot be seen by either.
   */
  static java.util.List<HttpRequestNode.Pool> mine(java.util.Map<HttpRequestNode.PoolKey, Integer> before) {
    synchronized (HttpRequestNode.POOLS) {
      var out = new java.util.ArrayList<HttpRequestNode.Pool>();
      HttpRequestNode.POOLS.forEach(
          (k, p) -> {
            if (!before.containsKey(k)) out.add(p);
          });
      return out;
    }
  }

  /** Whether any of these very pool objects is still in the map (another test may hold the same key, never the same object once it was let go). */
  static boolean stillThere(java.util.List<HttpRequestNode.Pool> pools) {
    synchronized (HttpRequestNode.POOLS) {
      for (var held : HttpRequestNode.POOLS.values()) {
        for (var p : pools) if (held == p) return true;
      }
      return false;
    }
  }

  @Test
  void aNodeProbedAsDirectAndOneWithNoProxyShareAClient() throws Exception {
    var usersBefore = usersNow();
    java.util.List<HttpRequestNode.Pool> held = java.util.List.of();
    var a = new HttpRequestNode();
    var ha = new TestHost<>(config("GET", base + "/json", null, null, null, 10, null));
    var b = new HttpRequestNode();
    // a host whose builder has a proxy selector that only ever says DIRECT (as a server's can)
    var hb =
        new TestHost<>(config("GET", base + "/json", null, null, null, 10, null)) {
          @Override
          public java.net.http.HttpClient.Builder httpClient(com.modcron.node.TlsTrust trust) {
            return super.httpClient(trust)
                .proxy(
                    new java.net.ProxySelector() {
                      @Override
                      public java.util.List<java.net.Proxy> select(java.net.URI uri) {
                        return java.util.List.of(java.net.Proxy.NO_PROXY);
                      }

                      @Override
                      public void connectFailed(
                          java.net.URI uri, java.net.SocketAddress sa, java.io.IOException e) {}
                    });
          }
        };
    try {
      a.start(ha); // no proxy: probed as "none"
      b.start(hb); // a selector that says DIRECT: the same, one key
      assertThat(added(usersBefore).values()).as("DIRECT and no proxy are one key: both nodes on one pool").containsExactly(2);
      held = mine(usersBefore);
    } finally {
      b.stop(hb);
      a.stop(ha);
    }
    assertThat(added(usersBefore)).as("the pool is let go of").isEmpty();
    assertThat(held).hasSizeLessThanOrEqualTo(1); // made by this test, unless another test already held the key
    assertThat(stillThere(held)).as("and the pool itself is gone from the map").isFalse();
  }

  @Test
  void fiftyStartedNodesShareAClientPerTrustAndItIsGoneAfterTheyStop() throws Exception {
    long before = selectorThreads();
    var usersBefore = usersNow();
    java.util.List<HttpRequestNode.Pool> held = java.util.List.of();
    var https = selfSignedServer();
    var nodes = new java.util.ArrayList<HttpRequestNode>();
    var hosts = new java.util.ArrayList<TestHost<HttpRequestNode.Config>>();
    try {
      String secure = "https://127.0.0.1:" + https.getAddress().getPort() + "/";
      for (int i = 0; i < 50; i++) {
        var config =
            i % 2 == 0
                ? new HttpRequestNode.Config("GET", secure, null, null, null, 10, null, null, true, null)
                : config("GET", base + "/json", null, null, null, 10, null);
        var n = new HttpRequestNode();
        var h = new TestHost<>(config);
        n.start(h);
        nodes.add(n);
        hosts.add(h);
      }
      for (int i = 0; i < 50; i++) {
        assertThat(nodes.get(i).onMessage(TestMessage.of("{\"id\":1}"), hosts.get(i)).isError())
            .isFalse();
      }
      // 25 nodes checking the certificate, 25 not: two pools of this test's own, whatever others hold
      assertThat(added(usersBefore).values()).containsExactlyInAnyOrder(25, 25);
      held = mine(usersBefore);
      assertThat(selectorThreads()).isLessThanOrEqualTo(before + 2);
    } finally {
      for (int i = 0; i < nodes.size(); i++) nodes.get(i).stop(hosts.get(i));
      https.stop(0);
    }
    assertThat(added(usersBefore)).as("this test's nodes have let go of every pool they took").isEmpty();
    assertThat(held).hasSizeLessThanOrEqualTo(2); // made by this test, unless another test already held a key
    assertThat(stillThere(held)).as("and the pools they made are gone from the map").isFalse();
    long end = System.currentTimeMillis() + 5000;
    while (selectorThreads() > before && System.currentTimeMillis() < end) Thread.sleep(20);
    assertThat(selectorThreads()).isLessThanOrEqualTo(before);
  }
}
