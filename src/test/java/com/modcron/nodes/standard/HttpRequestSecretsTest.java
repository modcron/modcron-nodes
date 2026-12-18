// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.modcron.node.Configs;
import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.SecretMissing;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@code {{secrets.name}}} in HTTP Request's URL and headers: the server gets the value, encoded
 * where it stands in the URL; the node's words, output and log show {@code ‹secret name›}, never
 * the value; a secret that is not there is an error of that message, and nothing is sent.
 */
class HttpRequestSecretsTest {
  /** A value with what a URL must encode, and what would break an address left raw. */
  static final String KEY = "k3y a/b?c&d=e#f";

  static final String PASSWORD = "p@ss:w/rd";

  SecretSweep.Stub stub;
  final HttpRequestNode node = new HttpRequestNode();

  @BeforeEach
  void start() throws Exception {
    stub = new SecretSweep.Stub();
  }

  @AfterEach
  void stop() {
    stub.close();
  }

  TestHost<HttpRequestNode.Config> host(Map<String, ?> values) {
    Map<String, Object> v = new LinkedHashMap<>(values);
    v.putIfAbsent("method", "GET");
    v.putIfAbsent("timeoutSeconds", 5);
    return new TestHost<>(Configs.build(HttpRequestNode.Config.class, v));
  }

  TestMessage message() {
    return TestMessage.of("{\"id\":7}").withSecret("key", KEY).withSecret("pw", PASSWORD);
  }

  @Test
  void aSecretInAHeaderIsSentAndShownNowhere() throws Exception {
    var host =
        host(Map.of("url", stub.base() + "/h", "headers", Map.of("Authorization", "Bearer {{secrets.key}}")));
    Outputs out = node.onMessage(message(), host);
    assertThat(stub.requests).hasSize(1);
    assertThat(stub.requests.get(0).header("Authorization")).isEqualTo("Bearer " + KEY);
    assertThat(SecretSweep.whereShown(host, out, null, KEY)).isEmpty();
  }

  @Test
  void aSecretInThePathAndQueryIsEncodedAsOnePieceAndShownNowhere() throws Exception {
    var host = host(Map.of("url", stub.base() + "/v/{{secrets.key}}/x?k={{secrets.key}}&id={{payload.id}}"));
    Outputs out = node.onMessage(message(), host);
    assertThat(stub.requests).hasSize(1);
    String encoded = "k3y%20a%2Fb%3Fc%26d%3De%23f";
    assertThat(stub.requests.get(0).rawPath()).isEqualTo("/v/" + encoded + "/x");
    assertThat(stub.requests.get(0).rawQuery()).isEqualTo("k=" + encoded + "&id=7");
    assertThat(SecretSweep.whereShown(host, out, null, KEY)).isEmpty();
  }

  @Test
  void aSecretBeforeThePathIsEncodedTooSoUserInfoKeepsTheHost() throws Exception {
    String url = "http://me:{{secrets.pw}}@127.0.0.1:" + stub.server.getAddress().getPort() + "/u";
    var host = host(Map.of("url", url));
    Outputs out = node.onMessage(message(), host);
    assertThat(stub.requests).hasSize(1); // the address kept its host: the call arrived
    assertThat(SecretSweep.whereShown(host, out, null, PASSWORD)).isEmpty();
  }

  @Test
  void aWholeFieldSecretIsTheAddressAsItIs() throws Exception {
    var host = host(Map.of("url", "{{secrets.hook}}"));
    var m = message().withSecret("hook", stub.base() + "/hooks/T0/B1?x=1");
    Outputs out = node.onMessage(m, host);
    assertThat(stub.requests).hasSize(1);
    assertThat(stub.requests.get(0).rawPath()).isEqualTo("/hooks/T0/B1");
    assertThat(SecretSweep.whereShown(host, out, null, "/hooks/T0/B1")).isEmpty();
  }

  @Test
  void aMissingSecretIsAnErrorOfThatMessageAndNothingIsSent() {
    for (Map<String, ?> config :
        List.of(
            Map.of("url", stub.base() + "/m/{{secrets.nope}}"),
            Map.of("url", stub.base() + "/m", "headers", Map.of("X-Key", "{{secrets.nope}}")),
            Map.of("url", stub.base() + "/m", "method", "POST", "body", "{\"k\":\"{{secrets.nope}}\"}"))) {
      var host = host(config);
      NodeError e = catchThrowableOfType(NodeError.class, () -> node.onMessage(message(), host));
      assertThat(e).as("%s", config).isNotNull();
      assertThat(e.getMessage()).as("%s", config).endsWith(SecretMissing.words("nope"));
    }
    assertThat(stub.requests).isEmpty();
  }

  /** A value a header cannot carry is never sent changed, nor quoted by the HTTP client's words. */
  @Test
  void aSecretAHeaderCannotCarryIsRefusedInWordsAndNothingIsSent() {
    for (String value : List.of("k\u00e4y", "line\r\nX-Other: 1", "\u20ac5")) {
      var host = host(Map.of("url", stub.base() + "/c", "headers", Map.of("X-Key", "Bearer {{secrets.odd}}")));
      var m = message().withSecret("odd", value);
      NodeError e = catchThrowableOfType(NodeError.class, () -> node.onMessage(m, host));
      assertThat(e).as(value).isNotNull();
      assertThat(e.getMessage())
          .isEqualTo(
              "Invalid request: the header X-Key cannot be sent: as filled in (Bearer "
                  + Path.shownSecret("odd")
                  + ") it holds a character a header cannot carry (only printable ASCII, no line"
                  + " breaks). Nothing was sent.");
      assertThat(e.getCause()).isNull();
      assertThat(SecretSweep.whereShown(host, null, e, value)).isEmpty();
    }
    assertThat(stub.requests).isEmpty();
  }

  @Test
  void theNodesWordsShowTheSecretByItsName() {
    // a URL that is not http(s): the words quote the address as shown
    var host = host(Map.of("url", "{{{payload.scheme}}}://127.0.0.1/{{secrets.key}}"));
    var m = message().withPayload(TestMessage.JSON.readTree("{\"scheme\":\"ftp\"}"));
    NodeError e = catchThrowableOfType(NodeError.class, () -> node.onMessage(m, host));
    assertThat(e.getMessage())
        .isEqualTo("The URL must start with http:// or https://: ftp://127.0.0.1/" + Path.shownSecret("key"));
    assertThat(SecretSweep.whereShown(host, null, e, KEY)).isEmpty();

    // an address the library refuses (a raw secret with a space): its words, as shown
    var raw = host(Map.of("url", stub.base() + "/r/{{{secrets.key}}}"));
    NodeError r = catchThrowableOfType(NodeError.class, () -> node.onMessage(message(), raw));
    assertThat(r.getMessage()).startsWith("Invalid request: ").contains(Path.shownSecret("key"));
    assertThat(SecretSweep.whereShown(raw, null, r, KEY)).isEmpty();
    assertThat(stub.requests).isEmpty();
  }

  @Test
  void aMethodReadFromASecretIsNotQuoted() {
    var host = host(Map.of("url", stub.base() + "/m", "method", HttpRequestNode.FROM_MESSAGE, "methodFrom", "secrets.key"));
    NodeError e = catchThrowableOfType(NodeError.class, () -> node.onMessage(message(), host));
    assertThat(e.getMessage()).contains(Path.shownSecret("key"));
    assertThat(SecretSweep.whereShown(host, null, e, KEY)).isEmpty();
  }

  // ------------------------------------------------------------------ through a real engine

  /** The engine fills {{secrets.x}} from the secrets the node may use; nothing it shows holds one. */
  @Test
  void throughTheEngineTheServerGetsTheValueAndNothingShowsIt() throws Exception {
    try (com.modcron.testing.NodeHarness h =
        com.modcron.testing.NodeHarness.of(HttpRequestNode.class)
            .config(
                Map.of(
                    "method", "GET",
                    "url", stub.base() + "/e/{{secrets.key}}",
                    "headers", Map.of("Authorization", "Bearer {{secrets.key}}")))
            .secret("key", KEY)
            .start()) {
      h.send("{}");
      var out = h.next("out");
      assertThat(stub.requests).hasSize(1);
      assertThat(stub.requests.get(0).header("Authorization")).isEqualTo("Bearer " + KEY);
      assertThat(stub.requests.get(0).rawPath()).isEqualTo("/e/k3y%20a%2Fb%3Fc%26d%3De%23f");
      assertThat(SecretSweep.whereShown(h, KEY, out)).isEmpty();
    }
  }

  @Test
  void throughTheEngineAMissingSecretIsAnErrorAndNothingIsSent() throws Exception {
    try (com.modcron.testing.NodeHarness h =
        com.modcron.testing.NodeHarness.of(HttpRequestNode.class)
            .config(
                Map.of(
                    "method", "GET",
                    "url", stub.base() + "/e",
                    "headers", Map.of("Authorization", "Bearer {{secrets.nope}}")))
            .secret("key", KEY)
            .start()) {
      h.send("{}");
      var error = h.nextError();
      assertThat(error.error().what()).endsWith(SecretMissing.words("nope"));
      assertThat(stub.requests).isEmpty();
      assertThat(SecretSweep.whereShown(h, KEY, error)).isEmpty();
    }
  }
}
