// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.modcron.node.Configs;
import com.modcron.node.NodeError;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A header value a header cannot carry (outside printable ASCII, or a line break) is refused in
 * words for that message, whatever filled it, and nothing is sent: never sent changed (a '?' in
 * place of the character), never refused in the HTTP client's own words.
 */
class HttpRequestHeaderCharactersTest {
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
    v.putIfAbsent("url", stub.base() + "/h");
    return new TestHost<>(Configs.build(HttpRequestNode.Config.class, v));
  }

  static String words(String name) {
    return "Invalid request: the header "
        + name
        + " cannot be sent: it holds a character a header cannot carry (only printable ASCII, no"
        + " line breaks). Nothing was sent.";
  }

  @Test
  void aValueFromTheMessageOrTheSettingsIsRefusedNotChanged() {
    for (String value : List.of("Zürich", "a\r\nX-Other: 1", "€5", "bell\u0007")) {
      var m = TestMessage.of("{}").withPayload(TestMessage.JSON.createObjectNode().put("v", value));
      for (Map<String, ?> config :
          List.of(
              Map.of("headers", Map.of("X-City", "{{payload.v}}")),
              Map.of("headers", Map.of("X-City", value)))) {
        NodeError e = catchThrowableOfType(NodeError.class, () -> node.onMessage(m, host(config)));
        assertThat(e).as("%s %s", value, config).isNotNull();
        assertThat(e.getMessage()).isEqualTo(words("X-City"));
      }
    }
    assertThat(stub.requests).isEmpty();
  }

  @Test
  void headersFromTheMessageAreRefusedToo() {
    var m =
        TestMessage.of("{\"headers\":{\"X-City\":\"Zürich\"}}");
    NodeError e =
        catchThrowableOfType(
            NodeError.class, () -> node.onMessage(m, host(Map.of("headersFrom", "payload.headers"))));
    assertThat(e).isNotNull();
    assertThat(e.getMessage()).isEqualTo(words("x-city"));
    assertThat(stub.requests).isEmpty();
  }

  @Test
  void printableAsciiIsSentAsItIsAndATabIsNotRefused() throws Exception {
    node.onMessage(TestMessage.of("{}"), host(Map.of("headers", Map.of("X-Text", "a b ~!@#$%^&*()"))));
    assertThat(stub.requests).hasSize(1);
    assertThat(stub.requests.get(0).header("X-Text")).isEqualTo("a b ~!@#$%^&*()");
    // a tab is allowed in a header: sent (the local server reads it as white space)
    node.onMessage(TestMessage.of("{}"), host(Map.of("headers", Map.of("X-Text", "a\tb"))));
    assertThat(stub.requests).hasSize(2);
  }
}
