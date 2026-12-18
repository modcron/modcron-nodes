// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The request as HTTP Request prepares it: the URL sent, and the URL as the node shows it. */
class HttpRequestShownUrlTest {
  final String base = "http://127.0.0.1:9";

  static TestMessage message() {
    return TestMessage.of("{}").withSecret("key", HttpRequestSecretsTest.KEY).withSecret("pw", HttpRequestSecretsTest.PASSWORD);
  }

  TestHost<HttpRequestNode.Config> host(Map<String, ?> values) {
    Map<String, Object> v = new LinkedHashMap<>(values);
    v.putIfAbsent("method", "GET");
    return new TestHost<>(Configs.build(HttpRequestNode.Config.class, v));
  }

  @Test
  void userInfoIsEncodedThenSentAsBasicAuthentication() throws Exception {
    String url = "http://me:{{secrets.pw}}@127.0.0.1:9/u";
    var host = host(Map.of("url", url));
    HttpRequestNode.Prepared p = HttpRequestNode.prepare(message(), host.config(), host, false);
    // encoded, so ':' '@' '/' in it keep the host; then sent as Basic authentication, out of the URL
    assertThat(java.net.URI.create(p.url()).getRawUserInfo()).isNull();
    assertThat(java.net.URI.create(p.url()).getHost()).isEqualTo("127.0.0.1");
    assertThat(HttpRequestNode.basic("me:p%40ss%3Aw%2Frd"))
        .isEqualTo("Basic " + java.util.Base64.getEncoder().encodeToString("me:p@ss:w/rd".getBytes()));
    assertThat(p.shownUrl()).isEqualTo("http://" + HttpRequestNode.USER_INFO_SHOWN + "@127.0.0.1:9/u");
  }

  @Test
  void theAnswersStreamIsNamedAsShown() throws Exception {
    var host = host(Map.of("url", base + "/files/{{secrets.key}}"));
    HttpRequestNode.Prepared p = HttpRequestNode.prepare(message(), host.config(), host, false);
    assertThat(p.streamName()).isEqualTo(Path.shownSecret("key"));
    var plain = host(Map.of("url", base + "/files/a%20b.csv"));
    assertThat(HttpRequestNode.prepare(message(), plain.config(), plain, false).streamName()).isEqualTo("a b.csv");
  }
}
