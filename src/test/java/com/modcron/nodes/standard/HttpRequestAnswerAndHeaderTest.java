// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import java.net.http.HttpHeaders;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HttpRequestAnswerAndHeaderTest {
  private static HttpResponse<?> answer(int status) {
    HttpHeaders headers =
        HttpHeaders.of(Map.of("content-length", List.of("9000000")), (a, b) -> true);
    return (HttpResponse<?>)
        java.lang.reflect.Proxy.newProxyInstance(
            HttpResponse.class.getClassLoader(),
            new Class<?>[] {HttpResponse.class},
            (proxy, method, args) -> method.getName().equals("headers") ? headers : status);
  }

  /** No array of the declared size is made for a body that is not there. */
  @Test
  void anAnswerWithoutABodyDeclaresNoLength() {
    assertThat(HttpRequestNode.declaredLength("GET", answer(200))).isEqualTo(9_000_000);
    assertThat(HttpRequestNode.declaredLength("HEAD", answer(200))).isEqualTo(-1);
    assertThat(HttpRequestNode.declaredLength("GET", answer(204))).isEqualTo(-1);
    assertThat(HttpRequestNode.declaredLength("GET", answer(304))).isEqualTo(-1);
  }

  @Test
  void aRequestHeaderEscapesAValueInAQuotedParameter() throws Exception {
    var config =
        Configs.build(
            HttpRequestNode.Config.class,
            Map.of(
                "method", "GET",
                "url", "http://localhost/",
                "headers", Map.of("X-File", "a; filename=\"{{payload.name}}\"")));
    var sent =
        HttpRequestNode.prepare(
                TestMessage.of("{\"name\":\"a\\\"b\"}"), config, new TestHost<>(config), false)
            .builder()
            .build()
            .headers();
    assertThat(sent.firstValue("X-File")).contains("a; filename=\"a\\\"b\"");
  }
}
