// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.modcron.node.Configs;
import com.modcron.node.NodeError;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The time limit's words count in the right number: "1 second", "2 seconds". */
class HttpRequestTimeLimitWordsTest {
  HttpServer server;
  int port;
  final CountDownLatch release = new CountDownLatch(1);
  final HttpRequestNode node = new HttpRequestNode();

  @BeforeEach
  void start() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    port = server.getAddress().getPort();
    server.createContext(
        "/",
        ex -> {
          try {
            release.await(); // never answers in time
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          ex.close();
        });
    server.start();
  }

  @AfterEach
  void stop() {
    release.countDown();
    server.stop(0);
  }

  String wordsFor(int seconds) {
    Map<String, Object> v = new LinkedHashMap<>();
    v.put("method", "GET");
    v.put("url", "http://127.0.0.1:" + port + "/slow");
    v.put("timeoutSeconds", seconds);
    var host = new TestHost<>(Configs.build(HttpRequestNode.Config.class, v));
    NodeError e = catchThrowableOfType(NodeError.class, () -> node.onMessage(TestMessage.of("{}"), host));
    assertThat(e).isNotNull();
    return e.getMessage();
  }

  @Test
  void oneSecondIsNotSaidAsOneSeconds() {
    assertThat(wordsFor(1)).startsWith("The call took longer than 1 second").doesNotContain("1 seconds");
  }

  @Test
  void moreSecondsAreSaidInThePlural() {
    assertThat(wordsFor(2)).startsWith("The call took longer than 2 seconds");
  }
}
