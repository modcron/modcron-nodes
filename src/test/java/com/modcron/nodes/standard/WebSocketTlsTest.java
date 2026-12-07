// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.Map;
import javax.net.ssl.SSLServerSocket;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * WebSocket In in connect mode with "Don't check the server's certificate", in a real engine,
 * against a wss:// server with a self-signed certificate made in the test for another name: off,
 * refused in core's words naming both ways out, said as they are; on, it connects and receives, with
 * the engine's draft-check warning, node-log line and running mark; with ws:// the option does
 * nothing.
 */
class WebSocketTlsTest {
  SSLServerSocket server;
  NodeHarness h;

  @BeforeEach
  void server() throws Exception {
    server = SelfSigned.wssHello();
  }

  @AfterEach
  void stop() throws Exception {
    if (h != null) h.close();
    server.close();
  }

  NodeHarness connect(String scheme, boolean skip) {
    return NodeHarness.of(WebSocketIn.class)
        .config(
            Map.of(
                "mode", "connect",
                "url", scheme + "://127.0.0.1:" + server.getLocalPort() + "/feed",
                "skipTlsChecks", skip))
        .start();
  }

  static void awaitLog(NodeHarness h, String part) throws InterruptedException {
    long end = System.currentTimeMillis() + 15_000;
    while (h.log().stream().noneMatch(l -> l.contains(part))) {
      if (System.currentTimeMillis() > end)
        throw new AssertionError("No log line with '" + part + "': " + h.log());
      Thread.sleep(50);
    }
  }

  @Test
  void withTheOptionOffTheServerIsRefusedInCoresWords() throws Exception {
    h = connect("wss", false);
    awaitLog(h, "The WebSocket connection is down (" + SelfSigned.untrusted("127.0.0.1") + ")");
    assertThat(h.log()).noneMatch(l -> l.contains("closed with 1006"));
    assertThat(h.received("out")).isEmpty();
    assertThat(SelfSigned.warnings(h)).isEmpty();
    assertThat(SelfSigned.markedRunning(h)).isFalse();
  }

  @Test
  void withTheOptionOnItConnectsAndReceivesAndTheEngineSaysSo() throws Exception {
    h = connect("wss", true);
    assertThat(h.next("out").payload().get("payload").asString()).isEqualTo("hello");
    String line = SelfSigned.skipsLine("WebSocket In");
    assertThat(SelfSigned.warnings(h)).containsExactly(line);
    assertThat(h.log()).containsOnlyOnce(line);
    assertThat(SelfSigned.markedRunning(h)).isTrue();
  }

  @Test
  void withoutWssTheOptionDoesNothingAndNothingIsSaid() throws Exception {
    h = connect("ws", true);
    assertThat(SelfSigned.warnings(h)).isEmpty();
    assertThat(SelfSigned.markedRunning(h)).isFalse();
  }

  @Test
  void theOptionIsShownInConnectModeAndSaysWhatItDoesItsDefaultAndTheRisk() {
    com.modcron.node.Field f = null;
    for (var c : WebSocketIn.Config.class.getRecordComponents())
      if (c.getName().equals("skipTlsChecks")) f = c.getAnnotation(com.modcron.node.Field.class);
    assertThat(f.label()).isEqualTo("Don't check the server's certificate");
    assertThat(f.showWhen()).isEqualTo("mode=connect");
    assertThat(f.defaultValue()).isEqualTo("false");
    assertThat(f.help())
        .contains("Off (the default)")
        .contains("not checked at all")
        .contains("Anyone on the network path could then read or change");
  }
}
