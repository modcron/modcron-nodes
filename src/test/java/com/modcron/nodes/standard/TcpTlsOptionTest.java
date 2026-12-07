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
 * TCP Out and TCP Request with "Don't check the server's certificate", in a real engine, against a
 * device with a self-signed certificate made in the test for another name: off, refused in core's
 * words naming both ways out; on, it works, with the engine's draft-check warning, node-log line
 * and running mark; without TLS the option does nothing and nothing is said.
 */
class TcpTlsOptionTest {
  SSLServerSocket device;
  NodeHarness h;

  @BeforeEach
  void device() throws Exception {
    device = SelfSigned.lineEcho();
  }

  @AfterEach
  void stop() throws Exception {
    if (h != null) h.close();
    device.close();
  }

  NodeHarness start(Class<?> type, boolean tls, boolean skip) {
    return NodeHarness.of(type)
        .config(
            Map.of(
                "host", "127.0.0.1",
                "port", device.getLocalPort(),
                "tls", tls,
                "skipTlsChecks", skip))
        .start();
  }

  String refused() {
    return "Could not speak TLS with 127.0.0.1:"
        + device.getLocalPort()
        + ": "
        + SelfSigned.untrusted("127.0.0.1");
  }

  @Test
  void requestWithTheOptionOffIsRefusedInCoresWords() throws Exception {
    h = start(TcpRequest.class, true, false);
    h.send("\"hello\"");
    var e = h.nextError();
    assertThat(e.error().what()).isEqualTo(refused());
    assertThat(e.payload().asString()).isEqualTo("hello");
    assertThat(SelfSigned.warnings(h)).isEmpty();
    assertThat(SelfSigned.markedRunning(h)).isFalse();
  }

  @Test
  void requestWithTheOptionOnGetsItsAnswerAndTheEngineSaysSo() throws Exception {
    h = start(TcpRequest.class, true, true);
    h.send("\"hello\"");
    assertThat(h.next("out").payload().asString()).isEqualTo("secure: hello");
    String line = SelfSigned.skipsLine("TCP Request");
    assertThat(SelfSigned.warnings(h)).containsExactly(line);
    assertThat(h.log()).containsOnlyOnce(line);
    assertThat(SelfSigned.markedRunning(h)).isTrue();
  }

  @Test
  void outWithTheOptionOffIsRefusedInCoresWords() throws Exception {
    h = start(TcpOut.class, true, false);
    h.send("\"hello\"");
    assertThat(h.nextError().error().what()).isEqualTo(refused());
    assertThat(SelfSigned.markedRunning(h)).isFalse();
  }

  @Test
  void outWithTheOptionOnWritesAndTheEngineSaysSo() throws Exception {
    h = start(TcpOut.class, true, true);
    h.send("\"hello\"");
    assertThat(h.next("out").payload().asString()).isEqualTo("hello");
    String line = SelfSigned.skipsLine("TCP Out");
    assertThat(SelfSigned.warnings(h)).containsExactly(line);
    assertThat(h.log()).containsOnlyOnce(line);
    assertThat(SelfSigned.markedRunning(h)).isTrue();
  }

  @Test
  void withoutTlsTheOptionDoesNothingAndNothingIsSaid() throws Exception {
    h = start(TcpOut.class, false, true);
    assertThat(SelfSigned.warnings(h)).isEmpty();
    assertThat(SelfSigned.markedRunning(h)).isFalse();
  }

  @Test
  void theOptionIsShownOnlyWithTlsAndSaysWhatItDoesItsDefaultAndTheRisk() {
    for (Class<?> config : new Class<?>[] {TcpOut.Config.class, TcpRequest.Config.class}) {
      com.modcron.node.Field f = null;
      for (var c : config.getRecordComponents())
        if (c.getName().equals("skipTlsChecks")) f = c.getAnnotation(com.modcron.node.Field.class);
      assertThat(f.label()).isEqualTo("Don't check the server's certificate");
      assertThat(f.showWhen()).isEqualTo("tls=true");
      assertThat(f.defaultValue()).isEqualTo("false");
      assertThat(f.help())
          .contains("Off (the default)")
          .contains("not checked at all")
          .contains("Anyone on the network path could then read or change");
    }
  }
}
