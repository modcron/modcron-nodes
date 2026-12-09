// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * What HTTP Request sends again when a server takes the request and then drops the connection with
 * no answer. Java's own HTTP client repeats a GET or a HEAD in that case (up to 5 attempts, within
 * moments; the setting is the JVM's, shared with redirects, so a node cannot switch it off); it
 * never repeats any other method. The node's help and README say exactly this.
 */
class HttpRequestSendOnceTest {
  /** A server that reads each request, counts the connection, and drops it without an answer. */
  private static final class Dropper implements AutoCloseable {
    final ServerSocket socket;
    final AtomicInteger connections = new AtomicInteger();

    Dropper() throws Exception {
      socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
      Thread t =
          new Thread(
              () -> {
                try {
                  while (true) {
                    var s = socket.accept();
                    connections.incrementAndGet();
                    try {
                      s.getInputStream().read(new byte[8192]); // the request, or the start of it
                      s.setSoLinger(true, 0); // a reset, as a server that crashed
                      s.close();
                    } catch (java.io.IOException e) {
                      // dropped anyway
                    }
                  }
                } catch (java.io.IOException e) {
                  // closed
                }
              },
              "dropper");
      t.setDaemon(true);
      t.start();
    }

    String url() {
      return "http://127.0.0.1:" + socket.getLocalPort() + "/x";
    }

    @Override
    public void close() throws Exception {
      socket.close();
    }
  }

  private int connectionsFor(String method, String body) throws Exception {
    try (var server = new Dropper()) {
      var node = new HttpRequestNode();
      var host =
          new TestHost<>(
              new HttpRequestNode.Config(
                  method, server.url(), Map.of(), body, null, 10, null, null, null, null));
      node.start(host);
      try {
        assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), host))
            .isInstanceOf(NodeError.class)
            .hasMessageStartingWith("The call failed");
        Thread.sleep(500); // a repeat, if there is one, comes within moments
        return server.connections.get();
      } finally {
        node.stop(host);
      }
    }
  }

  @Test
  void aRequestThatIsNotAGetOrAHeadIsSentOnceWhateverHappens() throws Exception {
    for (String method : new String[] {"POST", "PUT", "PATCH", "DELETE", "OPTIONS"}) {
      String body = method.equals("OPTIONS") ? null : "{\"a\":1}";
      assertThat(connectionsFor(method, body)).as(method + " sent").isEqualTo(1);
    }
  }

  @Test
  void aGetOrAHeadIsRepeatedOnlyByJavasClientAtMostFiveTimes() throws Exception {
    for (String method : new String[] {"GET", "HEAD"}) {
      assertThat(connectionsFor(method, null))
          .as(method + " attempts, as the help says: at most 5")
          .isBetween(1, 5);
    }
  }
}
