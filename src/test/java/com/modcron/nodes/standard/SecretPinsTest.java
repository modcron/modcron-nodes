// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import com.modcron.testing.NodeHarness;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Words that come from elsewhere and would quote a filled secret: the HTTP client's failure words
 * (quoting what a server answered), in any form the value may take there, and a script's output
 * that Execute Script quotes on a failure. Each shows the secret by its name (or blanked), never
 * the value.
 */
class SecretPinsTest {
  /** Needs encoding (space, '@', '/', a non-ASCII letter, '+'); holds the other secret inside it. */
  static final String OUTER = "ab c@d/\u00e4+x";

  static final String INNER = "ab";

  /** A server whose answer is a status line the HTTP client refuses, quoting the request path and the value. */
  static final class Quoting implements AutoCloseable {
    final ServerSocket server = new ServerSocket(0, 5, InetAddress.getLoopbackAddress());
    final Thread thread;

    Quoting() throws Exception {
      thread =
          Thread.ofVirtual()
              .start(
                  () -> {
                    while (!server.isClosed()) {
                      try (Socket s = server.accept()) {
                        InputStream in = s.getInputStream();
                        StringBuilder line = new StringBuilder();
                        int c;
                        while ((c = in.read()) >= 0 && c != '\n') line.append((char) c);
                        String path = line.toString().split(" ")[1];
                        String plus = path.replace("%20", "+");
                        OutputStream out = s.getOutputStream();
                        out.write(
                            ("NOT-HTTP " + path + " " + plus + " " + OUTER + " " + INNER + "\r\n\r\n")
                                .getBytes(StandardCharsets.ISO_8859_1));
                        out.flush();
                      } catch (Exception e) {
                        // closed
                      }
                    }
                  });
    }

    int port() {
      return server.getLocalPort();
    }

    @Override
    public void close() throws Exception {
      server.close();
    }
  }

  @Test
  void theHttpClientsFailureWordsShowEachSecretByNameInEveryForm() throws Exception {
    try (Quoting q = new Quoting()) {
      Map<String, Object> v = new LinkedHashMap<>();
      v.put("method", "GET");
      v.put("timeoutSeconds", 5);
      // the inner one first: a value inside another is never cut out of it
      v.put("url", "http://127.0.0.1:" + q.port() + "/{{secrets.i}}/{{secrets.o}}");
      var host = new TestHost<>(Configs.build(HttpRequestNode.Config.class, v));
      var m = TestMessage.of("{}").withSecret("i", INNER).withSecret("o", OUTER);
      NodeError e =
          org.assertj.core.api.Assertions.catchThrowableOfType(NodeError.class, () -> new HttpRequestNode().onMessage(m, host));
      assertThat(e).isNotNull();
      String words = e.getMessage();
      assertThat(words).startsWith("The call failed: ");
      assertThat(words).contains(Path.shownSecret("o")).contains(Path.shownSecret("i"));
      for (String piece : List.of("c@d", "c%40d", "%C3%A4", "ab%20", "ab+c", " ab ", "/ab/"))
        assertThat(words).as(piece).doesNotContain(piece);
      assertThat(SecretSweep.whereShown(host, null, e, OUTER)).isEmpty();
    }
  }

  @Test
  void aScriptsOutputQuotedOnAFailureHoldsNoSecretItWasGiven() throws Exception {
    try (ScriptFolders f =
            new ScriptFolders()
                .script(
                    "tell.sh",
                    "#!/bin/sh\necho \"arg $1\" >&2\necho \"env $TOKEN\" >&2\necho \"in $(cat)\" >&2\nexit 5\n")
                .readOnly();
        NodeHarness h =
            ExecuteScriptTest.node(
                    f,
                    ExecuteScriptTest.cfg(
                        "tell.sh",
                        "nonZeroIsError", true,
                        "arguments", List.of("{{secrets.a}}"),
                        "environment", List.of(Map.of("name", "TOKEN", "value", "{{secrets.e}}")),
                        "stdinFrom", "payload-text",
                        "textPath", "secrets.n"))
                .secret("a", "arg-s3cr3t")
                .secret("e", "env-s3cr3t")
                .secret("n", "stdin-s3cr3t")
                .start()) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).contains("exit code 5").contains("arg •••").contains("env •••").contains("in •••");
      for (String v : List.of("arg-s3cr3t", "env-s3cr3t", "stdin-s3cr3t"))
        assertThat(what + String.join("\n", h.log())).as(v).doesNotContain(v);
    }
  }
}
