// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Map;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * TLS with certificates made in the test (keytool, which comes with the JDK): the node trusts what
 * the system trusts, so the test makes the system's default trust its own certificate, and a second
 * certificate that is not trusted shows what a device with a self-signed certificate gets.
 */
class TcpTlsTest {
  static Keys trusted;
  static Keys stranger;

  record Keys(KeyStore store) {}

  static SSLContext before;

  NodeHarness h;
  SSLServerSocket server;

  @org.junit.jupiter.api.AfterAll
  static void putTheSystemsTrustBack() throws Exception {
    // other tests in this JVM (HTTP Request, WebSocket, MQTT with TLS) use the default again
    if (before != null) SSLContext.setDefault(before);
  }

  @BeforeAll
  static void certificates() throws Exception {
    before = SSLContext.getDefault();
    trusted = make("localhost");
    stranger = make("localhost");
    // The node's connections use the JVM's default TLS settings (its trusted certificates).
    var tm = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    KeyStore trust = KeyStore.getInstance("PKCS12");
    trust.load(null, null);
    trust.setCertificateEntry("test", trusted.store().getCertificate("t"));
    tm.init(trust);
    SSLContext ctx = SSLContext.getInstance("TLS");
    ctx.init(null, tm.getTrustManagers(), null);
    SSLContext.setDefault(ctx);
  }

  static Keys make(String name) throws Exception {
    Path dir = Files.createTempDirectory("modcron-tls");
    Path file = dir.resolve("keys.p12");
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
                "CN=" + name,
                "-ext",
                "SAN=dns:" + name,
                "-validity",
                "2",
                "-storetype",
                "PKCS12",
                "-keystore",
                file.toString(),
                "-storepass",
                "changeit")
            .redirectErrorStream(true)
            .start();
    p.getInputStream().readAllBytes();
    assertThat(p.waitFor()).isZero();
    KeyStore ks = KeyStore.getInstance("PKCS12");
    try (var in = Files.newInputStream(file)) {
      ks.load(in, "changeit".toCharArray());
    }
    return new Keys(ks);
  }

  /** A TLS server on this machine that answers each line with {@code secure: <line>}. */
  SSLServerSocket serve(Keys keys) throws Exception {
    var kmf = KeyManagerFactory.getInstance("SunX509");
    kmf.init(keys.store(), "changeit".toCharArray());
    SSLContext ctx = SSLContext.getInstance("TLS");
    ctx.init(kmf.getKeyManagers(), null, null);
    SSLServerSocket s =
        (SSLServerSocket)
            ctx.getServerSocketFactory().createServerSocket(0, 5, InetAddress.getByName("127.0.0.1"));
    Thread.ofPlatform()
        .daemon()
        .start(
            () -> {
              while (!s.isClosed()) {
                try {
                  var c = s.accept();
                  Thread.ofPlatform()
                      .daemon()
                      .start(
                          () -> {
                            try (c) {
                              InputStream in = c.getInputStream();
                              OutputStream out = c.getOutputStream();
                              byte[] b = new byte[1000];
                              int n = in.read(b);
                              String line = new String(b, 0, n, StandardCharsets.UTF_8).strip();
                              out.write(("secure: " + line + "\n").getBytes(StandardCharsets.UTF_8));
                              out.flush();
                              Thread.sleep(300);
                            } catch (Exception e) {
                              // the handshake was refused by the node, or the test ended
                            }
                          });
                } catch (java.io.IOException e) {
                  return;
                }
              }
            });
    server = s;
    return s;
  }

  @AfterEach
  void stop() throws Exception {
    if (h != null) h.close();
    if (server != null) server.close();
  }

  @Test
  void aTrustedCertificateForTheHostGivesAnAnswerOverTls() throws Exception {
    serve(trusted);
    h =
        NodeHarness.of(TcpRequest.class)
            .config(Map.of("host", "localhost", "port", server.getLocalPort(), "tls", true))
            .start();
    h.send("\"hello\"");
    assertThat(h.next("out").payload().asString()).isEqualTo("secure: hello");
  }

  @Test
  void tcpOutWritesOverTlsToo() throws Exception {
    serve(trusted);
    h =
        NodeHarness.of(TcpOut.class)
            .config(Map.of("host", "localhost", "port", server.getLocalPort(), "tls", true))
            .start();
    h.send("\"hello\"");
    assertThat(h.next("out").payload().asString()).isEqualTo("hello");
  }

  @Test
  void aSelfSignedCertificateTheSystemDoesNotTrustIsRefusedInWords() throws Exception {
    serve(stranger);
    h =
        NodeHarness.of(TcpRequest.class)
            .config(Map.of("host", "localhost", "port", server.getLocalPort(), "tls", true))
            .start();
    h.send("\"hello\"");
    var e = h.nextError();
    assertThat(e.error().what()).startsWith("Could not speak TLS with localhost:" + server.getLocalPort());
    assertThat(e.payload().asString()).isEqualTo("hello");
  }

  @Test
  void aCertificateForAnotherNameIsRefused() throws Exception {
    serve(trusted); // names localhost, not 127.0.0.1
    h =
        NodeHarness.of(TcpRequest.class)
            .config(Map.of("host", "127.0.0.1", "port", server.getLocalPort(), "tls", true))
            .start();
    h.send("\"hello\"");
    assertThat(h.nextError().error().what()).startsWith("Could not speak TLS with 127.0.0.1:");
  }
}
