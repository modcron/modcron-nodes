// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.testing.NodeHarness;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.List;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;

/**
 * A self-signed certificate made in the test with keytool (it comes with the JDK), for a name the
 * stand-in servers do not have, so both its chain and its name are wrong: what a device on a
 * company network often has. Stand-in servers with it (HTTPS, a TLS socket) and the words the
 * server's checks say about it.
 */
final class SelfSigned {
  private SelfSigned() {}

  /** What the engine draft check and node log say about a node not checking certificates. */
  static String skipsLine(String nodeName) {
    return "'"
        + nodeName
        + "' does not check the server's certificate: anything it sends can be read or changed on"
        + " the way.";
  }

  /** Core's refusal of a certificate no trusted authority vouches for, naming both ways out. */
  static String untrusted(String host) {
    return "The certificate of "
        + host
        + " is not one this server trusts. Put its authority's certificate in"
        + " modcron.tls.extra-certificates and restart, or turn on this node's option not to check"
        + " the server's certificate, if it has one.";
  }

  /** A TLS context serving a new self-signed certificate for {@code device.example}. */
  static SSLContext serverContext() throws Exception {
    Path dir = Files.createTempDirectory("modcron-self-signed");
    Path store = dir.resolve("device.p12");
    Process p =
        new ProcessBuilder(
                List.of(
                    Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                    "-genkeypair",
                    "-alias",
                    "device",
                    "-keyalg",
                    "EC",
                    "-dname",
                    "CN=device.example",
                    "-ext",
                    "san=dns:device.example",
                    "-validity",
                    "3",
                    "-storetype",
                    "PKCS12",
                    "-keystore",
                    store.toString(),
                    "-storepass",
                    "changeit"))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    if (p.waitFor() != 0) throw new IllegalStateException(out);
    KeyStore ks = KeyStore.getInstance("PKCS12");
    try (var in = Files.newInputStream(store)) {
      ks.load(in, "changeit".toCharArray());
    }
    var kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    kmf.init(ks, "changeit".toCharArray());
    SSLContext ctx = SSLContext.getInstance("TLS");
    ctx.init(kmf.getKeyManagers(), null, null);
    Files.deleteIfExists(store);
    Files.deleteIfExists(dir);
    return ctx;
  }

  /** An HTTPS server on 127.0.0.1 answering every request with {@code {"secure":true}}. */
  static com.sun.net.httpserver.HttpsServer https() throws Exception {
    var https =
        com.sun.net.httpserver.HttpsServer.create(
            new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    https.setHttpsConfigurator(new com.sun.net.httpserver.HttpsConfigurator(serverContext()));
    https.createContext(
        "/",
        ex -> {
          ex.getRequestBody().readAllBytes();
          byte[] b = "{\"secure\":true}".getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    https.start();
    return https;
  }

  /**
   * A TLS server socket on 127.0.0.1 that answers each line it reads with {@code "secure: <line>"},
   * on threads of its own until it is closed.
   */
  static SSLServerSocket lineEcho() throws Exception {
    SSLServerSocket s =
        (SSLServerSocket)
            serverContext()
                .getServerSocketFactory()
                .createServerSocket(0, 5, InetAddress.getLoopbackAddress());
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
                              var in =
                                  new java.io.BufferedReader(
                                      new java.io.InputStreamReader(
                                          c.getInputStream(), StandardCharsets.UTF_8));
                              var out = c.getOutputStream();
                              for (String line; (line = in.readLine()) != null; ) {
                                out.write(
                                    ("secure: " + line + "\n").getBytes(StandardCharsets.UTF_8));
                                out.flush();
                              }
                            } catch (Exception e) {
                              // the node refused the handshake, or the test ended
                            }
                          });
                } catch (java.io.IOException e) {
                  return;
                }
              }
            });
    return s;
  }

  /**
   * A wss:// server on 127.0.0.1, as small as a WebSocket server can be: it takes the opening
   * handshake, sends one text frame "hello" and keeps the connection until the client or the test
   * closes it.
   */
  static SSLServerSocket wssHello() throws Exception {
    SSLServerSocket s =
        (SSLServerSocket)
            serverContext()
                .getServerSocketFactory()
                .createServerSocket(0, 5, InetAddress.getLoopbackAddress());
    Thread.ofPlatform()
        .daemon()
        .start(
            () -> {
              while (!s.isClosed()) {
                try {
                  var c = s.accept();
                  Thread.ofPlatform().daemon().start(() -> helloOver(c));
                } catch (java.io.IOException e) {
                  return;
                }
              }
            });
    return s;
  }

  private static void helloOver(java.net.Socket c) {
    try (c) {
      var in =
          new java.io.BufferedReader(
              new java.io.InputStreamReader(c.getInputStream(), StandardCharsets.ISO_8859_1));
      String key = null;
      for (String line; (line = in.readLine()) != null && !line.isEmpty(); ) {
        if (line.toLowerCase(java.util.Locale.ROOT).startsWith("sec-websocket-key:"))
          key = line.substring(line.indexOf(':') + 1).strip();
      }
      String accept =
          java.util.Base64.getEncoder()
              .encodeToString(
                  java.security.MessageDigest.getInstance("SHA-1")
                      .digest(
                          (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
                              .getBytes(StandardCharsets.ISO_8859_1)));
      var out = c.getOutputStream();
      out.write(
          ("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  + "Sec-WebSocket-Accept: "
                  + accept
                  + "\r\n\r\n")
              .getBytes(StandardCharsets.ISO_8859_1));
      byte[] hello = "hello".getBytes(StandardCharsets.UTF_8);
      out.write(new byte[] {(byte) 0x81, (byte) hello.length});
      out.write(hello);
      out.flush();
      while (c.getInputStream().read() >= 0) {
        // until the client goes
      }
    } catch (Exception e) {
      // the client refused the handshake, or the test ended
    }
  }

  /** The draft check's warnings for the node under test. */
  static List<String> warnings(NodeHarness h) {
    return h.engine().configure().check().problems().stream()
        .filter(p -> p.severity() == com.modcron.node.Severity.WARNING)
        .filter(p -> NodeHarness.NODE_ID.equals(p.nodeId()))
        .map(com.modcron.engine.configuration.DraftProblem::message)
        .toList();
  }

  /** Whether {@code GET /running} marks the node under test as not checking certificates. */
  static boolean markedRunning(NodeHarness h) {
    return h.engine().monitor().runningSkipsTlsChecks().contains(NodeHarness.NODE_ID);
  }
}
