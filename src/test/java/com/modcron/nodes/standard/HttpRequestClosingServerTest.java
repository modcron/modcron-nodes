// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;
import org.junit.jupiter.api.Test;

/**
 * A server that ends the connection after each answer without saying so (an HTTP/1.0 device that
 * sends no "Connection: close"). Java's HTTP client keeps such a connection for the next call, and a
 * POST written into it fails with no answer, though the server never read it. The node never sends
 * that POST again (the same failure comes from a server that read the call and then closed), but
 * after the first such failure it stops reusing connections to that server.
 */
class HttpRequestClosingServerTest {

  /**
   * A stand-in on this machine. Each request's path is counted. {@code closes} says, per request
   * number (from 1), whether the server ends the connection after it; {@code readsAndDrops} whether
   * it reads the request, counts it as carried out, and ends the connection with no answer. A
   * connection it ends after an answer is ended {@code lingerMillis} later, without reading what
   * came meanwhile, as a slow device does: a request written into it then never arrives.
   */
  static final class StandIn implements AutoCloseable {
    final ServerSocket socket;
    final Map<String, AtomicInteger> got = new ConcurrentHashMap<>();
    final AtomicInteger connections = new AtomicInteger();
    final AtomicInteger requests = new AtomicInteger();

    final int lingerMillis;

    StandIn(String version, IntPredicate closes, IntPredicate readsAndDrops) throws IOException {
      this(version, closes, readsAndDrops, 0);
    }

    StandIn(String version, IntPredicate closes, IntPredicate readsAndDrops, int lingerMillis)
        throws IOException {
      this.lingerMillis = lingerMillis;
      socket = new ServerSocket(0, 4096, InetAddress.getLoopbackAddress());
      Thread t =
          Thread.ofPlatform()
              .daemon()
              .start(
                  () -> {
                    try {
                      while (true) {
                        Socket s = socket.accept();
                        connections.incrementAndGet();
                        Thread.ofVirtual().start(() -> serve(s, version, closes, readsAndDrops));
                      }
                    } catch (IOException closed) {
                      // the test is over
                    }
                  });
      t.setName("closing-stand-in");
    }

    private void serve(Socket s, String version, IntPredicate closes, IntPredicate readsAndDrops) {
      try (s) {
        InputStream in = new BufferedInputStream(s.getInputStream());
        OutputStream out = s.getOutputStream();
        while (true) {
          String path = readRequest(in);
          if (path == null) return;
          int n = requests.incrementAndGet();
          got.computeIfAbsent(path, k -> new AtomicInteger()).incrementAndGet();
          if (readsAndDrops.test(n)) return;
          out.write(
              (version + " 200 OK\r\nContent-Length: 2\r\n\r\nok").getBytes(StandardCharsets.US_ASCII));
          out.flush();
          if (closes.test(n)) {
            if (lingerMillis > 0) Thread.sleep(lingerMillis);
            return;
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (IOException e) {
        // the client went away
      }
    }

    /** The path of the next request, its headers and body read; null at the connection's end. */
    private static String readRequest(InputStream in) throws IOException {
      String first = line(in);
      if (first == null || first.isEmpty()) return null;
      int length = 0;
      for (String h; (h = line(in)) != null && !h.isEmpty(); ) {
        if (h.toLowerCase(java.util.Locale.ROOT).startsWith("content-length:")) {
          length = Integer.parseInt(h.substring(15).strip());
        }
      }
      in.readNBytes(length);
      return first.split(" ")[1];
    }

    private static String line(InputStream in) throws IOException {
      ByteArrayOutputStream b = new ByteArrayOutputStream();
      for (int c; (c = in.read()) >= 0; ) {
        if (c == '\n') return b.toString(StandardCharsets.US_ASCII).strip();
        b.write(c);
      }
      return b.size() == 0 ? null : b.toString(StandardCharsets.US_ASCII);
    }

    String url() {
      return "http://127.0.0.1:" + socket.getLocalPort();
    }

    int times(String path) {
      AtomicInteger n = got.get(path);
      return n == null ? 0 : n.get();
    }

    @Override
    public void close() throws IOException {
      socket.close();
    }
  }

  private static TestHost<HttpRequestNode.Config> post(String url) {
    return new TestHost<>(
        new HttpRequestNode.Config(
            "POST", url + "/{{payload.n}}", Map.of(), "{{payload.n}}", null, 10, null, null, null, null));
  }

  /** Numbered POSTs from four senders at once; the numbers that failed, each in its words. */
  private static List<String> sendNumbered(
      HttpRequestNode node, TestHost<HttpRequestNode.Config> host, String batch, int each)
      throws Exception {
    List<String> failed = java.util.Collections.synchronizedList(new ArrayList<>());
    ExecutorService senders = Executors.newFixedThreadPool(4);
    try {
      List<Future<?>> all = new ArrayList<>();
      for (int s = 0; s < 4; s++) {
        int sender = s;
        all.add(
            senders.submit(
                () -> {
                  for (int i = 0; i < each; i++) {
                    String n = batch + "-" + sender + "-" + i;
                    try {
                      node.onMessage(TestMessage.of("{\"n\":\"" + n + "\"}"), host);
                    } catch (NodeError e) {
                      failed.add(n + ": " + e.getMessage());
                    }
                  }
                  return null;
                }));
      }
      for (Future<?> f : all) f.get();
    } finally {
      senders.shutdown();
    }
    return failed;
  }

  @Test
  void aServerThatClosesAfterEachAnswerWithoutSayingSoGetsEveryNumberedPostExactlyOnce()
      throws Exception {
    // it ends each connection a moment after the answer, so a kept connection is still open when
    // the next call takes it: without the fix, about every other call fails
    try (var server = new StandIn("HTTP/1.0", n -> true, n -> false, 20)) {
      var node = new HttpRequestNode();
      var host = post(server.url());
      node.start(host);
      try {
        List<String> first = sendNumbered(node, host, "a", 500);
        List<String> second = sendNumbered(node, host, "b", 500);
        // before the node has seen this server close a connection, each sender may have one call
        // in flight on a connection the server is closing: at most one failure per sender
        assertThat(first).as("failures before the server was known").hasSizeLessThanOrEqualTo(4);
        assertThat(second).as("failures once the server is known").isEmpty();
        for (String f : first) {
          assertThat(f).contains(HttpRequestNode.MAY_HAVE_HAPPENED);
        }
        for (String batch : new String[] {"a", "b"}) {
          for (int s = 0; s < 4; s++) {
            for (int i = 0; i < 500; i++) {
              String n = batch + "-" + s + "-" + i;
              boolean failedOne = first.stream().anyMatch(f -> f.startsWith(n + ":"));
              assertThat(server.times("/" + n))
                  .as("times the server got " + n + (failedOne ? " (failed, never sent again)" : ""))
                  .isEqualTo(failedOne ? 0 : 1);
            }
          }
        }
      } finally {
        node.stop(host);
      }
    }
  }

  @Test
  void aPostTheServerReadOnAKeptConnectionAndThenClosedIsNeverSentAgain() throws Exception {
    // a server that keeps connections; it reads the second request, carries it out, and closes
    try (var server = new StandIn("HTTP/1.1", n -> false, n -> n == 2)) {
      var node = new HttpRequestNode();
      var host = post(server.url());
      node.start(host);
      try {
        node.onMessage(TestMessage.of("{\"n\":\"one\"}"), host);
        assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"n\":\"two\"}"), host))
            .isInstanceOf(NodeError.class)
            .hasMessageStartingWith("The call failed")
            .hasMessageContaining(HttpRequestNode.MAY_HAVE_HAPPENED);
        node.onMessage(TestMessage.of("{\"n\":\"three\"}"), host);
        assertThat(server.times("/two")).as("times the server got the call it carried out").isEqualTo(1);
        assertThat(server.times("/three")).isEqualTo(1);
        assertThat(server.connections.get())
            .as("the first two calls shared one connection; the third had a new one")
            .isEqualTo(2);
      } finally {
        node.stop(host);
      }
    }
  }

  @Test
  void oneNodesFailureGivesAnotherNodeCallingTheSameServerNewConnectionsToo() throws Exception {
    // nodes with the same trust and proxy share one client: what one learns, the other uses
    try (var server = new StandIn("HTTP/1.0", n -> true, n -> false, 20)) {
      var first = new HttpRequestNode();
      var second = new HttpRequestNode();
      var firstHost = post(server.url());
      var secondHost = post(server.url());
      first.start(firstHost);
      second.start(secondHost);
      try {
        boolean marked = false;
        for (int i = 0; i < 20 && !marked; i++) {
          try {
            first.onMessage(TestMessage.of("{\"n\":\"first" + i + "\"}"), firstHost);
          } catch (NodeError expected) {
            marked = true; // a kept connection the server was ending
          }
        }
        assertThat(marked).as("the first node's call failed on a kept connection").isTrue();
        int connections = server.connections.get();
        for (int i = 0; i < 50; i++) {
          second.onMessage(TestMessage.of("{\"n\":\"second" + i + "\"}"), secondHost);
        }
        assertThat(server.connections.get() - connections)
            .as("connections for the second node's 50 calls, none of which failed")
            .isEqualTo(50);
      } finally {
        second.stop(secondHost);
        first.stop(firstHost);
      }
    }
  }

  @Test
  void aServerThatKeepsItsConnectionsStillHasThemReused() throws Exception {
    try (var server = new StandIn("HTTP/1.1", n -> false, n -> false)) {
      var node = new HttpRequestNode();
      var host = post(server.url());
      node.start(host);
      try {
        for (int i = 0; i < 50; i++) node.onMessage(TestMessage.of("{\"n\":\"k" + i + "\"}"), host);
        assertThat(server.connections.get()).as("connections for 50 calls one after another").isEqualTo(1);
      } finally {
        node.stop(host);
      }
    }
  }

  /**
   * The files this JVM holds open. Each of Java's HTTP clients holds a selector (on Linux an epoll
   * and an event file) until it is shut down; its selector's thread is a virtual one, which a
   * thread list does not show.
   */
  private static long openFiles() throws IOException {
    try (var files = java.nio.file.Files.list(java.nio.file.Path.of("/proc/self/fd"))) {
      return files.count();
    }
  }

  @Test
  void callsToAServerKnownToCloseLeaveNoClientsOpenBehind() throws Exception {
    // the server ends each connection a moment after its answer: a call on a kept one fails
    try (var server = new StandIn("HTTP/1.0", n -> true, n -> false, 20)) {
      var node = new HttpRequestNode();
      var host = post(server.url());
      node.start(host);
      try {
        boolean marked = false;
        for (int i = 0; i < 20 && !marked; i++) {
          try {
            node.onMessage(TestMessage.of("{\"n\":\"warm" + i + "\"}"), host);
          } catch (NodeError expected) {
            marked = true; // a kept connection the server was ending
          }
        }
        assertThat(marked).as("a call failed on a kept connection, so the server is known").isTrue();
        int connections = server.connections.get();
        org.junit.jupiter.api.Assumptions.assumeTrue(
            java.nio.file.Files.isDirectory(java.nio.file.Path.of("/proc/self/fd")), "Linux");
        long before = openFiles();
        long most = before;
        for (int i = 0; i < 200; i++) {
          node.onMessage(TestMessage.of("{\"n\":\"t" + i + "\"}"), host);
          if (i % 10 == 9) most = Math.max(most, openFiles());
        }
        // each call's client is shut down as the call ends; its selector closes a moment later. The
        // stand-in's own sockets, each held a moment after its answer, are files of this JVM too;
        // 200 clients left open would hold at least two files each
        assertThat(most)
            .as("open files at most, during 200 calls each on a client of its own (before: " + before + ")")
            .isLessThanOrEqualTo(before + 100);
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (openFiles() > before + 2 && System.nanoTime() < deadline) Thread.sleep(20);
        assertThat(openFiles()).as("open files after them").isLessThanOrEqualTo(before + 2);
        assertThat(server.connections.get() - connections).as("one connection per call").isEqualTo(200);
      } finally {
        node.stop(host);
      }
    }
  }

  @Test
  void onlyAConnectionEndedBeforeAnyAnswerMarksTheServer() {
    var ended = new IOException("HTTP/1.1 header parser received no bytes");
    assertThat(HttpRequestNode.endedBeforeAnswer(ended)).as("ended before any answer").isTrue();
    assertThat(HttpRequestNode.endedBeforeAnswer(new java.util.concurrent.ExecutionException(ended)))
        .as("the same, as a stream-body call reports it")
        .isTrue();
    // none of these says how the server ends its connections
    for (Throwable t :
        new Throwable[] {
          new java.net.http.HttpConnectTimeoutException("HTTP connect timed out"),
          new java.net.http.HttpTimeoutException("request timed out"),
          new java.net.ConnectException("Connection refused"),
          new javax.net.ssl.SSLHandshakeException("PKIX path building failed"),
          new IllegalStateException("not an I/O failure")
        }) {
      assertThat(HttpRequestNode.endedBeforeAnswer(t)).as(t.toString()).isFalse();
      assertThat(HttpRequestNode.endedBeforeAnswer(new java.util.concurrent.ExecutionException(t)))
          .as(t + ", as a stream-body call reports it")
          .isFalse();
    }
  }

  @Test
  void aStreamBodyCallThatRunsOutOfTimeDoesNotMarkTheServer() throws Exception {
    // a server that takes the connection and the request and never answers
    try (var silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        var rig = new StreamInRig(null, null)) {
      List<Socket> held = java.util.Collections.synchronizedList(new ArrayList<>());
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  while (true) {
                    Socket s = silent.accept();
                    held.add(s);
                    Thread.ofVirtual().start(() -> {
                      try {
                        s.getInputStream().transferTo(OutputStream.nullOutputStream());
                      } catch (IOException e) {
                        // closed
                      }
                    });
                  }
                } catch (IOException closed) {
                  // the test is over
                }
              });
      String url = "http://127.0.0.1:" + silent.getLocalPort() + "/x";
      rig.proxiedUpload("/x", Map.of(), false, Map.of("url", url, "timeoutSeconds", 1)).deploy();
      rig.post(1024);
      assertThat(HttpRequestStreamBodyFlowTest.await("error").error().what()).contains("No answer within");
      java.net.URI uri = java.net.URI.create(url);
      synchronized (HttpRequestNode.POOLS) {
        assertThat(HttpRequestNode.POOLS).as("the node's shared client, held while it runs").isNotEmpty();
        assertThat(HttpRequestNode.POOLS.values())
            .as("shared clients that take the silent server for one that ends its connections")
            .noneMatch(p -> p.isClosing(uri));
      }
      for (Socket s : held) s.close();
    }
  }

  /** Whether any shared client takes the server at {@code url} for one that ends its connections. */
  private static boolean marked(String url) {
    java.net.URI uri = java.net.URI.create(url);
    synchronized (HttpRequestNode.POOLS) {
      return HttpRequestNode.POOLS.values().stream().anyMatch(p -> p.isClosing(uri));
    }
  }

  /** A port on this machine where nothing listens: a connection to it is refused. */
  private static int refusingPort() throws IOException {
    try (var s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      return s.getLocalPort();
    }
  }

  @Test
  void aStreamBodyCallWhoseConnectionEndsBeforeAnyAnswerMarksTheServer() throws Exception {
    // a server that reads the whole request, body too, and ends the connection with no answer
    try (var server = new StandIn("HTTP/1.1", n -> false, n -> true);
        var rig = new StreamInRig(null, null)) {
      String url = server.url() + "/x";
      rig.proxiedUpload("/x", Map.of(), false, Map.of("url", url)).deploy();
      assertThat(marked(url)).as("before the call").isFalse();
      rig.post(1024);
      assertThat(HttpRequestStreamBodyFlowTest.await("error").error().what())
          .contains("may or may not have been carried out");
      assertThat(server.times("/x")).as("times the server got the call").isEqualTo(1);
      assertThat(marked(url)).as("after a stream-body call ended before any answer").isTrue();
    }
  }

  @Test
  void aStreamBodyCallThatIsRefusedDoesNotMarkTheServer() throws Exception {
    try (var rig = new StreamInRig(null, null)) {
      String url = "http://127.0.0.1:" + refusingPort() + "/x";
      rig.proxiedUpload("/x", Map.of(), false, Map.of("url", url)).deploy();
      rig.post(1024);
      assertThat(HttpRequestStreamBodyFlowTest.await("error").error().what()).contains("The call failed");
      synchronized (HttpRequestNode.POOLS) {
        assertThat(HttpRequestNode.POOLS).as("the node's shared client, held while it runs").isNotEmpty();
      }
      assertThat(marked(url)).as("after a refused stream-body call").isFalse();
    }
  }

  @Test
  void aCallThatIsRefusedDoesNotMarkTheServer() throws Exception {
    String url = "http://127.0.0.1:" + refusingPort();
    var node = new HttpRequestNode();
    var host = post(url);
    node.start(host);
    try {
      assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"n\":\"r\"}"), host))
          .isInstanceOf(NodeError.class)
          .hasMessageStartingWith("The call failed");
      assertThat(marked(url + "/r")).as("after a refused call").isFalse();
    } finally {
      node.stop(host);
    }
  }

  @Test
  void aCallWhoseAnswerBreaksOffDoesNotMarkTheServer() throws Exception {
    // the answer's head arrives, then 10 of the 100 bytes it announced, then the connection ends
    try (var server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  while (true) {
                    try (Socket s = server.accept()) {
                      StandIn.readRequest(new BufferedInputStream(s.getInputStream()));
                      s.getOutputStream()
                          .write(
                              "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n0123456789"
                                  .getBytes(StandardCharsets.US_ASCII));
                      s.getOutputStream().flush();
                    }
                  }
                } catch (IOException closed) {
                  // the test is over
                }
              });
      String url = "http://127.0.0.1:" + server.getLocalPort();
      var node = new HttpRequestNode();
      var host = post(url);
      node.start(host);
      try {
        assertThatThrownBy(() -> node.onMessage(TestMessage.of("{\"n\":\"cut\"}"), host))
            .isInstanceOf(NodeError.class);
        assertThat(marked(url + "/cut")).as("after an answer that broke off").isFalse();
      } finally {
        node.stop(host);
      }
    }
  }

  @Test
  void whenEveryNodeHasStoppedTheMarksAreGone() throws Exception {
    try (var server = new StandIn("HTTP/1.0", n -> true, n -> false, 20)) {
      String url = server.url() + "/x";
      var node = new HttpRequestNode();
      var host = post(server.url());
      node.start(host);
      boolean failed = false;
      try {
        for (int i = 0; i < 20 && !failed; i++) {
          try {
            node.onMessage(TestMessage.of("{\"n\":\"m" + i + "\"}"), host);
          } catch (NodeError expected) {
            failed = true;
          }
        }
        assertThat(failed).as("a call failed on a kept connection").isTrue();
        assertThat(marked(url)).as("while the node runs").isTrue();
        for (int i = 0; i < 5; i++) {
          node.onMessage(TestMessage.of("{\"n\":\"after" + i + "\"}"), host); // each its own client
        }
      } finally {
        node.stop(host);
      }
      assertThat(marked(url)).as("after every HTTP Request node has stopped").isFalse();
    }
  }

  @Test
  void aServerIsItsSchemeHostAndPort() {
    assertThat(HttpRequestNode.origin(java.net.URI.create("http://Device.Local/a")))
        .isEqualTo(HttpRequestNode.origin(java.net.URI.create("http://device.local:80/b?c=1")))
        .isEqualTo("http://device.local:80");
    assertThat(HttpRequestNode.origin(java.net.URI.create("https://device.local/a")))
        .isEqualTo(HttpRequestNode.origin(java.net.URI.create("HTTPS://device.local:443/b")))
        .isEqualTo("https://device.local:443");
    assertThat(HttpRequestNode.origin(java.net.URI.create("http://device.local:8080/a")))
        .isEqualTo("http://device.local:8080");
  }

  @Test
  void aSharedClientRemembersAtMostTheLimitOfServersAndAClientOfOneCallNone() {
    var shared =
        new HttpRequestNode.Pool(
            new HttpRequestNode.PoolKey(com.modcron.node.TlsTrust.VERIFIED, "none"),
            null,
            java.net.http.HttpClient.newBuilder());
    int limit = HttpRequestNode.MAX_CLOSING_SERVERS;
    for (int i = 0; i <= limit; i++) {
      shared.closes(java.net.URI.create("http://h" + i + ".local/"));
    }
    assertThat(shared.isClosing(java.net.URI.create("http://h0.local/x"))).as("the first").isTrue();
    assertThat(shared.isClosing(java.net.URI.create("http://h" + (limit - 1) + ".local/x")))
        .as("the last within the limit")
        .isTrue();
    assertThat(shared.isClosing(java.net.URI.create("http://h" + limit + ".local/x")))
        .as("one past the limit")
        .isFalse();
    var one =
        new HttpRequestNode.Pool(
            new HttpRequestNode.PoolKey(com.modcron.node.TlsTrust.VERIFIED, "none"), null, null);
    one.closes(java.net.URI.create("http://h0.local/"));
    assertThat(one.isClosing(java.net.URI.create("http://h0.local/"))).as("a client of one call").isFalse();
  }

  @Test
  void theHelpSaysConnectionsToAServerThatClosesThemAreNotReused() {
    String help = HttpRequestNode.class.getAnnotation(NodeType.class).description();
    assertThat(help.replace("\n", " "))
        .contains(
            "When a server ends its connections without saying so (an older device that answers"
                + " HTTP/1.0, say), the node notices it at the first call that fails, and from then"
                + " on every call to it gets a new connection instead of reusing one.");
  }
}
