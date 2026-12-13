// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.configuration.ReplyConnection;
import com.modcron.engine.configuration.StreamConnection;
import com.modcron.node.HttpReply;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP In → HTTP Request (Answer as: stream, While a stream is open: is ignored) on a real engine
 * against a local server that keeps its answer open: a request that arrives while the stream is
 * open is answered at once, in words, and not left to wait out its time limit for a 504.
 */
class HttpRequestIgnoredCallerFlowTest {
  /** How long a caller waits for the flow in these tests: far longer than the test lets it. */
  static final int WAIT_SECONDS = 25;

  static final String NAME = "Live feed";

  final HttpInReplyConnectorFlowTest.Listener listener = new HttpInReplyConnectorFlowTest.Listener();
  final AtomicInteger calls = new AtomicInteger();
  final CountDownLatch end = new CountDownLatch(1);
  final String id = "feed-" + UUID.randomUUID();
  HttpServer server;
  Engine engine;

  @BeforeEach
  void up() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setExecutor(java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor());
    server.createContext(
        "/hold",
        x -> {
          calls.incrementAndGet();
          x.getResponseHeaders().add("Content-Type", "text/plain");
          x.sendResponseHeaders(200, 0);
          try (OutputStream out = x.getResponseBody()) {
            out.write("first line\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            end.await(60, TimeUnit.SECONDS); // the answer stays open until the test lets it go
          } catch (IOException | InterruptedException gone) {
            Thread.currentThread().interrupt();
          }
        });
    server.start();
  }

  @AfterEach
  void down() {
    end.countDown();
    if (engine != null) engine.close();
    server.stop(0);
    FilePagesFlowTest.Sink.GOT.clear();
  }

  void deploy(String reply, boolean answerWithHttpResponse) {
    List<Node> nodes = new ArrayList<>();
    nodes.add(
        FilePagesFlowTest.node(
            "h", "http-in", Map.of("path", "/p", "reply", reply, "waitSeconds", WAIT_SECONDS)));
    nodes.add(
        new Node(
            id,
            null,
            NAME,
            "http-request",
            Json.MAPPER.valueToTree(
                Map.of(
                    "url",
                    "http://127.0.0.1:" + server.getAddress().getPort() + "/hold",
                    "answerAs",
                    "stream",
                    "whileOpen",
                    "is ignored")),
            null,
            null));
    nodes.add(FilePagesFlowTest.node("buffer", "stream-buffer", Map.of("markEnd", "no")));
    nodes.add(FilePagesFlowTest.node("lines", "pages-test-sink", Map.of("key", "lines")));
    nodes.add(FilePagesFlowTest.node("error", "pages-test-sink", Map.of("key", "error")));
    List<Connection> wires = new ArrayList<>();
    wires.add(FilePagesFlowTest.wire("h", "out", id));
    wires.add(FilePagesFlowTest.wire(id, "error", "error"));
    wires.add(FilePagesFlowTest.wire("buffer", "out", "lines"));
    wires.add(FilePagesFlowTest.wire("buffer", "error", "error"));
    List<ReplyConnection> replies = new ArrayList<>();
    if (answerWithHttpResponse) {
      nodes.add(FilePagesFlowTest.node("r", "http-response", Map.of("status", 200)));
      wires.add(FilePagesFlowTest.wire(id, "out", "r"));
    } else {
      replies.add(HttpInReplyConnectorFlowTest.reply(id, "out", "h"));
    }
    var pipes =
        List.of(
            new StreamConnection(
                "pipe",
                new StreamConnection.From(id, "stream"),
                new StreamConnection.To("buffer", "in"),
                null));
    var flow =
        new Flow("f", "default", "f", "", nodes, wires, List.of(), List.of(), null, null, pipes)
            .withReplyConnections(replies);
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(
                HttpIn.class,
                HttpResponse.class,
                HttpRequestNode.class,
                StreamBuffer.class,
                FilePagesFlowTest.Sink.class)
            .httpListener(listener)
            .build();
    engine.start();
    engine.configure().putFlow(flow);
    var problems = engine.configure().check().problems();
    assertThat(problems.stream().filter(p -> p.severity().name().equals("ERROR")).toList())
        .isEmpty();
    engine.configure().deploy("test");
  }

  void theCallerOfAnIgnoredMessageIsAnsweredAtOnce() throws Exception {
    CompletableFuture<HttpReply> first = listener.request("/p", "{}");
    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while ((HttpRequestNode.open(id) < 1 || calls.get() < 1) && System.nanoTime() < until) Thread.sleep(10);
    assertThat(HttpRequestNode.open(id)).as("the stream is open").isEqualTo(1);
    assertThat(calls).hasValue(1);

    long start = System.nanoTime();
    HttpReply second = listener.request("/p", "{}").get(5, TimeUnit.SECONDS);
    long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

    assertThat(second.status()).isEqualTo(503);
    assertThat(new String(second.body(), StandardCharsets.UTF_8))
        .isEqualTo(
            "'" + NAME + "' already has a stream open and ignores new messages until it ends");
    assertThat(second.headers()).containsEntry("Retry-After", "5");
    assertThat(millis).as("answered at once, not after its wait of " + WAIT_SECONDS + " s").isLessThan(3_000);
    // what stays as it was: dropped without an error, counted, and the open stream undisturbed
    assertThat(calls).hasValue(1);
    assertThat(HttpRequestNode.IGNORED.get(id)).hasValue(1);
    assertThat(FilePagesFlowTest.Sink.of("error")).isEmpty();
    assertThat(first.isDone()).as("the first caller still waits for its stream's answer").isFalse();
  }

  @Test
  void aCallerWaitingForAnHttpResponseIsAnsweredAtOnceWhenItsMessageIsIgnored() throws Exception {
    deploy("wait", true);
    theCallerOfAnIgnoredMessageIsAnsweredAtOnce();
  }

  @Test
  void aCallerHeldForTheReplyConnectorIsAnsweredAtOnceWhenItsMessageIsIgnored() throws Exception {
    deploy("connector", false);
    theCallerOfAnIgnoredMessageIsAnsweredAtOnce();
  }
}
