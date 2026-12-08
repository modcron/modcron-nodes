// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.configuration.ReplyConnection;
import com.modcron.engine.spi.HttpListener;
import com.modcron.node.Field;
import com.modcron.node.HttpHandler;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.PendingReply;
import com.modcron.node.ProcessNode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP In and the reply connector in a real engine: a request is answered by whatever node of the
 * flow is wired back to it, an HTTP Response downstream still works, and each exchange ends in one
 * answer and one {@code done}.
 */
class HttpInReplyConnectorFlowTest {

  /** Passes the message on. */
  @NodeType(id = "reply-test-pass", name = "Pass", category = "functions")
  public static class Pass implements ProcessNode<NoConfig> {
    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) {
      return Outputs.to("out", in);
    }
  }

  /** Passes the message on after a pause. */
  @NodeType(id = "reply-test-pause", name = "Pause", category = "functions")
  public static class Pause implements ProcessNode<Pause.Config> {
    public record Config(@Field Integer millis) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
      try {
        Thread.sleep(host.config().millis());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return Outputs.to("out", in);
    }
  }

  /** The server's HTTP listener for flows, as the test is the client. */
  static final class Listener implements HttpListener {
    final Map<String, HttpHandler> routes = new ConcurrentHashMap<>();

    @Override
    public com.modcron.node.Registration register(Route route, HttpHandler handler) {
      routes.put(route.path(), handler);
      return () -> routes.remove(route.path(), handler);
    }

    /** Sends a request and gives the future of its answer. */
    CompletableFuture<HttpReply> request(String path, String body) throws InterruptedException {
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!routes.containsKey(path) && System.nanoTime() < end) Thread.sleep(10);
      HttpHandler handler = routes.get(path);
      assertThat(handler).as("a listener on " + path).isNotNull();
      var answer = new CompletableFuture<HttpReply>();
      var done = new AtomicBoolean();
      handler.handle(
          new HttpRequest(
              "POST",
              path,
              Map.of(),
              Map.of(),
              "application/json",
              body.getBytes(StandardCharsets.UTF_8)),
          new PendingReply() {
            public boolean send(HttpReply r) {
              if (!done.compareAndSet(false, true)) return false;
              answer.complete(r);
              return true;
            }

            public boolean isOpen() {
              return !done.get();
            }
          });
      return answer;
    }
  }

  final Listener listener = new Listener();
  Engine engine;

  @AfterEach
  void stop() {
    if (engine != null) engine.close();
    FilePagesFlowTest.Sink.GOT.clear();
  }

  static Node node(String id, String type, Object config) {
    return FilePagesFlowTest.node(id, type, config);
  }

  static Node sink(String id) {
    return node(id, "pages-test-sink", Map.of("key", id));
  }

  static Connection wire(String from, String output, String to) {
    return FilePagesFlowTest.wire(from, output, to);
  }

  static ReplyConnection reply(String from, String output, String trigger) {
    return new ReplyConnection(
        "r-" + from,
        new ReplyConnection.From(from, output),
        new ReplyConnection.To(trigger, "reply"),
        null);
  }

  Engine engine() {
    if (engine == null) {
      engine =
          Engine.builder()
              .classPathNodeTypes(false)
              .nodeTypes(
                  HttpIn.class,
                  HttpResponse.class,
                  Pass.class,
                  Pause.class,
                  FilePagesFlowTest.Sink.class)
              .httpListener(listener)
              .build();
      engine.start();
    }
    return engine;
  }

  void deploy(List<Node> nodes, List<Connection> wires, List<ReplyConnection> replies) {
    var all = new ArrayList<>(nodes);
    all.add(sink("done"));
    all.add(sink("got"));
    all.add(sink("error"));
    var flow = new Flow("f", "default", "f", "", all, wires, List.of());
    engine().configure().putFlow(flow.withReplyConnections(replies));
    var problems = engine().configure().check().problems();
    assertThat(problems.stream().filter(p -> p.severity().name().equals("ERROR")).toList())
        .isEmpty();
    engine().configure().deploy("test");
  }

  static HttpReply answer(CompletableFuture<HttpReply> f) throws Exception {
    return f.get(10, TimeUnit.SECONDS);
  }

  static String text(HttpReply r) {
    return new String(r.body(), StandardCharsets.UTF_8);
  }

  static Message got(String key) throws InterruptedException {
    Message m = FilePagesFlowTest.Sink.of(key).poll(10, TimeUnit.SECONDS);
    assertThat(m).as("a message at " + key).isNotNull();
    return m;
  }

  // ---- saved flows keep their behaviour

  @Test
  void aSavedFlowWithNoReplyModeAnswers202AtOnceAsBefore() throws Exception {
    deploy(
        List.of(node("h", "http-in", Map.of("path", "/a"))),
        List.of(wire("h", "out", "got")),
        List.of());
    HttpReply r = answer(listener.request("/a", "{\"k\":1}"));
    assertThat(r.status()).isEqualTo(202);
    assertThat(got("got").payload().path("body").path("k").asInt()).isEqualTo(1);
    assertThat(FilePagesFlowTest.Sink.of("done")).isEmpty(); // nothing was held
  }

  @Test
  void aSavedWaitFlowIsAnsweredByItsHttpResponseAsBefore() throws Exception {
    deploy(
        List.of(
            node("h", "http-in", Map.of("path", "/a", "reply", "wait", "waitSeconds", 30)),
            node("r", "http-response", Map.of("status", 201, "body", "made {{payload.body.k}}"))),
        List.of(wire("h", "out", "r"), wire("r", "error", "error")),
        List.of());
    HttpReply r = answer(listener.request("/a", "{\"k\":7}"));
    assertThat(r.status()).isEqualTo(201);
    assertThat(text(r)).isEqualTo("made 7");
  }

  // ---- the connector

  @Test
  void aReplyFromAnyNodeAnswersTheCallerAndDoneSaysSo() throws Exception {
    deploy(
        List.of(
            node("h", "http-in", Map.of("path", "/a", "reply", "connector")),
            node("p", "reply-test-pass", Map.of())),
        List.of(wire("h", "out", "p"), wire("h", "done", "done"), wire("h", "error", "error")),
        List.of(reply("p", "out", "h")));
    HttpReply r = answer(listener.request("/a", "{\"k\":1}"));
    assertThat(r.status()).isEqualTo(200);
    assertThat(r.headers()).containsEntry("Content-Type", "application/json");
    assertThat(text(r)).contains("\"body\":{\"k\":1}");
    Message done = got("done");
    assertThat(done.payload().path("ended").asString()).isEqualTo("answered");
    assertThat(done.payload().path("status").asInt()).isEqualTo(200);
    assertThat(done.payload().path("bytes").asLong()).isEqualTo(r.body().length);
  }

  @Test
  void noAnswerInTimeIs504InWordsAndDoneSaysTimedOut() throws Exception {
    deploy(
        List.of(node("h", "http-in", Map.of("path", "/a", "reply", "connector", "waitSeconds", 1))),
        List.of(wire("h", "out", "got"), wire("h", "done", "done")),
        List.of());
    long start = System.nanoTime();
    HttpReply r = answer(listener.request("/a", "{}"));
    assertThat(r.status()).isEqualTo(504);
    assertThat(text(r)).isEqualTo("No answer from the flow in time.");
    assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isBetween(900L, 5_000L);
    assertThat(got("done").payload().path("ended").asString()).isEqualTo("timed-out");
  }

  @Test
  void removingTheNodeAnswersAWaitingCaller503() throws Exception {
    deploy(
        List.of(node("h", "http-in", Map.of("path", "/a", "reply", "connector"))),
        List.of(wire("h", "out", "got")),
        List.of());
    var waiting = listener.request("/a", "{}");
    got("got"); // the request is in the flow
    engine().configure().deleteFlow("f"); // the node leaves the running configuration
    engine().configure().deploy("test");
    HttpReply r = answer(waiting);
    assertThat(r.status()).isEqualTo(503);
    assertThat(text(r)).startsWith("The flow can no longer answer this request");
  }

  @Test
  void theConnectorFirstThenAnHttpResponseTheResponseIsRefusedInWords() throws Exception {
    deploy(
        List.of(
            node("h", "http-in", Map.of("path", "/a", "reply", "connector")),
            node("p", "reply-test-pass", Map.of()),
            node("slow", "reply-test-pause", Map.of("millis", 300)),
            node("r", "http-response", Map.of("status", 201, "body", "from the response"))),
        List.of(
            wire("h", "out", "p"),
            wire("p", "out", "slow"),
            wire("slow", "out", "r"),
            wire("r", "error", "error"),
            wire("h", "done", "done")),
        List.of(reply("p", "out", "h")));
    HttpReply r = answer(listener.request("/a", "{}"));
    assertThat(r.status()).isEqualTo(200); // the connector was first
    Message refused = got("error");
    assertThat(refused.error().what()).containsIgnoringCase("answered");
    assertThat(got("done").payload().path("ended").asString()).isEqualTo("answered");
  }

  @Test
  void anHttpResponseFirstThenTheConnectorSaysAnsweredEarlier() throws Exception {
    deploy(
        List.of(
            node("h", "http-in", Map.of("path", "/a", "reply", "connector")),
            node("r", "http-response", Map.of("status", 201, "body", "from the response")),
            node("slow", "reply-test-pause", Map.of("millis", 300))),
        List.of(
            wire("h", "out", "r"),
            wire("r", "out", "slow"),
            wire("h", "done", "done"),
            wire("h", "error", "error")),
        List.of(reply("slow", "out", "h")));
    HttpReply r = answer(listener.request("/a", "{}"));
    assertThat(r.status()).isEqualTo(201);
    assertThat(text(r)).isEqualTo("from the response");
    Message done = got("done");
    assertThat(done.payload().path("ended").asString()).isEqualTo("answered-earlier");
    assertThat(done.payload().path("status").isNull()).isTrue();
    assertThat(FilePagesFlowTest.Sink.of("error")).isEmpty(); // nothing was lost, nothing refused
  }

  @Test
  void theAnswerStatusAndBodyComeFromTheReply() throws Exception {
    deploy(
        List.of(
            node(
                "h",
                "http-in",
                Map.of(
                    "path",
                    "/a",
                    "reply",
                    "connector",
                    "answerStatus",
                    "{{payload.body.code}}",
                    "answerBody",
                    "no such order: {{payload.body.id}}")),
            node("p", "reply-test-pass", Map.of())),
        List.of(wire("h", "out", "p"), wire("h", "done", "done"), wire("h", "error", "error")),
        List.of(reply("p", "out", "h")));
    HttpReply r = answer(listener.request("/a", "{\"code\":404,\"id\":\"o-7\"}"));
    assertThat(r.status()).isEqualTo(404);
    assertThat(text(r)).isEqualTo("no such order: o-7");
    assertThat(got("done").payload().path("status").asInt()).isEqualTo(404);
  }

  @Test
  void aStatusThatIsNotANumberAnswers500AndTheReplyLeavesByTheErrorOutput() throws Exception {
    deploy(
        List.of(
            node(
                "h",
                "http-in",
                Map.of(
                    "path", "/a", "reply", "connector", "answerStatus", "{{payload.body.code}}")),
            node("p", "reply-test-pass", Map.of())),
        List.of(wire("h", "out", "p"), wire("h", "done", "done"), wire("h", "error", "error")),
        List.of(reply("p", "out", "h")));
    HttpReply r = answer(listener.request("/a", "{\"code\":\"soon\"}"));
    assertThat(r.status()).isEqualTo(500);
    assertThat(text(r)).startsWith("The flow could not make its answer");
    assertThat(got("error").error().what()).contains("not a number from 200 to 599");
    Message done = got("done");
    assertThat(done.payload().path("ended").asString()).isEqualTo("gone");
    assertThat(done.payload().path("status").asInt()).isEqualTo(500);
  }
}
