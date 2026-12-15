// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * HTTP Request's stream output against a stand-in server on this machine: the answer as it arrives,
 * to File Write and to Stream Buffer; an error status opens no stream; a body that breaks off fails
 * the stream and leaves no file.
 */
class HttpRequestStreamTest {
  @TempDir Path area;
  HttpServer server;
  String base;
  StreamFlows f;
  static final long BIG = 24L << 20;
  final CountDownLatch firstLineSeen = new CountDownLatch(1);
  final CountDownLatch brokenRead = new CountDownLatch(1);
  final CountDownLatch threeLinesRead = new CountDownLatch(1);

  /** Calls of /hold, and the gate that ends their answers. */
  final java.util.concurrent.atomic.AtomicInteger holdCalls =
      new java.util.concurrent.atomic.AtomicInteger();

  final CountDownLatch holdEnd = new CountDownLatch(1);
  volatile String bigSha;

  @BeforeEach
  void serve() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setExecutor(java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor());
    server.createContext(
        "/files/big.bin",
        ex -> {
          ex.getResponseHeaders().add("Content-Type", "application/octet-stream");
          ex.sendResponseHeaders(200, 0); // chunked: no length
          MessageDigest d;
          try {
            d = MessageDigest.getInstance("SHA-256");
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
          SplittableRandom r = new SplittableRandom(1);
          byte[] b = new byte[64 * 1024];
          try (OutputStream out = ex.getResponseBody()) {
            for (long left = BIG; left > 0; left -= b.length) {
              r.nextBytes(b);
              out.write(b);
              d.update(b);
            }
          }
          bigSha = HexFormat.of().formatHex(d.digest());
        });
    server.createContext(
        "/drip",
        ex -> {
          ex.getResponseHeaders().add("Content-Type", "text/plain");
          ex.sendResponseHeaders(200, 0);
          try (OutputStream out = ex.getResponseBody()) {
            out.write("first\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            // the rest only once the first line has reached the end of the flow
            if (!firstLineSeen.await(20, TimeUnit.SECONDS)) return;
            out.write("second\nthird\n".getBytes(StandardCharsets.UTF_8));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    server.createContext(
        "/hold",
        ex -> {
          int n = holdCalls.incrementAndGet();
          ex.getResponseHeaders().add("Content-Type", "text/plain");
          ex.sendResponseHeaders(200, 0);
          try (OutputStream out = ex.getResponseBody()) {
            out.write(("call " + n + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            holdEnd.await(20, TimeUnit.SECONDS); // a far end that keeps the answer open
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    server.createContext(
        "/missing",
        ex -> {
          byte[] b = "no such thing".getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(404, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.createContext(
        "/broken",
        ex -> {
          ex.sendResponseHeaders(200, 4L << 20); // says 4 MiB, sends 1, then hangs up
          OutputStream out = ex.getResponseBody();
          // 1 MiB in lines of 1 KiB; it hangs up only once the node has read them all (what is
          // still on its way when a connection ends is lost to the reader)
          byte[] line = new byte[1024];
          java.util.Arrays.fill(line, (byte) 'x');
          line[line.length - 1] = '\n';
          for (int i = 0; i < 1024; i++) out.write(line);
          out.flush();
          try {
            brokenRead.await(30, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          ex.close();
        });
    server.createContext(
        "/three-lines",
        ex -> {
          ex.sendResponseHeaders(200, 1000); // says 1000 bytes, sends three lines, then hangs up
          OutputStream out = ex.getResponseBody();
          out.write("one\ntwo\nthree\n".getBytes(StandardCharsets.UTF_8));
          out.flush();
          // it breaks only once the node has read the lines (what is still on its way when a
          // connection ends is lost to the reader)
          try {
            threeLinesRead.await(30, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          ex.close();
        });
    server.start();
    base = "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @AfterEach
  void stop() {
    if (f != null) f.close();
    server.stop(0);
  }

  StreamFlows toFile(String path) {
    return new StreamFlows(area, b -> b.nodeTypes(HttpRequestNode.class))
        .node("get", "http-request", Map.of("url", base + path, "answerAs", "stream"))
        .node("write", "file-write", Map.of("file", "files:answer.bin"))
        .sink("out")
        .sink("ended")
        .sink("error")
        .wire("start", "out", "get")
        .pipe("get", "stream", "write", "stream")
        .wire("write", "out", "out")
        .wire("get", "ended", "ended")
        .wire("write", "ended", "ended")
        .wire("get", "error", "error")
        .wire("write", "error", "error");
  }

  static String sha(Path p) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(p)));
  }

  @Test
  void aLargeAnswerStreamsToFileWriteWholeWithItsStatusAndHeaders() throws Exception {
    f = toFile("/files/big.bin");
    f.deploy();
    f.fire(Map.of());
    Message out = StreamFlows.await("out", Duration.ofSeconds(60));
    assertThat(Files.size(area.resolve("answer.bin"))).isEqualTo(BIG);
    assertThat(sha(area.resolve("answer.bin"))).isEqualTo(bigSha);
    assertThat(out.payload().get("status").asInt()).isEqualTo(200);
    assertThat(out.payload().get("headers").get("content-type").asString()).isEqualTo("application/octet-stream");
    assertThat(out.payload().has("body")).isFalse();
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void theAnswerGoesOnAsItArrivesThroughStreamBuffer() throws Exception {
    f =
        new StreamFlows(area, b -> b.nodeTypes(HttpRequestNode.class))
            .node("get", "http-request", Map.of("url", base + "/drip", "answerAs", "stream"))
            // on the last piece, each line would wait for the next: with an empty message it leaves at once
            .node("buffer", "stream-buffer", Map.of("markEnd", "empty-message"))
            .sink("out")
            .sink("error")
            .wire("start", "out", "get")
            .pipe("get", "stream", "buffer", "in")
            .wire("buffer", "out", "out")
            .wire("get", "error", "error")
            .wire("buffer", "error", "error");
    f.deploy();
    f.fire(Map.of());
    // the first line arrives while the server still holds back the rest
    Message first = StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(first.payload().get("text").asString()).isEqualTo("first");
    firstLineSeen.countDown();
    StreamFlows.awaitCount("out", 4, Duration.ofSeconds(20));
    var rest = StreamFlows.all("out");
    assertThat(rest.subList(0, 2).stream().map(m -> m.payload().get("text").asString()))
        .containsExactly("second", "third");
    assertThat(rest.subList(0, 2)).allSatisfy(m -> assertThat(m.tags()).isEmpty());
    // the end: an empty message with the tag, after the last line
    assertThat(rest.get(2).payload().has("text")).isFalse();
    assertThat(rest.get(2).tags()).contains("end-of-stream");
  }

  @Test
  void simulatingShowsTheStartOfTheBodyAndReadsNoMore() {
    var r =
        com.modcron.engine.NodeTester.run(
            HttpRequestNode.class, "{\"url\":\"" + base + "/drip\",\"answerAs\":\"stream\"}", "{}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).isEmpty();
    assertThat(r.logLines().toString())
        .contains("Simulated: the answer to " + base + "/drip came with status 200, text/plain")
        .contains("it starts, as text: first\\n");
    firstLineSeen.countDown();
  }

  @Test
  void anErrorStatusGoesToTheErrorOutputWithTheAnswerAndOpensNoStream() throws Exception {
    f = toFile("/missing");
    f.deploy();
    f.fire(Map.of());
    Message err = StreamFlows.await("error", Duration.ofSeconds(20));
    assertThat(err.error().what()).isEqualTo("The server answered 404");
    assertThat(err.payload().get("body").asString()).isEqualTo("no such thing");
    Thread.sleep(300);
    assertThat(StreamFlows.all("ended")).isEmpty();
    assertThat(area.resolve("answer.bin")).doesNotExist();
  }

  @Test
  void aFarEndThatDropsTheConnectionMidAnswerIsSaidToHaveClosedItInWords() throws Exception {
    // a far end on a plain socket: an endless answer of lines with no length (chunked), dropped
    // after three lines without the last chunk, as a far end or a proxy before it may. It drops
    // the connection only once the node has read the three lines: bytes still on their way when
    // a connection ends are lost to the reader (the HTTP client throws them away), so what the
    // node counts is only fixed once it has read them
    java.net.ServerSocket ss =
        new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
    CountDownLatch linesRead = new CountDownLatch(1);
    Thread far =
        Thread.ofVirtual()
            .start(
                () -> {
                  try (ss;
                      java.net.Socket s = ss.accept()) {
                    var in =
                        new java.io.BufferedReader(new java.io.InputStreamReader(s.getInputStream()));
                    for (String l; (l = in.readLine()) != null && !l.isEmpty(); ) {}
                    OutputStream o = s.getOutputStream();
                    o.write(("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\n"
                            + "Transfer-Encoding: chunked\r\n\r\n").getBytes());
                    for (int i = 0; i < 3; i++) {
                      byte[] line = ("{\"type\":\"heartbeat\",\"n\":" + i + "}\n").getBytes();
                      o.write((Integer.toHexString(line.length) + "\r\n").getBytes());
                      o.write(line);
                      o.write("\r\n".getBytes());
                      o.flush();
                    }
                    linesRead.await(30, TimeUnit.SECONDS);
                  } catch (java.io.IOException e) {
                    // the test sees what the node says
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                });
    base = "http://127.0.0.1:" + ss.getLocalPort();
    f =
        new StreamFlows(area, b -> b.nodeTypes(HttpRequestNode.class))
            .node("get", "http-request", Map.of("url", base + "/stream", "answerAs", "stream"))
            // each line leaves at once (not when the next one shows it was not the last)
            .node("buffer", "stream-buffer", Map.of("markEnd", "empty-message"))
            .sink("out")
            .sink("ended")
            .sink("error")
            .wire("start", "out", "get")
            .pipe("get", "stream", "buffer", "in")
            .wire("buffer", "out", "out")
            .wire("get", "ended", "ended")
            .wire("buffer", "ended", "ended")
            .wire("get", "error", "error")
            .wire("buffer", "error", "error");
    f.deploy();
    f.fire(Map.of("ask", "again"));
    // the three lines are through the node before the far end drops the connection
    StreamFlows.awaitCount("out", 3, Duration.ofSeconds(30));
    linesRead.countDown();
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what())
        .startsWith("The answer broke off after ")
        .contains(" s: the far end (or something between it and this server, such as a proxy)"
            + " closed the connection before the answer ended");
    // the error is the message that asked, unchanged (a flow reconnects from it), with the
    // answer's head, the bytes and the seconds in its details
    assertThat(err.payload().get("ask").asString()).isEqualTo("again");
    assertThat(err.payload().has("status")).isFalse();
    var details = err.error().details();
    assertThat(details.get("answer").get("status").asInt()).isEqualTo(200);
    assertThat(details.get("answer").get("headers").get("content-type").toString())
        .contains("application/x-ndjson");
    assertThat(details.get("bytes").asLong())
        .isEqualTo(3L * "{\"type\":\"heartbeat\",\"n\":0}\n".length());
    assertThat(details.has("seconds")).isTrue();
    assertThat(StreamFlows.await("ended", Duration.ofSeconds(10)).payload().get("status").asString())
        .isEqualTo("failed");
    // one failure, one error message
    Thread.sleep(300);
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void anAnswerThatBreaksOffFailsTheStreamInWordsAndLeavesNoFile() throws Exception {
    // the answer goes to File Write, and, to know the node has read all of it before the far end
    // hangs up, to Stream Buffer too (one output may feed two inputs)
    f =
        toFile("/broken")
            .node("buffer", "stream-buffer", Map.of("markEnd", "empty-message"))
            .sink("lines")
            .pipe("get", "stream", "buffer", "in")
            .wire("buffer", "out", "lines")
            .wire("buffer", "error", "error");
    f.deploy();
    f.fire(Map.of());
    StreamFlows.awaitCount("lines", 1024, Duration.ofSeconds(30));
    brokenRead.countDown();
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what()).satisfiesAnyOf(
        w -> assertThat(w).startsWith("The answer broke off after"),
        w -> assertThat(w).startsWith("The answer ended after 1 MiB of the 4 MiB it said it had"));
    assertThat(err.error().details().get("bytes").asLong()).isEqualTo(1L << 20);
    assertThat(StreamFlows.await("ended", Duration.ofSeconds(10)).payload().get("status").asString())
        .isEqualTo("failed");
    assertThat(area.resolve("answer.bin")).doesNotExist();
    try (var s = Files.list(area)) {
      assertThat(s.toList()).isEmpty();
    }
  }

  StreamFlows holding(String whileOpen) {
    return holding(whileOpen, 1, "/hold");
  }

  /**
   * The id of this test's HTTP Request: its own, as the node's open streams are counted by node id
   * for the whole process and other tests in this JVM use "get" (a proxy whose stream is still
   * being let go would otherwise hold this test's slot).
   */
  String get = "get";

  /** The grace a deploy gives running streams in this test, or null for the engine's (30 s). */
  Duration grace;

  StreamFlows holding(String whileOpen, int workers, String path) {
    get = "get-" + java.util.UUID.randomUUID();
    assertThat(HttpRequestNode.open(get)).isZero();
    var config = new java.util.HashMap<String, Object>();
    config.put("url", base + path);
    config.put("answerAs", "stream");
    if (whileOpen != null) config.put("whileOpen", whileOpen);
    return new StreamFlows(
            area,
            b -> {
              b.nodeTypes(HttpRequestNode.class);
              if (grace != null) b.limits(StreamFlows.grace(grace));
            })
        .node(
            get,
            "http-request",
            config,
            new com.modcron.engine.configuration.EngineSettings(
                null, null, null, null, null, workers, null))
        .node("buffer", "stream-buffer", Map.of("markEnd", "no"))
        .sink("out")
        .sink("error")
        .wire("start", "out", get)
        .pipe(get, "stream", "buffer", "in")
        .wire("buffer", "out", "out")
        .wire(get, "error", "error")
        .wire("buffer", "error", "error");
  }

  @Test
  void byDefaultANewMessageOpensAnotherStreamBesideTheOpenOne() throws Exception {
    f = holding(null);
    f.deploy();
    f.fire(Map.of());
    StreamFlows.await("out", Duration.ofSeconds(20));
    f.fire(Map.of());
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20)); // and the second's first line
    assertThat(holdCalls.get()).isEqualTo(2);
    holdEnd.countDown();
  }

  @Test
  void aMessageThatWaitsCallsOnlyOnceTheOpenStreamHasEnded() throws Exception {
    f = holding("waits");
    f.deploy();
    f.fire(Map.of());
    assertThat(StreamFlows.await("out", Duration.ofSeconds(20)).payload().get("text").asString())
        .isEqualTo("call 1");
    f.fire(Map.of());
    Thread.sleep(2500); // more than one look again
    assertThat(holdCalls.get()).isEqualTo(1);
    holdEnd.countDown(); // the first answer ends
    Message second = StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(second.payload().get("text").asString()).isEqualTo("call 2");
    assertThat(holdCalls.get()).isEqualTo(2);
  }

  @Test
  void aMessageThatIsIgnoredIsDroppedWithoutAnErrorAndTheNextStreamOpensAfter() throws Exception {
    f = holding("is ignored");
    f.deploy();
    f.fire(Map.of());
    StreamFlows.await("out", Duration.ofSeconds(20));
    f.fire(Map.of());
    f.fire(Map.of());
    Thread.sleep(1500);
    assertThat(holdCalls.get()).isEqualTo(1);
    assertThat(StreamFlows.all("error")).isEmpty();
    holdEnd.countDown();
    // once the open stream has ended, a message opens one again
    long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (HttpRequestNode.open(get) > 0 && System.nanoTime() < until) Thread.sleep(20);
    f.fire(Map.of());
    assertThat(StreamFlows.await("out", Duration.ofSeconds(20)).payload().get("text").asString())
        .isEqualTo("call 2");
  }

  @Test
  void anUnknownChoiceIsRefusedInWords() {
    var c =
        new HttpRequestNode.Config(
            "GET", base, null, null, null, null, null, null, null, "stream", null, null, null, null,
            "maybe");
    assertThat(new HttpRequestNode().validate(c, null).stream().map(p -> p.message()))
        .contains("Choose opens another, waits or is ignored.");
  }

  @Test
  void waitsWithSeveralWorkersIsRefusedAtTheDraftCheckInWords() throws Exception {
    f = holding("waits", 4, "/hold");
    assertThat(f.checkErrors())
        .contains(
            "whileOpen: With 'waits', Workers must be 1: a message waits by being handed back,"
                + " which a node does on one worker only. Set Workers to 1, or choose 'is"
                + " ignored'.");
    f.close();
    f = holding("waits", 1, "/hold");
    assertThat(f.checkErrors()).noneMatch(e -> e.startsWith("whileOpen"));
    f.close();
    f = holding("is ignored", 4, "/hold");
    assertThat(f.checkErrors()).noneMatch(e -> e.startsWith("whileOpen"));
  }

  @Test
  void messagesAtOnceOnSeveralWorkersMakeOneCallWhenIgnored() throws Exception {
    // the check and the count are one step, whatever the workers
    f = holding("is ignored", 4, "/hold");
    f.deploy();
    for (int i = 0; i < 6; i++) f.fire(Map.of());
    StreamFlows.await("out", Duration.ofSeconds(20));
    Thread.sleep(1500);
    assertThat(holdCalls.get()).isEqualTo(1);
    holdEnd.countDown();
  }

  @Test
  void waitingMessagesCallOneAfterAnotherAsEachStreamEnds() throws Exception {
    // waits hands messages back, which the engine allows on one worker only (Workers 1)
    f = holding("waits");
    f.deploy();
    for (int i = 0; i < 4; i++) f.fire(Map.of());
    StreamFlows.await("out", Duration.ofSeconds(20));
    Thread.sleep(1500);
    assertThat(holdCalls.get()).isEqualTo(1);
    holdEnd.countDown(); // each later answer ends at once
    StreamFlows.awaitCount("out", 4, Duration.ofSeconds(30));
    assertThat(holdCalls.get()).isEqualTo(4);
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void aRedeployThatChangesTheNodeEndsItsOpenStreamAndANewMessageCallsAgain() throws Exception {
    // the count lives as long as the stream: a deploy that changes the node takes its stream
    // down (after the grace, 2 s here: the engine's 30 s proves nothing more), and the new node's
    // next message opens a stream again
    grace = Duration.ofSeconds(2);
    f = holding("is ignored", 1, "/hold");
    f.deploy();
    f.fire(Map.of());
    StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(HttpRequestNode.open(get)).isEqualTo(1);
    // the same node, its time limit changed: a changed config, so it restarts
    f.nodes.replaceAll(n ->
        n.id().equals(get)
            ? new com.modcron.engine.configuration.Node(
                n.id(),
                n.inboxId(),
                n.name(),
                n.type(),
                ((tools.jackson.databind.node.ObjectNode) n.config().deepCopy())
                    .put("timeoutSeconds", 29),
                n.engineSettings(),
                n.position(),
                n.primaryId(),
                n.createdAt(),
                n.dismissedHints())
            : n);
    f.deploy();
    long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (HttpRequestNode.open(get) > 0 && System.nanoTime() < until) Thread.sleep(50);
    assertThat(HttpRequestNode.open(get)).isZero();
    f.fire(Map.of());
    assertThat(StreamFlows.await("out", Duration.ofSeconds(20)).payload().get("text").asString())
        .isEqualTo("call 2");
    holdEnd.countDown();
  }

  @Test
  void aStreamThatIsNotOpenedGivesTheSlotBackAtOnce() throws Exception {
    // its output connected to nothing: the answer comes, but no stream runs; the next message
    // calls again at once, not after the time limit (30 s)
    get = "get-" + java.util.UUID.randomUUID();
    f =
        new StreamFlows(area, b -> b.nodeTypes(HttpRequestNode.class))
            .node(
                get,
                "http-request",
                Map.of("url", base + "/hold", "answerAs", "stream", "whileOpen", "is ignored"))
            .sink("error")
            .wire("start", "out", get)
            .wire(get, "error", "error");
    f.deploy();
    holdEnd.countDown();
    f.fire(Map.of());
    long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (holdCalls.get() < 1 && System.nanoTime() < until) Thread.sleep(20);
    while (HttpRequestNode.open(get) > 0 && System.nanoTime() < until) Thread.sleep(20);
    assertThat(HttpRequestNode.open(get)).as("slot still held").isZero();
    f.fire(Map.of());
    while (holdCalls.get() < 2 && System.nanoTime() < until) Thread.sleep(20);
    assertThat(holdCalls.get()).isEqualTo(2);
  }

  @Test
  void aCallThatOpensNoStreamGivesTheSlotBack() throws Exception {
    // a 404 opens no stream: the next message calls again rather than being ignored for ever
    f = holding("is ignored", 2, "/missing");
    f.deploy();
    f.fire(Map.of());
    StreamFlows.await("error", Duration.ofSeconds(20));
    f.fire(Map.of());
    StreamFlows.await("error", Duration.ofSeconds(20));
    assertThat(HttpRequestNode.open(get)).isZero();
  }

  @Test
  void aStreamThatFailsStillSendsTheLineHeldForTheLastPieceAndNoPieceIsTheLast() throws Exception {
    f =
        new StreamFlows(area, b -> b.nodeTypes(HttpRequestNode.class))
            .node("get", "http-request", Map.of("url", base + "/three-lines", "answerAs", "stream"))
            .node("buffer", "stream-buffer", Map.of("markEnd", "last-piece"))
            .sink("out")
            .sink("ended")
            .sink("error")
            .wire("start", "out", "get")
            .pipe("get", "stream", "buffer", "in")
            .wire("buffer", "out", "out")
            .wire("buffer", "ended", "ended")
            .wire("get", "error", "error")
            .wire("buffer", "error", "error");
    f.deploy();
    f.fire(Map.of());
    // the buffer holds each line until the next one shows it was not the last: two lines out
    // means the node has read all three, and the far end may break
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(30));
    threeLinesRead.countDown();
    assertThat(StreamFlows.await("ended", Duration.ofSeconds(30)).payload().get("status").asString())
        .isEqualTo("failed");
    StreamFlows.awaitCount("out", 3, Duration.ofSeconds(10));
    var lines = StreamFlows.all("out");
    assertThat(lines.stream().map(m -> m.payload().get("text").asString()))
        .containsExactly("one", "two", "three");
    // the stream did not end cleanly: no line is marked as the last
    assertThat(lines).allSatisfy(m -> assertThat(m.tags()).doesNotContain("end-of-stream"));
  }
}
