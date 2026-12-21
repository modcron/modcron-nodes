// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.Connections;
import com.modcron.engine.DraftInvalid;
import com.modcron.node.Message;
import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP Stream In on a real engine, a socket of this machine and our own upstream: the proxy, SSE
 * event by event, a client hanging up, 504, 502 and 503 in words, a plain message through the
 * Stream node, and a path HTTP In holds.
 */
class HttpStreamInFlowTest {
  StreamInRig rig;

  @AfterEach
  void stop() throws Exception {
    if (rig != null) rig.close();
  }

  StreamInRig rig() throws Exception {
    return rig = new StreamInRig(null, null);
  }

  static String text(HttpResponse<InputStream> r) throws IOException {
    try (InputStream in = r.body()) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  static Message await(String key) throws InterruptedException {
    Message m = FilePagesFlowTest.Sink.of(key).poll(15, TimeUnit.SECONDS);
    assertThat(m).as("something on " + key).isNotNull();
    return m;
  }

  @Test
  void theProxyPassesTheUpstreamAnswerByteIdenticalWithItsHeaders() throws Exception {
    rig().proxy(Map.of()).deploy();
    long n = 24L << 20;
    HttpResponse<InputStream> r = rig.get("/bytes?n=" + n);
    assertThat(r.statusCode()).isEqualTo(200);
    assertThat(r.headers().firstValue("content-type")).hasValue("application/octet-stream");
    assertThat(r.headers().firstValue("x-kept")).hasValue("yes");
    assertThat(r.headers().firstValue("transfer-encoding")).hasValue("chunked");
    String[] got = StreamInRig.readAll(r.body());
    assertThat(got[0]).isEqualTo(Long.toString(n));
    assertThat(got[1]).isEqualTo(rig.sentSha.get(n));
    assertThat(await("done").payload().toString()).contains("answered");
  }

  @Test
  void aKnownLengthIsSentAsContentLength() throws Exception {
    rig().proxy(Map.of()).deploy();
    HttpResponse<InputStream> r = rig.get("/sized");
    assertThat(r.headers().firstValue("content-length")).hasValue(Integer.toString(1 << 20));
    assertThat(r.headers().firstValue("transfer-encoding")).isEmpty();
    assertThat(StreamInRig.readAll(r.body())[0]).isEqualTo(Integer.toString(1 << 20));
  }

  @Test
  void serverSentEventsArriveEventByEvent() throws Exception {
    rig().proxy(Map.of()).deploy();
    HttpResponse<InputStream> r = rig.get("/sse");
    assertThat(r.headers().firstValue("content-type")).hasValue("text/event-stream");
    List<Long> arrived = new ArrayList<>();
    StringBuilder event = new StringBuilder();
    try (InputStream in = r.body()) {
      for (int c; (c = in.read()) >= 0; ) {
        event.append((char) c);
        if (event.toString().endsWith("\n\n")) {
          arrived.add(System.nanoTime());
          assertThat(event.toString()).isEqualTo("data: event " + (arrived.size() - 1) + "\n\n");
          event.setLength(0);
        }
      }
    }
    assertThat(arrived).hasSize(StreamInRig.SSE_EVENTS);
    List<Long> delaysMs = new ArrayList<>();
    for (int i = 0; i < arrived.size(); i++) {
      delaysMs.add((arrived.get(i) - rig.eventSentNanos.get(i)) / 1_000_000);
    }
    System.out.println("SSE delay per event (ms): " + delaysMs);
    // each event arrives on its own, long before the next one is sent (300 ms later)
    assertThat(delaysMs).allMatch(d -> d < 150);
  }

  @Test
  void aClientHangingUpStopsTheUpstreamCall() throws Exception {
    rig().proxy(Map.of()).deploy();
    HttpResponse<InputStream> r = rig.get("/endless");
    InputStream in = r.body();
    assertThat(in.readNBytes(4 << 20)).hasSize(4 << 20);
    in.close(); // the client hangs up mid-way
    assertThat(rig.upstreamStopped.await(20, TimeUnit.SECONDS))
        .as("the upstream saw its reader go")
        .isTrue();
  }

  @Test
  void noFirstByteWithinTheWaitIs504InWords() throws Exception {
    rig().proxy(Map.of("waitSeconds", 1)).deploy();
    long t0 = System.nanoTime();
    HttpResponse<InputStream> r = rig.get("/silent");
    assertThat(r.statusCode()).isEqualTo(504);
    assertThat(text(r)).startsWith("No answer from the flow in time");
    assertThat((System.nanoTime() - t0) / 1_000_000).isLessThan(5_000);
  }

  @Test
  void aStreamFailingBeforeItsFirstByteIs502InWords() throws Exception {
    rig().proxy(Map.of()).deploy();
    HttpResponse<InputStream> r = rig.get("/broken");
    assertThat(r.statusCode()).isEqualTo(502);
    assertThat(text(r)).isEqualTo(HttpStreamIn.FAILED_BEFORE);
  }

  /**
   * The node feeding the reply failed before it made a stream (the upstream refused the
   * connection): the caller is told 502 at once, not 500 for a head it could not make nor 504 after
   * the whole wait.
   */
  @Test
  void anUpstreamThatRefusesTheConnectionIs502AtOnceNotA504AfterTheWait() throws Exception {
    int closed;
    try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
      closed = s.getLocalPort();
    }
    rig()
        .proxy(Map.of(), Map.of("url", "http://127.0.0.1:" + closed + "/x"))
        .deploy();
    long t0 = System.nanoTime();
    HttpResponse<InputStream> r = rig.get("/refused");
    assertThat(r.statusCode()).isEqualTo(502);
    assertThat(text(r)).isEqualTo(HttpStreamIn.FAILED_BEFORE);
    assertThat((System.nanoTime() - t0) / 1_000_000).as("not the 30 s wait").isLessThan(10_000);
  }

  @Test
  void noRoomForAnotherStreamIs503InOurOwnWordsAndTheCallerSeesNoEngineSentence() throws Exception {
    // a connections share whose half (the pipes' part) is under one stream's charge
    rig = new StreamInRig(new Connections(200L * 1024, Connections.DEFAULT_THREADS), null);
    rig.proxy(Map.of()).deploy();
    HttpResponse<InputStream> r = rig.get("/sized");
    assertThat(r.statusCode()).isEqualTo(503);
    assertThat(r.headers().firstValue("Retry-After")).contains("5");
    // the engine's sentence names sizes and a setting: those stay in the node log
    assertThat(text(r))
        .isEqualTo("The server has no room for this request now; try again later.")
        .doesNotContain(Connections.SETTING, "stream", "MiB", "KiB");
  }

  @Test
  void aPlainMessageGoesThroughTheStreamNode() throws Exception {
    rig()
        .node(
            "h",
            "http-stream-in",
            Map.of("path", "/p", "method", "GET", "status", "201", "headers", ""))
        .node("s", "stream", Map.of("contentFrom", "payload-text", "textPath", "payload.method"))
        .wire("h", "out", "s")
        .pipe("s", "stream", "h", "reply")
        .deploy();
    HttpResponse<InputStream> r = rig.get("/none");
    assertThat(r.statusCode()).isEqualTo(201);
    assertThat(text(r)).isEqualTo("GET");
  }

  @Test
  void aPathHttpInHoldsIsRefusedAtTheDraftCheckAndAtDeploy() throws Exception {
    rig()
        .proxy(Map.of())
        .node("old", "http-in", Map.of("path", "/p", "method", "GET", "reply", "accepted"));
    rig.engine.configure().putFlow(rig.flow());
    assertThat(rig.engine.configure().check().problems())
        .anySatisfy(
            p -> {
              assertThat(p.severity().name()).isEqualTo("ERROR");
              assertThat(p.message()).contains("/p", "another HTTP In node", "GET");
            });
    assertThatThrownBy(() -> rig.engine.configure().deploy("test"))
        .isInstanceOfSatisfying(
            DraftInvalid.class,
            e ->
                assertThat(e.problems())
                    .anySatisfy(p -> assertThat(p.message()).contains("another HTTP In node")));
  }

  @Test
  void theDraftCheckSaysNothingOfTheUnusedBodyOutput() throws Exception {
    rig().proxy(Map.of());
    rig.engine.configure().putFlow(rig.flow());
    assertThat(rig.engine.configure().check().problems())
        .allSatisfy(p -> assertThat(p.message()).doesNotContain("'body'"));
  }

  static Duration seconds(int s) {
    return Duration.ofSeconds(s);
  }
}
