// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP Request with its body from the stream input 'body', on a real engine against our own
 * upstream: a proxied upload arrives whole, an upstream refusing mid-upload is an error in words
 * and is never sent again, a sender hanging up mid-upload stops the call, and a GET is refused.
 */
class HttpRequestStreamBodyFlowTest {
  StreamInRig rig;

  @AfterEach
  void stop() throws Exception {
    if (rig != null) rig.close();
  }

  static Message await(String key) throws InterruptedException {
    Message m = FilePagesFlowTest.Sink.of(key).poll(20, TimeUnit.SECONDS);
    assertThat(m).as("something on " + key).isNotNull();
    return m;
  }

  @Test
  void aProxiedUploadArrivesWholeAndTheAnswerComesBack() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/sink", Map.of()).deploy();
    long n = 24L << 20;
    String[] r = rig.post(n);
    String sha = StreamInRig.randomSha(n);
    assertThat(r[0]).isEqualTo("200");
    assertThat(r[1]).isEqualTo("{\"bytes\":" + n + ",\"sha\":\"" + sha + "\"}");
    assertThat(rig.received).containsExactly(n + " " + sha);
  }

  @Test
  void theWholeProxyUploadInAnswerOutWithTheUpstreamsStatusAndHeaders() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/sink", Map.of(), true).deploy();
    long n = 24L << 20;
    var r =
        rig.client.send(
            java.net.http.HttpRequest.newBuilder(java.net.URI.create(rig.listener.base() + "/up"))
                .POST(
                    java.net.http.HttpRequest.BodyPublishers.fromPublisher(
                        java.net.http.HttpRequest.BodyPublishers.ofInputStream(
                            () -> StreamInRig.randomBytes(n)),
                        n))
                .build(),
            java.net.http.HttpResponse.BodyHandlers.ofString());
    String sha = StreamInRig.randomSha(n);
    assertThat(r.statusCode()).isEqualTo(200);
    assertThat(r.headers().firstValue("content-type")).hasValue("application/json");
    assertThat(r.body()).isEqualTo("{\"bytes\":" + n + ",\"sha\":\"" + sha + "\"}");
    assertThat(rig.received).containsExactly(n + " " + sha);
  }

  @Test
  void anUpstreamRefusingMidUploadIsAnErrorInWordsAndNeverSentAgain() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/refuse", Map.of()).deploy();
    String[] r = rig.rawPost(16L << 20, "x");
    // the sender is told it failed, without the upstream's words (the path may be public)
    assertThat(r[0]).isEqualTo("502");
    assertThat(r[1]).isEqualTo(HttpStreamIn.BODY_FAILED);
    Message error = await("error");
    assertThat(error.error().what())
        .satisfiesAnyOf(
            m -> assertThat(m).contains("The server answered 413", "too large for us"),
            m -> assertThat(m).contains("The call failed after"),
            // the JDK client may read the reset before the 413: then the node can only say that the
            // answer could not be read
            m ->
                assertThat(m)
                    .contains("The server closed the connection before the whole body was sent"))
        .contains("not sent again");
    Thread.sleep(1_000);
    assertThat(rig.received).hasSize(1).allMatch(l -> l.endsWith("refused"));
  }

  @Test
  void aSenderHangingUpMidUploadStopsTheCall() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/sink", Map.of()).deploy();
    try (Socket s = new Socket("127.0.0.1", rig.listener.port())) {
      OutputStream out = s.getOutputStream();
      out.write(
          ("POST /up HTTP/1.1\r\nHost: x\r\nContent-Length: " + (100L << 20) + "\r\n\r\n")
              .getBytes(StandardCharsets.ISO_8859_1));
      byte[] chunk = new byte[64 * 1024];
      for (int i = 0; i < 64; i++) out.write(chunk); // 4 MiB of the 100 said
      out.flush();
      Thread.sleep(500);
    } // hangs up
    assertThat(rig.upstreamStopped.await(20, TimeUnit.SECONDS))
        .as("the upstream saw the upload stop")
        .isTrue();
    assertThat(rig.received).singleElement().satisfies(l -> assertThat(l).endsWith(" cut"));
  }

  @Test
  void aGetWithAStreamedBodyIsRefusedInWords() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/sink", Map.of());
    rig.nodes.replaceAll(
        n ->
            n.id().equals("send")
                ? FilePagesFlowTest.node("send", "http-request", Map.of("url", rig.up + "/sink", "method", "GET"))
                : n);
    rig.deploy();
    String[] r = rig.rawPost(1L << 20, "x");
    assertThat(r[0]).isEqualTo("502");
    assertThat(await("error").error().what()).contains("A GET request has no body");
    assertThat(rig.received).isEmpty();
  }
}
