// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.io.InputStream;
import java.net.http.HttpResponse;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP Request, Answer as stream, through HTTP Stream In against our own upstream: the Time limit
 * covers only the answer's start, a long answer flows while bytes come, and a gap past the stream
 * idle time ends it in words (on 'ended') and lets the upstream go; with 'Treat other statuses as normal' an upstream's refusal of an
 * upload reaches the sender as the upstream gave it.
 */
class HttpRequestStreamTimeTest {
  StreamInRig rig;

  @AfterEach
  void stop() throws Exception {
    if (rig != null) rig.close();
  }

  @Test
  void theTimeLimitCoversOnlyTheStartALongAnswerFlows() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxy(Map.of(), Map.of("timeoutSeconds", 1)).deploy();
    long t0 = System.nanoTime();
    HttpResponse<InputStream> r = rig.get("/slow"); // 30 KiB over 3 s
    assertThat(r.statusCode()).isEqualTo(200);
    assertThat(StreamInRig.readAll(r.body())[0]).isEqualTo(Integer.toString(30 * 1024));
    assertThat((System.nanoTime() - t0) / 1_000_000).isGreaterThan(2_500);
    assertThat(FilePagesFlowTest.Sink.of("error").poll(500, TimeUnit.MILLISECONDS)).isNull();
  }

  @Test
  void aGapPastTheStreamIdleTimeEndsItInWords() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxy(Map.of(), Map.of("timeoutSeconds", 30)).sink("ended").wire("get", "ended", "ended");
    rig.idle("get", 2).deploy();
    long t0 = System.nanoTime();
    HttpResponse<InputStream> r = rig.get("/stall"); // 1 KiB, then nothing for 4 s
    assertThat(r.statusCode()).isEqualTo(200);
    InputStream in = r.body();
    assertThat(in.readNBytes(1024)).hasSize(1024);
    boolean cut;
    try {
      in.readAllBytes();
      cut = false;
    } catch (java.io.IOException e) {
      cut = true; // no clean end
    }
    assertThat(cut).as("the answer is cut short, never ended cleanly").isTrue();
    assertThat((System.nanoTime() - t0) / 1_000_000).isLessThan(4_000);
    Message ended = FilePagesFlowTest.Sink.of("ended").poll(10, TimeUnit.SECONDS);
    assertThat(ended).isNotNull();
    assertThat(ended.payload().toString()).contains("no byte moved for 2 s");
    assertThat(rig.upstreamStopped.await(12, TimeUnit.SECONDS))
        .as("the upstream call was let go")
        .isTrue();
  }

  @Test
  void anUpstreamsRefusalReachesTheSenderWithAnyStatusNormal() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/refuse", Map.of(), true, Map.of("anyStatusIsNormal", true)).deploy();
    String[] r = rig.rawPost(16L << 20, "x");
    // Java's HTTP client hands over the 413 only when it reads the answer before the upstream's
    // close reaches its sending; under load the close comes first and the answer is lost:
    // then the sender gets 502 and HTTP Request's error says what happened, never a bare reset
    if (r[0].equals("502")) {
      Message error = FilePagesFlowTest.Sink.of("error").poll(10, TimeUnit.SECONDS);
      assertThat(error).as("HTTP Request's error").isNotNull();
      assertThat(error.error().what())
          .startsWith("The server closed the connection before the whole body was sent");
      return;
    }
    assertThat(r[0]).isEqualTo("413");
    assertThat(r[1]).isEqualTo("too large for us");
  }

  /** An upstream closing while the body is sent is said in words, with what was sent. */
  @Test
  void anUpstreamClosingWhileTheBodyIsSentIsSaidInWords() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/drop", Map.of(), true, Map.of("anyStatusIsNormal", true)).deploy();
    String[] r = rig.rawPost(16L << 20, "x");
    assertThat(r[0]).isEqualTo("502");
    Message error = FilePagesFlowTest.Sink.of("error").poll(10, TimeUnit.SECONDS);
    assertThat(error).as("HTTP Request's error").isNotNull();
    assertThat(error.error().what())
        .startsWith("The server closed the connection before the whole body was sent (")
        .containsPattern("\\(\\d+(\\.\\d)? (KB|MB) sent;")
        .contains("it may have answered early, e.g. 413 too large); its answer could not be read")
        .contains("The request may or may not have been carried out.");
  }
}
