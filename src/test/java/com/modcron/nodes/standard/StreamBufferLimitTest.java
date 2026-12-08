// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The limit tests of Stream Buffer: each limit just inside (passes) and just past (fails the
 * stream in words, never cut short).
 */
class StreamBufferLimitTest {
  @TempDir Path area;
  StreamFlows f;

  @AfterEach
  void stop() {
    if (f != null) f.close();
  }

  void run(Map<String, Object> buffer, byte[] file) throws Exception {
    Files.write(area.resolve("in.txt"), file);
    f =
        new StreamFlows(area, null)
            .node("read", "file-read", Map.of("file", "files:in.txt", "readAs", "stream"))
            .node("buffer", "stream-buffer", buffer)
            .sink("out")
            .sink("ended")
            .sink("error")
            .wire("start", "out", "read")
            .pipe("read", "stream", "buffer", "in")
            .wire("buffer", "out", "out")
            .wire("buffer", "ended", "ended")
            .wire("buffer", "error", "error")
            .wire("read", "error", "error");
    f.deploy();
    f.fire(Map.of());
  }

  static byte[] lines(int... lengths) {
    StringBuilder sb = new StringBuilder();
    for (int n : lengths) sb.append("x".repeat(n)).append('\n');
    return sb.toString().getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  }

  @Test
  void aPieceOfExactlyTheLargestPasses() throws Exception {
    run(Map.of("largestPiece", 1000), lines(10, 1000, 10));
    StreamFlows.awaitCount("out", 3, Duration.ofSeconds(20));
    assertThat(StreamFlows.all("out").get(1).payload().get("text").asString()).hasSize(1000);
    assertThat(StreamFlows.await("ended", Duration.ofSeconds(10)).payload().get("status").asString())
        .isEqualTo("ended");
  }

  @Test
  void aPieceOneByteOverTheLargestFailsTheStreamInWordsAfterThePiecesBeforeIt() throws Exception {
    run(Map.of("largestPiece", 1000), lines(10, 1001, 10));
    Message err = StreamFlows.await("error", Duration.ofSeconds(20));
    assertThat(err.error().what())
        .isEqualTo(
            "Piece 1 of the stream in.txt, from byte 11, is longer than Largest piece (1000 bytes)"
                + " with no delimiter in it: raise Largest piece (at most 16 MiB), or check Delimiter"
                + " and Encoding. The piece before it was sent; the stream failed here.");
    // outputs reach their sinks in no set order: wait for the piece sent and for the end
    StreamFlows.awaitCount("out", 1, Duration.ofSeconds(10));
    assertThat(StreamFlows.await("ended", Duration.ofSeconds(10)).payload().get("status").asString())
        .isEqualTo("failed");
    assertThat(StreamFlows.all("out")).hasSize(1);
  }

  @Test
  void theDefaultLargestPieceIsOneMebibyte() throws Exception {
    run(Map.of(), lines(1 << 20, (1 << 20) + 1));
    Message err = StreamFlows.await("error", Duration.ofSeconds(20));
    assertThat(err.error().what()).startsWith("Piece 1 of the stream in.txt").contains("(1 MiB)");
    StreamFlows.awaitCount("out", 1, Duration.ofSeconds(10));
    StreamFlows.await("ended", Duration.ofSeconds(10));
    assertThat(StreamFlows.all("out")).hasSize(1);
  }

  @Test
  void wholeAtExactlyTheSizeLimitPasses() throws Exception {
    byte[] b = new byte[1 << 20];
    Arrays.fill(b, (byte) 'a');
    run(Map.of("mode", "whole", "sizeLimitMib", 1), b);
    Message m = StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(m.payload().get("size").asLong()).isEqualTo(1 << 20);
  }

  @Test
  void wholeOneByteOverTheSizeLimitFailsTheStreamAndSendsNothing() throws Exception {
    byte[] b = new byte[(1 << 20) + 1];
    Arrays.fill(b, (byte) 'a');
    run(Map.of("mode", "whole", "sizeLimitMib", 1), b);
    Message err = StreamFlows.await("error", Duration.ofSeconds(20));
    assertThat(err.error().what())
        .isEqualTo(
            "The stream in.txt is longer than this node's size limit of 1 MiB (it is 1,048,577 bytes):"
                + " nothing was sent, and the stream was ended. Raise the size limit (at most 256"
                + " MiB), or use Mode split.");
    Thread.sleep(200);
    assertThat(StreamFlows.all("out")).isEmpty();
  }
}
