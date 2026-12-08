// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.node.Message;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The Stream node in a real engine: a message's text or attachment as a stream, to File Write or Stream Buffer. */
class StreamNodeTest {
  @TempDir Path area;
  StreamFlows f;

  @AfterEach
  void stop() {
    if (f != null) f.close();
  }

  StreamFlows toFile(Map<String, Object> stream, String target) {
    return new StreamFlows(area, null)
        .node("stream", "stream", stream)
        .node("write", "file-write", Map.of("file", target))
        .sink("out")
        .sink("ended")
        .sink("error")
        .wire("start", "out", "stream")
        .pipe("stream", "stream", "write", "stream")
        .wire("write", "out", "out")
        .wire("stream", "ended", "ended")
        .wire("write", "ended", "ended")
        .wire("stream", "error", "error")
        .wire("write", "error", "error");
  }

  @Test
  void textAtAPathIsStreamedToFileWriteInItsEncoding() throws Exception {
    f = toFile(Map.of("textPath", "payload.csv", "encoding", "ISO-8859-1"), "files:out/{{payload.name}}");
    f.deploy();
    f.fire(Map.of("csv", "a;b\nüber;1\n", "name", "x.csv"));
    Message out = StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(Files.readAllBytes(area.resolve("out/x.csv")))
        .isEqualTo("a;b\nüber;1\n".getBytes(StandardCharsets.ISO_8859_1));
    assertThat(out.payload().get("file").get("written").asLong()).isEqualTo(11);
    assertThat(StreamFlows.await("ended", Duration.ofSeconds(10)).payload().get("status").asString())
        .isEqualTo("ended");
  }

  @Test
  void anAttachmentIsStreamedAsItsBytes() throws Exception {
    f = toFile(Map.of("contentFrom", "attachment"), "files:copy.bin");
    f.deploy();
    byte[] b = {0, 1, 2, (byte) 0xff};
    var host = StreamFlows.Start.HOST.get();
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of())).withAttachment("data.bin", "application/octet-stream", b));
    StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(Files.readAllBytes(area.resolve("copy.bin"))).isEqualTo(b);
  }

  @Test
  void streamToStreamBufferSplitsTheTextIntoLines() throws Exception {
    f =
        new StreamFlows(area, null)
            .node("stream", "stream", Map.of())
            .node("buffer", "stream-buffer", Map.of())
            .sink("out")
            .wire("start", "out", "stream")
            .pipe("stream", "stream", "buffer", "in")
            .wire("buffer", "out", "out");
    f.deploy();
    f.fire("one\r\ntwo\nthree");
    StreamFlows.awaitCount("out", 3, Duration.ofSeconds(20));
    assertThat(StreamFlows.all("out").stream().map(m -> m.payload().get("text").asString()))
        .containsExactly("one", "two", "three");
  }

  @Test
  void aMissingAttachmentOrACharacterTheEncodingCannotHoldGoesToTheErrorOutputAndOpensNoStream()
      throws Exception {
    f = toFile(Map.of("contentFrom", "attachment"), "files:copy.bin");
    f.deploy();
    f.fire(Map.of());
    assertThat(StreamFlows.await("error", Duration.ofSeconds(20)).error().what())
        .isEqualTo(
            "The message has no attachment to send: Content from is attachment. Choose"
                + " payload-text to send text from the payload.");
    f.close();
    f = toFile(Map.of("encoding", "ISO-8859-1"), "files:copy.txt");
    f.deploy();
    f.fire("5 €");
    assertThat(StreamFlows.await("error", Duration.ofSeconds(20)).error().what())
        .isEqualTo(
            "The text has '€' (character 3), which ISO-8859-1 cannot encode: choose UTF-8 or"
                + " UTF-16. Nothing was sent.");
    Thread.sleep(200);
    assertThat(StreamFlows.all("ended")).isEmpty();
    assertThat(area.resolve("copy.txt")).doesNotExist();
  }

  @Test
  void simulatingOpensNoStreamAndShowsTheSizeAndTheStart() {
    var r = NodeTester.run(StreamNodeType.class, "{\"streamName\":\"{{payload.n}}\",\"textPath\":\"payload.t\"}", "{\"n\":\"a.txt\",\"t\":\"hello\\nworld\"}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).isEmpty();
    String log = r.logLines().toString();
    assertThat(log).contains("Stream a.txt on 'stream': 11 bytes; all of it as text: hello\\nworld");
    assertThat(log).contains("Simulated: would open a stream on stream (a.txt, 11 bytes); not opened");
  }

  @Test
  void theDraftCheckRefusesAWrongChoiceAndEncoding() {
    var problems =
        new StreamNodeType().validate(new StreamNodeType.Config("file", null, "EBCDIC", null, null, null, null, null, null, null, null, null, null, null, null, null), null);
    assertThat(problems.stream().map(p -> p.field()).toList()).containsExactlyInAnyOrder("contentFrom", "encoding");
    assertThat(new StreamNodeType().validate(new StreamNodeType.Config(null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null), null)).isEmpty();
  }
}
