// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.node.Message;
import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Stream Buffer in a real engine, behind File Read's stream: split into lines (sent only as the
 * flow has room), whole as text or an attachment.
 */
class StreamBufferTest {
  @TempDir Path area;
  StreamFlows f;

  @AfterEach
  void stop() {
    if (f != null) f.close();
  }

  StreamFlows flow(Map<String, Object> buffer, Map<String, Object> sink) {
    Map<String, Object> s = new HashMap<>(Map.of("key", "out"));
    s.putAll(sink);
    return new StreamFlows(area, null)
        .node("read", "file-read", Map.of("file", "files:{{payload.from}}", "readAs", "stream"))
        .node("buffer", "stream-buffer", buffer)
        .node("out", "streams-test-sink", s)
        .sink("ended")
        .sink("error")
        .wire("start", "out", "read")
        .pipe("read", "stream", "buffer", "in")
        .wire("buffer", "out", "out")
        .wire("read", "ended", "ended")
        .wire("buffer", "ended", "ended")
        .wire("read", "error", "error")
        .wire("buffer", "error", "error");
  }

  @Test
  void splitSendsOneMessagePerLineWithItsIndexDescendingFromTheOrigin() throws Exception {
    Files.write(area.resolve("in.txt"), "\uFEFFfirst\r\nsecond\n\nlast".getBytes(StandardCharsets.UTF_8));
    f = flow(Map.of(), Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.txt", "batch", "b-7"));
    StreamFlows.awaitCount("out", 4, Duration.ofSeconds(20));
    List<Message> got = StreamFlows.all("out");
    assertThat(got.stream().map(m -> m.payload().get("text").asString()))
        .containsExactly("first", "second", "", "last");
    assertThat(got.stream().map(m -> m.payload().get("index").asLong())).containsExactly(0L, 1L, 2L, 3L);
    // one hop from the origin: File Read's message, which carries the trigger's trace
    Message first = got.getFirst();
    assertThat(first.traceId()).isEqualTo(StreamFlows.await("ended", Duration.ofSeconds(10)).traceId());
    Message ended = StreamFlows.await("ended", Duration.ofSeconds(10));
    assertThat(ended.payload().get("status").asString()).isEqualTo("ended");
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void skipEmptyLeavesOutBlankLinesButKeepsTheirIndex() throws Exception {
    Files.writeString(area.resolve("in.txt"), "a\n\n\nb\n");
    f = flow(Map.of("skipEmpty", true), Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.txt"));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20));
    Thread.sleep(200);
    List<Message> got = StreamFlows.all("out");
    assertThat(got.stream().map(m -> m.payload().get("text").asString())).containsExactly("a", "b");
    assertThat(got.stream().map(m -> m.payload().get("index").asLong())).containsExactly(0L, 3L);
  }

  @Test
  void aTextDelimiterAndAnEncodingSplitAsGiven() throws Exception {
    Files.write(area.resolve("in.txt"), "caf\u00e9;;na\u00efve;;".getBytes(java.nio.charset.Charset.forName("windows-1252")));
    f = flow(Map.of("delimiter", ";;", "encoding", "Windows-1252"), Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.txt"));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20));
    assertThat(StreamFlows.all("out").stream().map(m -> m.payload().get("text").asString()))
        .containsExactly("caf\u00e9", "na\u00efve");
  }

  @Test
  void utf16WithAByteOrderMarkIsSplitIntoLines() throws Exception {
    Files.write(area.resolve("in.txt"), "\uFEFFeins\r\nzw\u00f6\r\n".getBytes(StandardCharsets.UTF_16LE));
    f = flow(Map.of("encoding", "UTF-16"), Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.txt"));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20));
    assertThat(StreamFlows.all("out").stream().map(m -> m.payload().get("text").asString()))
        .containsExactly("eins", "zw\u00f6");
  }

  @Test
  void piecesAsAttachmentsCarryTheBytesAsTheyAre() throws Exception {
    Files.write(area.resolve("in.bin"), new byte[] {1, 2, 0x1e, (byte) 0xff, 0x1e});
    f = flow(Map.of("delimiter", "1e", "delimiterAs", "hex", "sendAs", "attachment"), Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.bin"));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20));
    List<Message> got = StreamFlows.all("out");
    assertThat(got.get(0).attachments().get("in.bin").bytesDoNotModify()).containsExactly(1, 2);
    assertThat(got.get(1).attachments().get("in.bin").bytesDoNotModify()).containsExactly((byte) 0xff);
    assertThat(got.get(1).payload().get("size").asInt()).isEqualTo(1);
  }

  @Test
  void wholeSendsTheStreamAsTextOrAsAnAttachmentInOneMessage() throws Exception {
    Files.writeString(area.resolve("in.csv"), "id,name\n1,Ann\n");
    f = flow(Map.of("mode", "whole"), Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    Message m = StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(m.payload().get("text").asString()).isEqualTo("id,name\n1,Ann\n");
    assertThat(m.payload().get("size").asLong()).isEqualTo(14);
    f.close();
    f = flow(Map.of("mode", "whole", "sendAs", "attachment"), Map.of());
    f.deploy();
    f.fire(Map.of("from", "in.csv"));
    m = StreamFlows.await("out", Duration.ofSeconds(20));
    var a = m.attachments().get("in.csv");
    assertThat(new String(a.bytesDoNotModify(), StandardCharsets.UTF_8)).isEqualTo("id,name\n1,Ann\n");
    assertThat(a.contentType()).isEqualTo("text/csv");
  }

  /**
   * A slow node behind a small inbox budget: Stream Buffer waits for room, so File Read waits too;
   * every line arrives, in order, nothing goes to an error output.
   */
  @Test
  void aSlowNodeBehindSlowsTheStreamAndEveryLineArrivesInOrder() throws Exception {
    int lines = 60_000;
    try (BufferedWriter w = Files.newBufferedWriter(area.resolve("in.txt"))) {
      for (int i = 0; i < lines; i++) w.write("line " + i + " " + "x".repeat(80) + "\n");
    }
    f = new StreamFlows(area, b -> b.inboxBytes(2L << 20));
    f.node("read", "file-read", Map.of("file", "files:{{payload.from}}", "readAs", "stream"))
        .node("buffer", "stream-buffer", Map.of())
        .node("out", "streams-test-sink", Map.of("key", "out", "sleepMs", 0))
        .sink("ended")
        .sink("error")
        .wire("start", "out", "read")
        .pipe("read", "stream", "buffer", "in")
        .wire("buffer", "out", "out")
        .wire("buffer", "ended", "ended")
        .wire("read", "error", "error")
        .wire("buffer", "error", "error")
        .wire("out", "error", "error");
    f.deploy();
    f.fire(Map.of("from", "in.txt"));
    StreamFlows.awaitCount("out", lines, Duration.ofSeconds(120));
    List<Message> got = StreamFlows.all("out");
    for (int i = 0; i < lines; i += 997)
      assertThat(got.get(i).payload().get("text").asString()).startsWith("line " + i + " ");
    assertThat(got.getLast().payload().get("index").asLong()).isEqualTo(lines - 1);
    assertThat(StreamFlows.await("ended", Duration.ofSeconds(10)).payload().get("messagesSent").asLong())
        .isEqualTo(lines);
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void aMessageSentToStreamBufferGoesToTheErrorOutputInWords() {
    var r = NodeTester.run(StreamBuffer.class, "{}", "{}");
    assertThat(r.error()).startsWith("Stream Buffer takes streams, not messages");
  }

  @Test
  void theDraftCheckRefusesAWrongDelimiterAndLimits() throws Exception {
    var sb = new StreamBuffer();
    assertThat(sb.validate(new StreamBuffer.Config("split", "0g", "hex", null, null, null, null, null, null), null))
        .anyMatch(p -> p.field().equals("delimiter") && p.message().contains("Hex is pairs of digits"));
    assertThat(sb.validate(new StreamBuffer.Config("split", "a\\q", "text", null, null, null, null, null, null), null))
        .anyMatch(p -> p.field().equals("delimiter"));
    assertThat(sb.validate(new StreamBuffer.Config("split", null, null, 0, null, null, null, null, null), null))
        .anyMatch(p -> p.field().equals("largestPiece"));
    assertThat(sb.validate(new StreamBuffer.Config("whole", null, null, null, null, 257, null, null, null), null))
        .anyMatch(p -> p.field().equals("sizeLimitMib"));
    assertThat(sb.validate(new StreamBuffer.Config(null, null, null, null, null, null, null, null, null), null)).isEmpty();
  }
}
