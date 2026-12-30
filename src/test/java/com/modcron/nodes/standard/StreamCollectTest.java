// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Connections;
import com.modcron.engine.NodeTester;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.node.Message;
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
 * The Stream node's Collect mode in a real engine: File Read (stream) → Stream Buffer → (a node)
 * → Stream (Collect) → File Write, closed by the end tag Stream Buffer puts on its last piece, by
 * idle, or by a count.
 */
class StreamCollectTest {
  @TempDir Path area;
  StreamFlows f;

  @AfterEach
  void stop() {
    StreamCollect.writerStartWait = Duration.ofSeconds(10);
    if (f != null) f.close();
  }

  static Map<String, Object> collect(Object... more) {
    Map<String, Object> c = new HashMap<>(Map.of("streams", "collect", "textPath", "payload.text"));
    for (int i = 0; i < more.length; i += 2) c.put((String) more[i], more[i + 1]);
    return c;
  }

  /** File Read (stream) → Stream Buffer → [middle] → Stream (collect) → File Write. */
  StreamFlows lines(Map<String, Object> collect, String middle, String target) {
    StreamFlows g =
        new StreamFlows(area, null)
            .node("read", "file-read", Map.of("file", "files:{{payload.from}}", "readAs", "stream"))
            .node("buffer", "stream-buffer", Map.of())
            .node("collect", "stream", collect)
            .node("write", "file-write", Map.of("file", target))
            .sink("out")
            .sink("ended")
            .sink("error")
            .wire("start", "out", "read")
            .pipe("read", "stream", "buffer", "in")
            .pipe("collect", "stream", "write", "stream")
            .wire("write", "out", "out")
            .wire("collect", "ended", "ended")
            .wire("read", "error", "error")
            .wire("buffer", "error", "error")
            .wire("collect", "error", "error")
            .wire("write", "error", "error");
    if (middle == null) g.wire("buffer", "out", "collect");
    else g.node("middle", middle, Map.of()).wire("buffer", "out", "middle").wire("middle", "out", "collect");
    return g;
  }

  @Test
  void theLinesOfAFileAreCollectedBackIntoOneFileClosedByTheEndTag() throws Exception {
    Files.writeString(area.resolve("in.txt"), "one\ntwo\n\nfour");
    f = lines(collect(), null, "files:out.txt");
    f.deploy();
    f.fire(Map.of("from", "in.txt"));
    Message out = StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(Files.readString(area.resolve("out.txt"))).isEqualTo("one\ntwo\n\nfour");
    assertThat(out.payload().get("file").get("written").asLong()).isEqualTo(13);
    Message ended = StreamFlows.await("ended", Duration.ofSeconds(10));
    assertThat(ended.payload().get("status").asString()).isEqualTo("ended");
    assertThat(ended.payload().get("bytesOut").asLong()).isEqualTo(13);
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"last-piece", "empty-message"})
  void aFileEndingInALineEndAndOneWithoutBothPassThroughUnchanged(String markEnd) throws Exception {
    Files.writeString(area.resolve("ends.txt"), "one\ntwo\n\n");
    Files.writeString(area.resolve("open.txt"), "one\ntwo");
    Files.writeString(area.resolve("blank.txt"), "\n");
    f = lines(collect(), null, "files:out-{{history[0].payload.from}}");
    f.nodes.replaceAll(
        n -> n.id().equals("buffer")
            ? new com.modcron.engine.configuration.Node("buffer", null, "buffer", "stream-buffer", StreamFlows.JSON.valueToTree(Map.of("markEnd", markEnd)), null, null)
            : n);
    f.deploy();
    f.fire(Map.of("from", "ends.txt"));
    f.fire(Map.of("from", "open.txt"));
    f.fire(Map.of("from", "blank.txt"));
    StreamFlows.awaitCount("out", 3, Duration.ofSeconds(20));
    for (String n : List.of("ends.txt", "open.txt", "blank.txt"))
      assertThat(Files.readAllBytes(area.resolve("out-" + n))).as(n).isEqualTo(Files.readAllBytes(area.resolve(n)));
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void twoRunsAtOnceGiveTwoFiles() throws Exception {
    StringBuilder a = new StringBuilder(), b = new StringBuilder();
    for (int i = 0; i < 20_000; i++) {
      a.append("a").append(i).append('\n');
      b.append("b").append(i).append('\n');
    }
    a.append("a-end");
    b.append("b-end");
    Files.writeString(area.resolve("a.txt"), a);
    Files.writeString(area.resolve("b.txt"), b);
    f = lines(collect(), null, "files:out-{{history[0].payload.from}}");
    f.deploy();
    f.fire(Map.of("from", "a.txt"));
    f.fire(Map.of("from", "b.txt"));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(60));
    assertThat(Files.readString(area.resolve("out-a.txt"))).isEqualTo(a.toString());
    assertThat(Files.readString(area.resolve("out-b.txt"))).isEqualTo(b.toString());
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void aDroppedLastLineClosesByIdle() throws Exception {
    Files.writeString(area.resolve("in.txt"), "one\ntwo\nthree");
    f = lines(collect("closeOnIdle", true, "idleSeconds", 1), "streams-test-drop-last", "files:out.txt");
    f.deploy();
    long t0 = System.nanoTime();
    f.fire(Map.of("from", "in.txt"));
    StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(System.nanoTime() - t0).isGreaterThanOrEqualTo(Duration.ofSeconds(1).toNanos());
    assertThat(Files.readString(area.resolve("out.txt"))).isEqualTo("one\ntwo");
    assertThat(StreamFlows.await("ended", Duration.ofSeconds(10)).payload().get("status").asString())
        .isEqualTo("ended");
  }

  @Test
  void aDroppedLastLineWithNoOtherRuleFailsAtTheStreamsIdleTimeAndLeavesNoFile() throws Exception {
    Files.writeString(area.resolve("in.txt"), "one\ntwo\nthree");
    f =
        new StreamFlows(area, null)
            .node("read", "file-read", Map.of("file", "files:{{payload.from}}", "readAs", "stream"))
            .node("buffer", "stream-buffer", Map.of())
            .node("drop", "streams-test-drop-last", Map.of())
            .node("collect", "stream", collect(), new EngineSettings(null, null, null, null, 1))
            .node("write", "file-write", Map.of("file", "files:out.txt"))
            .sink("out")
            .sink("ended")
            .sink("error")
            .wire("start", "out", "read")
            .pipe("read", "stream", "buffer", "in")
            .wire("buffer", "out", "drop")
            .wire("drop", "out", "collect")
            .pipe("collect", "stream", "write", "stream")
            .wire("write", "out", "out")
            .wire("collect", "ended", "ended")
            .wire("write", "error", "error");
    f.deploy();
    f.fire(Map.of("from", "in.txt"));
    Message ended = StreamFlows.await("ended", Duration.ofSeconds(20));
    assertThat(ended.payload().get("status").asString()).isEqualTo("stopped");
    assertThat(ended.payload().get("reason").asString()).contains("no byte moved for 1 s");
    assertThat(area.resolve("out.txt")).doesNotExist();
    assertThat(StreamFlows.all("out")).isEmpty();
  }

  /** Start → Stream (collect) → File Write, one file per stream, named after its first message. */
  StreamFlows messages(Map<String, Object> collect) {
    return new StreamFlows(area, null)
        .node("collect", "stream", collect)
        .node("write", "file-write", Map.of("file", "files:out-{{payload.n}}.txt"))
        .sink("out")
        .sink("ended")
        .sink("error")
        .wire("start", "out", "collect")
        .pipe("collect", "stream", "write", "stream")
        .wire("write", "out", "out")
        .wire("collect", "ended", "ended")
        .wire("collect", "error", "error")
        .wire("write", "error", "error");
  }

  @Test
  void streamsClosedByIdleAreNotKeptWhenTheirRunNeverComesAgain() throws Exception {
    f = messages(collect("textPath", "payload.t", "closeOnIdle", true, "idleSeconds", 1));
    f.deploy();
    int runs = 0;
    for (int batch = 0; batch < 10; batch++) {
      for (int i = 0; i < 100; i++) f.fire(Map.of("n", ++runs, "t", "x"));
      StreamFlows.awaitCount("out", runs, Duration.ofSeconds(30)); // each closed by idle
    }
    // each batch's messages swept the batches before it: at most the last batch is kept
    assertThat(StreamCollect.newest.openStreams()).isLessThanOrEqualTo(100);
    Thread.sleep(150);
    var host = StreamFlows.Start.HOST.get();
    // a run of one tagged message: opens and closes at once, and the ended ones are swept first
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of("n", "last", "t", "y"))).withTags(java.util.Set.of("end-of-stream")));
    StreamFlows.awaitCount("out", runs + 1, Duration.ofSeconds(20));
    assertThat(StreamCollect.newest.openStreams()).isZero();
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void aRunOfThreeMessagesIsClosedByTheCount() throws Exception {
    f = messages(collect("textPath", "payload.t", "closeOnTag", false, "closeOnCount", true, "count", 3, "keepApartBy", "nothing"));
    f.deploy();
    for (int i = 1; i <= 7; i++) f.fire(Map.of("n", i, "t", "line " + i));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20));
    assertThat(Files.readString(area.resolve("out-1.txt"))).isEqualTo("line 1\nline 2\nline 3");
    assertThat(Files.readString(area.resolve("out-4.txt"))).isEqualTo("line 4\nline 5\nline 6");
    Thread.sleep(300);
    assertThat(area.resolve("out-7.txt")).doesNotExist(); // still open: the count is not reached
    assertThat(StreamFlows.all("out")).hasSize(2);
  }

  @Test
  void keptApartByAValueTheEndTagClosesOnlyItsOwnStreamAndAnEmptiedMessageJustCloses()
      throws Exception {
    f = messages(collect("textPath", "payload.t", "keepApartBy", "value", "keepApartValue", "{{payload.d}}", "between", "other", "betweenText", ";"));
    f.deploy();
    var host = StreamFlows.Start.HOST.get();
    f.fire(Map.of("n", "x", "d", "x", "t", "x1"));
    f.fire(Map.of("n", "y", "d", "y", "t", "y1"));
    f.fire(Map.of("n", "x2", "d", "x", "t", "x2"));
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of("d", "y"))).withTags(java.util.Set.of("end-of-stream")));
    Message out = StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(out.payload().get("file").get("path").asString()).isEqualTo("out-y.txt");
    assertThat(Files.readString(area.resolve("out-y.txt"))).isEqualTo("y1");
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of("d", "x", "t", "x3"))).withTags(java.util.Set.of("end-of-stream")));
    StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(Files.readString(area.resolve("out-x.txt"))).isEqualTo("x1;x2;x3");
  }

  @Test
  void anEmptiedMessageAddsNothingNotEvenTheSeparator() throws Exception {
    f = messages(collect("textPath", "payload.t", "keepApartBy", "nothing"));
    f.deploy();
    var host = StreamFlows.Start.HOST.get();
    f.fire(Map.of("n", 1, "t", "a"));
    f.fire(Map.of("n", 2));
    f.fire(Map.of("n", 3, "t", ""));
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of("t", "c"))).withTags(java.util.Set.of("end-of-stream")));
    StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(Files.readString(area.resolve("out-1.txt"))).isEqualTo("a\n\nc"); // an empty text is a blank line
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void aMessageAfterTheCloseOpensANewStream() throws Exception {
    f = messages(collect("textPath", "payload.t", "keepApartBy", "nothing"));
    f.deploy();
    var host = StreamFlows.Start.HOST.get();
    f.fire(Map.of("n", 1, "t", "a"));
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of("t", "b"))).withTags(java.util.Set.of("end-of-stream")));
    f.fire(Map.of("n", 2, "t", "c"));
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of("t", "d"))).withTags(java.util.Set.of("end-of-stream")));
    StreamFlows.awaitCount("out", 2, Duration.ofSeconds(20));
    assertThat(Files.readString(area.resolve("out-1.txt"))).isEqualTo("a\nb");
    assertThat(Files.readString(area.resolve("out-2.txt"))).isEqualTo("c\nd");
  }

  @Test
  void withNoPipeRoomTheOpeningMessageGoesToTheErrorOutputAndTheRunningStreamCarriesOn()
      throws Exception {
    StreamCollect.writerStartWait = Duration.ofMillis(500);
    // room for one stream connection only: the share's reserve, and one connection's charge
    var connections =
        new Connections(4 * Connections.STREAM_OPEN_BYTES + Connections.PIPE_EDGE_BYTES, Connections.DEFAULT_THREADS);
    f =
        new StreamFlows(
                area,
                b -> b.connections(connections))
            .node("collect", "stream", collect("textPath", "payload.t", "keepApartBy", "value", "keepApartValue", "{{payload.d}}"))
            .node("write", "file-write", Map.of("file", "files:out-{{payload.d}}.txt"))
            .sink("out")
            .sink("error")
            .wire("start", "out", "collect")
            .pipe("collect", "stream", "write", "stream")
            .wire("write", "out", "out")
            .wire("collect", "error", "error")
            .wire("write", "error", "error");
    f.deploy();
    long noStream = connections.used();
    var host = StreamFlows.Start.HOST.get();
    f.fire(Map.of("d", "x", "t", "x1"));
    f.fire(Map.of("d", "y", "t", "y1"));
    Message refused = StreamFlows.await("error", Duration.ofSeconds(20));
    assertThat(refused.payload().get("t").asString()).isEqualTo("y1");
    assertThat(refused.error().details()).as("the refusal carries details").isNotNull();
    assertThat(refused.error().details().path("kind").asString("")).isEqualTo("result-refused");
    assertThat(refused.error().details().path("why").asString("")).isEqualTo("stream");
    f.fire(Map.of("d", "y", "t", "y2")); // its group could not open: refused too, never a file missing a part
    Message second = StreamFlows.await("error", Duration.ofSeconds(20));
    assertThat(second.error().what()).contains("belongs to a stream that could not be opened");
    f.fire(Map.of("d", "x", "t", "x2"));
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of("d", "x", "t", "x3"))).withTags(java.util.Set.of("end-of-stream")));
    StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(Files.readString(area.resolve("out-x.txt"))).isEqualTo("x1\nx2\nx3");
    assertThat(area.resolve("out-y.txt")).doesNotExist();
    // the writer's message can be out before x's stream has given its room back
    long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (connections.used() > noStream && System.nanoTime() < end) Thread.sleep(5);
    assertThat(connections.used()).as("x's room is given back").isEqualTo(noStream);
    // the refused group's end tag ends it: the next message of y opens a stream now there is room
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of("d", "y"))).withTags(java.util.Set.of("end-of-stream")));
    StreamFlows.await("error", Duration.ofSeconds(20));
    f.fire(Map.of("d", "y", "t", "y4"));
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree(Map.of("d", "y"))).withTags(java.util.Set.of("end-of-stream")));
    StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(Files.readString(area.resolve("out-y.txt"))).isEqualTo("y4");
  }

  @Test
  void simulatingOpensNothing() {
    var r =
        NodeTester.run(
            StreamNodeType.class,
            "{\"streams\":\"collect\",\"textPath\":\"payload.t\",\"streamName\":\"out.txt\"}",
            "{\"t\":\"hello\"}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).isEmpty();
    assertThat(r.logLines().toString()).contains("Simulated: would open a stream on stream (out.txt");
  }

  @Test
  void theDraftCheckRefusesMoreThanOneWorkerWithCollect() throws Exception {
    f = messages(collect());
    f.nodes.removeIf(n -> n.id().equals("collect"));
    f.node("collect", "stream", collect(), new EngineSettings(null, null, null, null, null, 4));
    assertThat(f.checkErrors())
        .anySatisfy(e -> assertThat(e).startsWith("engineSettings.workers: ").contains("Workers must be 1"));
  }

  @Test
  void theDraftCheckWantsARuleThatCloses() {
    var problems =
        new StreamNodeType()
            .validate(
                StreamFlows.JSON.convertValue(
                    collect("closeOnTag", false, "keepApartBy", "value"), StreamNodeType.Config.class),
                null);
    assertThat(problems.stream().map(p -> p.field()).toList()).containsExactlyInAnyOrder("closeOnTag", "keepApartValue");
  }

  @Test
  void streamBufferTagsOnlyTheLastPiece() throws Exception {
    f =
        new StreamFlows(area, null)
            .node("stream", "stream", Map.of())
            .node("buffer", "stream-buffer", Map.of())
            .sink("out")
            .wire("start", "out", "stream")
            .pipe("stream", "stream", "buffer", "in")
            .wire("buffer", "out", "out");
    f.deploy();
    var host = StreamFlows.Start.HOST.get();
    // a tag the origin carries is not this stream's end: only the last piece keeps it
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree("a\nb\nc")).withTags(java.util.Set.of("end-of-stream", "mine")));
    StreamFlows.awaitCount("out", 3, Duration.ofSeconds(20));
    List<Message> all = StreamFlows.all("out");
    assertThat(all.stream().map(m -> m.payload().get("text").asString())).containsExactly("a", "b", "c");
    assertThat(all.get(0).tags()).containsExactly("mine");
    assertThat(all.get(1).tags()).containsExactly("mine");
    assertThat(all.get(2).tags()).containsExactlyInAnyOrder("mine", "end-of-stream");
    // ended with the delimiter: the last piece says so
    host.emit("out", host.newMessage(StreamFlows.JSON.valueToTree("d\ne\n")));
    StreamFlows.awaitCount("out", 5, Duration.ofSeconds(20));
    all = StreamFlows.all("out");
    assertThat(all.get(3).tags()).isEmpty();
    assertThat(all.get(4).tags()).containsExactlyInAnyOrder("end-of-stream", "delimiter-at-end");
  }

  @Test
  void streamBufferMarksTheEndEachWayInSplitAndWhole() throws Exception {
    f =
        new StreamFlows(area, null)
            .node("stream", "stream", Map.of())
            .node("whole", "stream-buffer", Map.of("mode", "whole"))
            .node("wholeEmpty", "stream-buffer", Map.of("mode", "whole", "markEnd", "empty-message"))
            .node("empty", "stream-buffer", Map.of("markEnd", "empty-message"))
            .node("untagged", "stream-buffer", Map.of("markEnd", "no"))
            .sink("out")
            .sink("outEmpty")
            .sink("split")
            .sink("plain")
            .wire("start", "out", "stream")
            .pipe("stream", "stream", "whole", "in")
            .pipe("stream", "stream", "wholeEmpty", "in")
            .pipe("stream", "stream", "empty", "in")
            .pipe("stream", "stream", "untagged", "in")
            .wire("whole", "out", "out")
            .wire("wholeEmpty", "out", "outEmpty")
            .wire("empty", "out", "split")
            .wire("untagged", "out", "plain");
    f.deploy();
    f.fire("a\nb\n");
    assertThat(StreamFlows.await("out", Duration.ofSeconds(20)).tags()).containsExactly("end-of-stream");
    StreamFlows.awaitCount("outEmpty", 2, Duration.ofSeconds(20));
    List<Message> we = StreamFlows.all("outEmpty");
    assertThat(we.get(0).tags()).isEmpty();
    assertThat(we.get(0).payload().get("text").asString()).isEqualTo("a\nb\n");
    assertThat(we.get(1).tags()).containsExactly("end-of-stream");
    assertThat(we.get(1).payload().has("text")).isFalse();
    StreamFlows.awaitCount("split", 3, Duration.ofSeconds(20));
    List<Message> sp = StreamFlows.all("split");
    assertThat(sp.stream().map(m -> m.payload().path("text").asString(null))).containsExactly("a", "b", null);
    assertThat(sp.get(0).tags()).isEmpty();
    assertThat(sp.get(1).tags()).isEmpty();
    assertThat(sp.get(2).tags()).containsExactlyInAnyOrder("end-of-stream", "delimiter-at-end");
    assertThat(sp.get(2).payload().get("index").asLong()).isEqualTo(2);
    StreamFlows.awaitCount("plain", 2, Duration.ofSeconds(20));
    Thread.sleep(200);
    assertThat(StreamFlows.all("plain")).hasSize(2).allSatisfy(m -> assertThat(m.tags()).isEmpty());
  }

  static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }
}
