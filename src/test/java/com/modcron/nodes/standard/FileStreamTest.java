// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.EngineBuilder;
import com.modcron.engine.NodeTester;
import com.modcron.engine.spi.FileAreas;
import com.modcron.node.Message;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.JsonNode;

/**
 * File Read's stream output and File Write's stream input in a real engine: a copy is whole, a
 * failed or stopped stream leaves no file, and a file changed while it streams fails the stream in
 * words.
 */
class FileStreamTest {
  @TempDir Path area;
  StreamFlows f;

  @AfterEach
  void stop() {
    if (f != null) f.close();
  }

  static void random(Path file, long bytes, long seed) throws Exception {
    SplittableRandom r = new SplittableRandom(seed);
    byte[] b = new byte[64 * 1024];
    try (OutputStream out = Files.newOutputStream(file)) {
      for (long left = bytes; left > 0; ) {
        r.nextBytes(b);
        int n = (int) Math.min(b.length, left);
        out.write(b, 0, n);
        left -= n;
      }
    }
  }

  static String sha(Path file) throws Exception {
    MessageDigest d = MessageDigest.getInstance("SHA-256");
    try (var in = Files.newInputStream(file)) {
      byte[] b = new byte[64 * 1024];
      for (int n; (n = in.read(b)) >= 0; ) d.update(b, 0, n);
    }
    return HexFormat.of().formatHex(d.digest());
  }

  /** Files in the area other than those named: none may be left beside a target. */
  List<String> otherFiles(String... named) throws Exception {
    try (Stream<Path> s = Files.walk(area)) {
      return s.filter(Files::isRegularFile)
          .map(p -> area.relativize(p).toString())
          .filter(n -> !List.of(named).contains(n))
          .toList();
    }
  }

  StreamFlows copyFlow(String write, String target) {
    return new StreamFlows(area, null)
        .node("read", "file-read", Map.of("file", "files:{{payload.from}}", "readAs", "stream"))
        .node("write", "file-write", Map.of("file", target, "write", write))
        .sink("out")
        .sink("ended")
        .sink("error")
        .wire("start", "out", "read")
        .pipe("read", "stream", "write", "stream")
        .wire("write", "out", "out")
        .wire("read", "ended", "ended")
        .wire("write", "ended", "ended")
        .wire("read", "error", "error")
        .wire("write", "error", "error");
  }

  @Test
  void fileReadStreamToFileWriteCopiesTheFileWholeAndSaysWhereAndHowMuch() throws Exception {
    random(area.resolve("in.bin"), 20L << 20, 1);
    f = copyFlow("replace", "files:copy/{{payload.name}}");
    f.deploy();
    f.fire(Map.of("from", "in.bin", "name", "out.bin"));
    Message out = StreamFlows.await("out", Duration.ofSeconds(60));
    assertThat(sha(area.resolve("copy/out.bin"))).isEqualTo(sha(area.resolve("in.bin")));
    JsonNode file = out.payload().get("file");
    assertThat(file.get("area").asString()).isEqualTo("files");
    assertThat(file.get("path").asString()).isEqualTo("copy/out.bin");
    assertThat(file.get("written").asLong()).isEqualTo(20L << 20);
    assertThat(file.get("size").asLong()).isEqualTo(20L << 20);
    // the origin: the message, with file, size and modified set, its other fields kept
    assertThat(out.payload().get("name").asString()).isEqualTo("out.bin");
    assertThat(out.payload().get("size").asLong()).isEqualTo(20L << 20);
    assertThat(out.payload().get("modified").asString()).isNotBlank();
    Message e1 = StreamFlows.await("ended", Duration.ofSeconds(10));
    Message e2 = StreamFlows.await("ended", Duration.ofSeconds(10));
    for (Message e : List.of(e1, e2)) {
      assertThat(e.payload().get("status").asString()).isEqualTo("ended");
      assertThat(e.payload().get("bytesIn").asLong() + e.payload().get("bytesOut").asLong())
          .isEqualTo(20L << 20);
    }
    assertThat(StreamFlows.all("error")).isEmpty();
    assertThat(otherFiles("in.bin", "copy/out.bin")).isEmpty();
  }

  @Test
  void anEmptyFileStreamsAsAnEmptyFile() throws Exception {
    Files.write(area.resolve("empty.txt"), new byte[0]);
    f = copyFlow("replace", "files:empty-copy.txt");
    f.deploy();
    f.fire(Map.of("from", "empty.txt"));
    StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(Files.size(area.resolve("empty-copy.txt"))).isZero();
  }

  @Test
  void appendAddsTheStreamToTheEnd() throws Exception {
    Files.writeString(area.resolve("part.txt"), "second\n");
    Files.writeString(area.resolve("log.txt"), "first\n");
    f = copyFlow("append", "files:log.txt");
    f.deploy();
    f.fire(Map.of("from", "part.txt"));
    StreamFlows.await("out", Duration.ofSeconds(20));
    assertThat(Files.readString(area.resolve("log.txt"))).isEqualTo("first\nsecond\n");
  }

  /** A name from the message led the stream to another folder, or to a file called as the folder. */
  @ParameterizedTest(name = "with ''{0}''")
  @CsvSource({
    "../out.txt, brings a \"..\" into the path",
    "'', leaves the end of the path empty",
  })
  void aNameThatBringsDotsOrIsEmptyIsRefusedAndNothingIsWritten(String name, String words) throws Exception {
    Files.writeString(area.resolve("in.txt"), "hello");
    f = copyFlow("replace", "files:copy/{{payload.name}}");
    f.deploy();
    f.fire(Map.of("from", "in.txt", "name", name));
    assertThat(StreamFlows.await("error", Duration.ofSeconds(20)).error().what())
        .startsWith("File is refused: the value of {{payload.name}} in the message ")
        .contains(words);
    assertThat(otherFiles("in.txt")).isEmpty();
  }

  @Test
  void createNewRefusesAFileThatExistsBeforeReadingAndChangesNothing() throws Exception {
    random(area.resolve("in.bin"), 4L << 20, 2);
    Files.writeString(area.resolve("there.bin"), "keep me");
    f = copyFlow("create-new", "files:there.bin");
    f.deploy();
    f.fire(Map.of("from", "in.bin"));
    Message err = StreamFlows.await("error", Duration.ofSeconds(20));
    assertThat(err.error().what()).contains("there.bin exists, and Write is create-new");
    assertThat(Files.readString(area.resolve("there.bin"))).isEqualTo("keep me");
    assertThat(otherFiles("in.bin", "there.bin")).isEmpty();
  }

  /** File Read's one stream to File Write and to a node that fails part-way: no file is left. */
  void failPartWay(String write, String target) throws Exception {
    random(area.resolve("in.bin"), 32L << 20, 3);
    f =
        copyFlow(write, target)
            .node("bad", "streams-test-failing", Map.of())
            .pipe("read", "stream", "bad", "in")
            .wire("bad", "error", "error")
            .wire("bad", "ended", "ended");
    f.deploy();
    f.fire(Map.of("from", "in.bin"));
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what()).contains("the test fails this stream");
    for (int i = 0; i < 3; i++)
      assertThat(StreamFlows.await("ended", Duration.ofSeconds(30)).payload().get("status").asString())
          .isEqualTo("failed");
    assertThat(StreamFlows.all("out")).as("File Write sends nothing for a failed stream").isEmpty();
  }

  @Test
  void aStreamFailingPartWayLeavesNoFileForCreateNew() throws Exception {
    failPartWay("create-new", "files:new.bin");
    assertThat(area.resolve("new.bin")).doesNotExist();
    assertThat(otherFiles("in.bin")).isEmpty();
  }

  @Test
  void aStreamFailingPartWayLeavesTheOldFileAsItWasForReplace() throws Exception {
    Files.writeString(area.resolve("old.bin"), "the old content");
    failPartWay("replace", "files:old.bin");
    assertThat(Files.readString(area.resolve("old.bin"))).isEqualTo("the old content");
    assertThat(otherFiles("in.bin", "old.bin")).isEmpty();
  }

  /** File Read → File Write, and the same stream to a gate that holds it after a mebibyte. */
  StreamFlows gatedCopy(String target) {
    return copyFlow("replace", target)
        .node("gate", "streams-test-gate", Map.of())
        .pipe("read", "stream", "gate", "in")
        .wire("gate", "ended", "ended");
  }

  static String readOrEmpty(Path p) {
    try {
      return Files.readString(p);
    } catch (java.io.IOException e) {
      return "";
    }
  }

  /** The gated copy of in.bin to files:copy.bin, and a message write to files:{{payload.target}}. */
  StreamFlows gatedCopyAndMessageWrite() {
    return gatedCopy("files:copy.bin")
        .node(
            "mwrite",
            "file-write",
            Map.of(
                "file", "files:{{payload.target}}",
                "write", "append",
                "addNewline", false,
                "contentFrom", "payload-text",
                "textPath", "payload.text"))
        .wire("start", "out", "mwrite")
        .wire("mwrite", "error", "error");
  }

  @Test
  void whileAStreamWritesAFileAMessageWriteToItIsRefusedNamingTheStream() throws Exception {
    random(area.resolve("in.bin"), 16L << 20, 6);
    f = gatedCopyAndMessageWrite();
    f.deploy();
    // the first message writes another file; its stream is held at the gate, writing copy.bin
    f.fire(Map.of("from", "in.bin", "target", "other.txt", "text", "first"));
    assertThat(StreamFlows.Gate.reached.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    // the message write runs on its own thread, beside the stream: wait until it has written
    // (the file exists the moment the append makes it, before its text is in)
    long until = System.nanoTime() + java.time.Duration.ofSeconds(30).toNanos();
    while (!"first".equals(readOrEmpty(area.resolve("other.txt"))) && System.nanoTime() < until)
      Thread.sleep(20);
    assertThat(Files.readString(area.resolve("other.txt"))).isEqualTo("first");
    // a message writes the file the stream is writing: refused, nothing written (a second stream
    // from the same message is refused too, in its own words)
    f.fire(Map.of("from", "in.bin", "target", "copy.bin", "text", "second"));
    List<String> said = new java.util.ArrayList<>();
    for (int i = 0; i < 2; i++) {
      said.add(StreamFlows.await("error", Duration.ofSeconds(30)).error().what());
    }
    assertThat(said)
        .anySatisfy(
            w ->
                assertThat(w)
                    .contains("is being written by a stream (since ")
                    .endsWith("nothing was written."));
    StreamFlows.Gate.open.countDown();
    StreamFlows.await("out", Duration.ofSeconds(60)); // the first stream's file is in place
    assertThat(Files.size(area.resolve("copy.bin"))).isEqualTo(16L << 20);
  }

  @Test
  void whileAStreamWritesAFileASecondStreamToItIsRefusedAsAnotherStream() throws Exception {
    random(area.resolve("in.bin"), 16L << 20, 7);
    f = gatedCopy("files:copy.bin");
    f.deploy();
    f.fire(Map.of("from", "in.bin"));
    assertThat(StreamFlows.Gate.reached.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    f.fire(Map.of("from", "in.bin")); // a second stream to the same file
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what())
        .contains("is being written by another stream (since ")
        .endsWith("nothing was written.");
    StreamFlows.Gate.open.countDown();
    StreamFlows.await("out", Duration.ofSeconds(60)); // the first stream's file is in place
    assertThat(Files.size(area.resolve("copy.bin"))).isEqualTo(16L << 20);
  }

  @Test
  void aFileThatShrinksWhileItStreamsFailsTheStreamInWordsAndLeavesNoFile() throws Exception {
    random(area.resolve("in.bin"), 16L << 20, 4);
    f = gatedCopy("files:copy.bin");
    f.deploy();
    f.fire(Map.of("from", "in.bin"));
    assertThat(StreamFlows.Gate.reached.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    try (RandomAccessFile raf = new RandomAccessFile(area.resolve("in.bin").toFile(), "rw")) {
      raf.setLength(4L << 20);
    }
    StreamFlows.Gate.open.countDown();
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what())
        .contains("File files:in.bin changed while it was streamed")
        .contains("shrank or was replaced")
        .contains("File Write leaves no file");
    assertThat(area.resolve("copy.bin")).doesNotExist();
    assertThat(otherFiles("in.bin")).isEmpty();
  }

  @Test
  void aFileWrittenToWhileItStreamsFailsTheStreamInWords() throws Exception {
    random(area.resolve("in.bin"), 16L << 20, 5);
    FileTime before = Files.getLastModifiedTime(area.resolve("in.bin"));
    f = gatedCopy("files:copy.bin");
    f.deploy();
    f.fire(Map.of("from", "in.bin"));
    assertThat(StreamFlows.Gate.reached.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    // the same size, its last bytes written over, and a modified time that differs for sure
    try (RandomAccessFile raf = new RandomAccessFile(area.resolve("in.bin").toFile(), "rw")) {
      raf.seek((16L << 20) - 10);
      raf.write(new byte[10]);
    }
    Files.setLastModifiedTime(area.resolve("in.bin"), FileTime.fromMillis(before.toMillis() + 5_000));
    StreamFlows.Gate.open.countDown();
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what()).contains("changed while it was streamed: it was written to");
    assertThat(area.resolve("copy.bin")).doesNotExist();
  }

  @Test
  void aFileReplacedByAnotherOfTheSameSizeAndTimeFailsTheStreamInWords() throws Exception {
    random(area.resolve("in.bin"), 16L << 20, 6);
    FileTime before = Files.getLastModifiedTime(area.resolve("in.bin"));
    f = gatedCopy("files:copy.bin");
    f.deploy();
    f.fire(Map.of("from", "in.bin"));
    assertThat(StreamFlows.Gate.reached.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    random(area.resolve("other.bin"), 16L << 20, 7);
    Files.setLastModifiedTime(area.resolve("other.bin"), before);
    Files.move(area.resolve("other.bin"), area.resolve("in.bin"), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    StreamFlows.Gate.open.countDown();
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what()).contains("its first bytes are not the ones streamed: it was replaced");
    assertThat(area.resolve("copy.bin")).doesNotExist();
  }

  @Test
  void aFileThatGrowsWhileItStreamsIsReadToTheSizeItHadAtTheStart() throws Exception {
    random(area.resolve("in.bin"), 8L << 20, 8);
    String was = sha(area.resolve("in.bin"));
    f = gatedCopy("files:copy.bin");
    f.deploy();
    f.fire(Map.of("from", "in.bin"));
    assertThat(StreamFlows.Gate.reached.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    Files.write(area.resolve("in.bin"), new byte[1 << 20], java.nio.file.StandardOpenOption.APPEND);
    StreamFlows.Gate.open.countDown();
    StreamFlows.await("out", Duration.ofSeconds(30));
    assertThat(sha(area.resolve("copy.bin"))).isEqualTo(was);
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void aDeployThatChangesTheFlowDuringAStreamStopsItAfterTheGraceAndLeavesNoFile() throws Exception {
    random(area.resolve("in.bin"), 16L << 20, 9);
    f = null;
    StreamFlows g =
        new StreamFlows(area, b -> b.limits(StreamFlows.grace(Duration.ofSeconds(1))));
    f = g;
    g.node("read", "file-read", Map.of("file", "files:{{payload.from}}", "readAs", "stream"))
        .node("write", "file-write", Map.of("file", "files:copy.bin"))
        .node("gate", "streams-test-gate", Map.of())
        .sink("out")
        .sink("ended")
        .wire("start", "out", "read")
        .pipe("read", "stream", "write", "stream")
        .pipe("read", "stream", "gate", "in")
        .wire("write", "out", "out")
        .wire("read", "ended", "ended")
        .wire("write", "ended", "ended")
        .wire("gate", "ended", "ended");
    g.deploy();
    g.fire(Map.of("from", "in.bin"));
    assertThat(StreamFlows.Gate.reached.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    // File Write's target changes: the running stream gets the grace, then is ended
    g.nodes.replaceAll(
        n -> n.id().equals("write") ? new com.modcron.engine.configuration.Node("write", null, "write", "file-write", StreamFlows.JSON.valueToTree(Map.of("file", "files:other.bin")), null, null) : n);
    g.deploy();
    Message ended = StreamFlows.await("ended", Duration.ofSeconds(30));
    assertThat(ended.payload().get("status").asString()).isEqualTo("stopped");
    Thread.sleep(500);
    assertThat(area.resolve("copy.bin")).doesNotExist();
    assertThat(StreamFlows.all("out")).isEmpty();
    assertThat(otherFiles("in.bin")).isEmpty();
  }

  @Test
  void aServerStopDuringAStreamLeavesNoFile() throws Exception {
    random(area.resolve("in.bin"), 16L << 20, 10);
    f = new StreamFlows(area, b -> b.limits(StreamFlows.grace(Duration.ofSeconds(1))));
    f.node("read", "file-read", Map.of("file", "files:{{payload.from}}", "readAs", "stream"))
        .node("write", "file-write", Map.of("file", "files:copy.bin"))
        .node("gate", "streams-test-gate", Map.of())
        .wire("start", "out", "read")
        .pipe("read", "stream", "write", "stream")
        .pipe("read", "stream", "gate", "in");
    f.deploy();
    f.fire(Map.of("from", "in.bin"));
    assertThat(StreamFlows.Gate.reached.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    f.engine.close();
    assertThat(area.resolve("copy.bin")).doesNotExist();
    assertThat(otherFiles("in.bin")).isEmpty();
  }

  @Test
  void simulatingStreamOpensNothingAndShowsTheFileItsSizeAndItsStart() throws Exception {
    Files.writeString(area.resolve("in.csv"), "id,name\n1,Ann\n2,Bob\n");
    var r =
        NodeTester.of(FileRead.class)
            .setUp(
                new NodeTester.SetUp() {
                  @Override
                  public void configure(EngineBuilder b) {
                    b.fileAreas(
                        new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0));
                  }
                })
            .run("{\"file\":\"files:in.csv\",\"readAs\":\"stream\"}", "{}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).isEmpty();
    String log = r.logLines().toString();
    assertThat(log).contains("Simulated: would open a stream on stream (in.csv, 20 bytes); not opened");
    assertThat(log).contains("Stream of files:in.csv on 'stream': 20 bytes").contains("id,name\\n1,Ann\\n2,Bob\\n");
  }

  @Test
  void aMessageNamingAMissingFileGoesToTheErrorOutputAndOpensNoStream() throws Exception {
    f = copyFlow("replace", "files:copy.bin");
    f.deploy();
    f.fire(Map.of("from", "nothing.bin"));
    assertThat(StreamFlows.await("error", Duration.ofSeconds(20)).error().what())
        .isEqualTo("There is no file files:nothing.bin.");
    Thread.sleep(200);
    assertThat(StreamFlows.all("ended")).isEmpty();
  }
}
