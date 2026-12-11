// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.EngineBuilder;
import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.FileAreas;
import com.modcron.node.DraftView;
import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * File Read, File Write, File Watch and CSV with the server's any-path switch on and off: a whole
 * path (such as /mnt/x/a.csv) has no area, core decides what is allowed, and a test run changes
 * nothing.
 */
class FileAnyPathTest {
  /** Where the files are: a whole path, not inside a file area. */
  @TempDir Path dir;

  /** Stands for the server's own data directory. */
  @TempDir Path ownData;

  /** A file area, to show that area:path goes on working. */
  @TempDir Path area;

  Engine engine;

  @AfterEach
  void stop() {
    FileWatchFlowTest.Start.HOST.set(null);
    if (engine != null) engine.close();
    FileWatchFlowTest.Sink.GOT.clear();
  }

  static Map<String, Object> config(Object... kv) {
    return FileReadTest.config(kv);
  }

  static String whole(Path p) {
    return p.toAbsolutePath().normalize().toString();
  }

  /** A node in a harness with a file area, and any path when the switch is on. */
  NodeHarness harness(Class<?> type, boolean anyPath, Map<String, ?> config) {
    var b = NodeHarness.of(type).fileArea("files", area);
    if (anyPath) b = b.filesAnyPath(ownData);
    return b.config(config).start();
  }

  /** The draft check's words for a fixed whole path: the node does not even start. */
  String draftRefusal(Class<?> type, boolean anyPath, Map<String, ?> config) {
    try (var h = harness(type, anyPath, config)) {
      return "started";
    } catch (IllegalStateException e) {
      return e.getMessage();
    }
  }

  static String msg(Path whole) throws Exception {
    return JsonMapper.builder().build().writeValueAsString(Map.of("file", whole(whole)));
  }

  static final String OWN =
      ": this path is inside Modcron's own data, so it is not used (a file area inside it is named"
          + " as area:path).";

  static final String OFF = " does not name a file area: write it as area:path, such as files:in/a.csv.";

  // ------------------------------------------------------------------ File Read

  @Test
  void fileReadReadsAWholePathWhenOnAndTheMessageHasNoArea() throws Exception {
    Path f = dir.resolve("a.csv");
    Files.writeString(f, "a,b\n1,2\n");
    try (var h = harness(FileRead.class, true, config("file", whole(f)))) {
      h.send("{}");
      Message m = h.next("out");
      assertThat(m.payload().has("area")).isFalse();
      assertThat(m.payload().get("path").asString()).isEqualTo(whole(f));
      assertThat(m.payload().get("size").asLong()).isEqualTo(8);
      var a = m.attachments().get("a.csv");
      assertThat(new String(a.copyBytes(), StandardCharsets.UTF_8)).isEqualTo("a,b\n1,2\n");
    }
  }

  @Test
  void fileReadStillReadsAreaAndPathWhenOn() throws Exception {
    Files.writeString(area.resolve("in.txt"), "hi");
    try (var h = harness(FileRead.class, true, config("file", "files:in.txt", "readAs", "text"))) {
      h.send("{}");
      Message m = h.next("out");
      assertThat(m.payload().get("area").asString()).isEqualTo("files");
      assertThat(m.payload().get("text").asString()).isEqualTo("hi");
    }
  }

  @Test
  void fileReadLinesOfAWholePathCarryNoAreaOnTheirDoneMessage() throws Exception {
    Path f = dir.resolve("a.log");
    Files.writeString(f, "one\ntwo\n");
    try (var h = harness(FileRead.class, true, config("file", whole(f), "readAs", "lines"))) {
      h.send("{}");
      Message first = h.next("out");
      assertThat(first.payload().get("line").asString()).isEqualTo("one");
      assertThat(first.payload().get("path").asString()).isEqualTo(whole(f));
      h.next("out");
      Message done = h.next("done");
      assertThat(done.payload().has("area")).isFalse();
      assertThat(done.payload().get("path").asString()).isEqualTo(whole(f));
      assertThat(done.payload().get("total").asLong()).isEqualTo(2);
    }
  }

  @Test
  void fileReadChunksOfAWholePathCarryNoAreaOnTheirDoneMessage() throws Exception {
    Path f = dir.resolve("a.bin");
    Files.write(f, new byte[100]);
    try (var h = harness(FileRead.class, true, config("file", whole(f), "readAs", "chunks"))) {
      h.send("{}");
      h.next("out");
      Message done = h.next("done");
      assertThat(done.payload().has("area")).isFalse();
      assertThat(done.payload().get("path").asString()).isEqualTo(whole(f));
    }
  }

  @Test
  void fileReadRefusesAWholePathInCoresWordsWhenOff() throws Exception {
    Path f = dir.resolve("a.csv");
    Files.writeString(f, "a\n");
    assertThat(draftRefusal(FileRead.class, false, config("file", whole(f))))
        .isEqualTo(
            "The node does not pass the draft check: [file: '" + whole(f) + "'" + OFF + "]");
  }

  @Test
  void fileReadRefusesTheServersOwnDataWhenOn() throws Exception {
    Path secret = ownData.resolve("secret.txt");
    Files.writeString(secret, "no");
    assertThat(draftRefusal(FileRead.class, true, config("file", whole(secret))))
        .isEqualTo(
            "The node does not pass the draft check: [file: '" + whole(secret) + "'" + OWN + "]");
    // and when the message names it
    try (var h = harness(FileRead.class, true, config())) {
      h.send(msg(secret));
      assertThat(h.nextError().error().what()).isEqualTo("'" + whole(secret) + "'" + OWN);
    }
  }

  @Test
  void fileReadFromTheMessageTakesAWholePathWhenOnAndRefusesItWhenOff() throws Exception {
    Path f = dir.resolve("m.txt");
    Files.writeString(f, "from the message");
    String msg = JsonMapper.builder().build().writeValueAsString(Map.of("file", whole(f)));
    try (var h = harness(FileRead.class, true, config("readAs", "text"))) {
      h.send(msg);
      assertThat(h.next("out").payload().get("text").asString()).isEqualTo("from the message");
    }
    try (var h = harness(FileRead.class, false, config("readAs", "text"))) {
      h.send(msg);
      assertThat(h.nextError().error().what()).isEqualTo("'" + whole(f) + "'" + OFF);
    }
  }

  @Test
  void onlyInAreaRefusesAWholePathBecauseItNamesNoArea() throws Exception {
    Path f = dir.resolve("a.csv");
    Files.writeString(f, "a\n");
    for (boolean on : new boolean[] {true, false}) {
      try (var h = harness(FileRead.class, on, config("onlyInArea", "files"))) {
        h.send(msg(f));
        assertThat(h.nextError().error().what())
            .isEqualTo(
                "The file '"
                    + whole(f)
                    + "' is a whole path, which names no area: this node reads only in the area"
                    + " 'files' (its Only in area setting).");
      }
    }
    Files.writeString(area.resolve("in.txt"), "x");
    try (var h = harness(FileRead.class, true, config("file", "files:in.txt", "onlyInArea", "files"))) {
      h.send("{}");
      assertThat(h.next("out").payload().get("area").asString()).isEqualTo("files");
    }
  }

  @Test
  void aTestRunReadsAWholePathWhenOn() throws Exception {
    Path f = dir.resolve("t.csv");
    Files.writeString(f, "a,b\n1,2\n");
    SimulationResult r =
        simulate(FileRead.class, true, "{\"file\":\"" + whole(f) + "\"}", "{}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs().getFirst().message().payload().get("size").asLong()).isEqualTo(8);
  }

  // ------------------------------------------------------------------ the draft check and its words

  static FileRead.Config readConfig(Map<String, Object> m) {
    return JsonMapper.builder().build().convertValue(m, FileRead.Config.class);
  }

  static DraftView outsideCaller() {
    return new DraftView() {
      @Override
      public boolean reachableDownstream(String id) {
        return false;
      }

      @Override
      public boolean reachableUpstream(String id) {
        return false;
      }

      @Override
      public List<String> outsideInputTriggersUpstream() {
        return List.of("HTTP In");
      }

      @Override
      public boolean secretExists(String name) {
        return false;
      }

      @Override
      public boolean variableExists(String name) {
        return false;
      }

      @Override
      public boolean outputWired(String output) {
        return false;
      }
    };
  }

  @Test
  void theOutsideInputWarningNamesTheMachineWhereTheServerAllowsAnyPath() {
    List<Problem> p =
        new FileRead().validate(readConfig(config("file", "{{payload.file}}")), outsideCaller());
    assertThat(p).hasSize(1);
    assertThat(p.getFirst().message())
        .isEqualTo(
            "A caller of HTTP In can choose which file this node reads, in any area this namespace"
                + " may use, or anywhere on the machine if the server allows any path: set Only in"
                + " area, or give the File a fixed folder.");
    assertThat(
            new FileRead()
                .validate(
                    readConfig(config("file", "{{payload.file}}", "onlyInArea", "files")),
                    outsideCaller()))
        .isEmpty();
  }

  @Test
  void fileWatchTheDraftCheckLetsAWholePathThroughAndStillRefusesAPlainName() {
    assertThat(FileWatchTest.problems(FileWatchTest.cfg("/mnt/x/in", null, null, null, null, null, null)))
        .isEmpty();
    assertThat(FileWatchTest.problems(FileWatchTest.cfg("in", null, null, null, null, null, null)))
        .containsExactly(
            "folder: 'in' does not name a file area: write it as area:path, such as files:in.");
  }

  // ------------------------------------------------------------------ File Write

  @Test
  void fileWriteReplacesAppendsAndCreatesNewAtAWholePathMakingTheMissingFolders() throws Exception {
    Path f = dir.resolve("deep/er/out.txt");
    try (var h =
        harness(FileWrite.class, true, config("file", whole(f), "contentFrom", "payload-text"))) {
      h.send("\"first\"");
      JsonNode file = h.next("out").payload().get("file");
      assertThat(file.has("area")).isFalse();
      assertThat(file.get("path").asString()).isEqualTo(whole(f));
      assertThat(file.get("size").asLong()).isEqualTo(5);
      assertThat(file.get("written").asLong()).isEqualTo(5);
      h.send("\"second\"");
      h.next("out");
    }
    assertThat(Files.readString(f)).isEqualTo("second");

    Path log = dir.resolve("logs/new/app.log");
    try (var h =
        harness(
            FileWrite.class,
            true,
            config("file", whole(log), "write", "append", "contentFrom", "payload-text"))) {
      h.send("\"one\"");
      h.next("out");
      h.send("\"two\"");
      assertThat(h.next("out").payload().get("file").get("size").asLong()).isEqualTo(8);
    }
    assertThat(Files.readString(log)).isEqualTo("one\ntwo\n");

    Path fresh = dir.resolve("only/once/a.txt");
    try (var h =
        harness(
            FileWrite.class,
            true,
            config("file", whole(fresh), "write", "create-new", "contentFrom", "payload-text"))) {
      h.send("\"x\"");
      h.next("out");
      h.send("\"y\"");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "There is a file " + whole(fresh) + " already, and this write makes only new ones.");
    }
    assertThat(Files.readString(fresh)).isEqualTo("x");
  }

  @Test
  void fileWriteWithMakeFoldersOffRefusesAMissingFolderOfAWholePathAndWritesInAnExistingOne()
      throws Exception {
    Path f = dir.resolve("none/x.txt");
    try (var h =
        harness(
            FileWrite.class,
            true,
            config("file", whole(f), "contentFrom", "payload-text", "makeFolders", false))) {
      h.send("\"x\"");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "There is no folder "
                  + whole(dir.resolve("none"))
                  + " to write "
                  + whole(f)
                  + " in, and Make folders is off.");
      Files.createDirectories(dir.resolve("none"));
      h.send("\"x\"");
      h.next("out");
    }
    assertThat(Files.readString(f)).isEqualTo("x");
  }

  @Test
  void fileWriteRefusesAWholePathInCoresWordsWhenOff() throws Exception {
    Path f = dir.resolve("off.txt");
    assertThat(
            draftRefusal(
                FileWrite.class, false, config("file", whole(f), "contentFrom", "payload-text")))
        .isEqualTo(
            "The node does not pass the draft check: [file: '" + whole(f) + "'" + OFF + "]");
    // and when the message names it
    try (var h =
        harness(
            FileWrite.class,
            false,
            config("file", "{{payload.file}}", "contentFrom", "payload-text", "textPath", "payload.file"))) {
      h.send(msg(f));
      assertThat(h.nextError().error().what()).isEqualTo("'" + whole(f) + "'" + OFF);
    }
    assertThat(f).doesNotExist();
  }

  @Test
  void fileWriteRefusesTheServersOwnDataWhenOnAndWritesNothingThere() throws Exception {
    Path f = ownData.resolve("sub/x.txt");
    assertThat(
            draftRefusal(
                FileWrite.class, true, config("file", whole(f), "contentFrom", "payload-text")))
        .isEqualTo(
            "The node does not pass the draft check: [file: '" + whole(f) + "'" + OWN + "]");
    try (var h =
        harness(
            FileWrite.class,
            true,
            config("file", "{{payload.file}}", "contentFrom", "payload-text", "textPath", "payload.file"))) {
      h.send(msg(f));
      assertThat(h.nextError().error().what()).isEqualTo("'" + whole(f) + "'" + OWN);
    }
    assertThat(ownData.resolve("sub")).doesNotExist();
  }

  @Test
  void fileWriteStillWritesAreaAndPathWhenOn() throws Exception {
    try (var h =
        harness(
            FileWrite.class, true, config("file", "files:out/a.txt", "contentFrom", "payload-text"))) {
      h.send("\"x\"");
      JsonNode file = h.next("out").payload().get("file");
      assertThat(file.get("area").asString()).isEqualTo("files");
      assertThat(file.get("path").asString()).isEqualTo("out/a.txt");
    }
    assertThat(Files.readString(area.resolve("out/a.txt"))).isEqualTo("x");
  }

  @Test
  void aTestRunOfFileWriteAtAWholePathChangesNothingAndSaysWhatItWouldWrite() throws Exception {
    Path f = dir.resolve("keep/me.txt");
    Files.createDirectories(f.getParent());
    Files.writeString(f, "old");
    Path fresh = dir.resolve("never/made.txt");
    for (Path target : List.of(f, fresh)) {
      SimulationResult r =
          simulate(
              FileWrite.class,
              true,
              "{\"file\": \"" + whole(target) + "\", \"contentFrom\": \"payload-text\"}",
              "\"new text\"");
      assertThat(r.error()).isNull();
      JsonNode file = r.outputs().getFirst().message().payload().get("file");
      assertThat(file.get("simulated").asBoolean()).isTrue();
      assertThat(file.has("area")).isFalse();
      assertThat(file.get("path").asString()).isEqualTo(whole(target));
      assertThat(file.get("written").asLong()).isZero();
      assertThat(r.logLines().toString()).contains("Simulated: would replace " + whole(target));
    }
    assertThat(Files.readString(f)).isEqualTo("old");
    assertThat(dir.resolve("never")).doesNotExist();
  }

  // ------------------------------------------------------------------ File Watch

  @Test
  void fileWatchWatchesAWholePathAndReportsFileAsTheWholePath() throws Exception {
    Path in = Files.createDirectories(dir.resolve("in"));
    try (var h =
        harness(FileWatch.class, true, FileWatchTest.config("folder", whole(in)))) {
      Files.writeString(in.resolve("a.csv"), "x");
      Message m = FileWatchTest.next(h);
      JsonNode p = m.payload();
      assertThat(p.has("area")).isFalse();
      assertThat(p.get("path").asString()).isEqualTo(whole(in.resolve("a.csv")));
      assertThat(p.get("file").asString()).isEqualTo(whole(in.resolve("a.csv")));
      assertThat(p.get("kind").asString()).isEqualTo("new");
      assertThat(p.get("size").asLong()).isEqualTo(1);
    }
  }

  @Test
  void fileWatchStillReportsAreaAndFileWhenOn() throws Exception {
    Files.createDirectories(area.resolve("in"));
    try (var h = harness(FileWatch.class, true, FileWatchTest.config())) {
      Files.writeString(area.resolve("in/a.csv"), "x");
      JsonNode p = FileWatchTest.next(h).payload();
      assertThat(p.get("area").asString()).isEqualTo("files");
      assertThat(p.get("file").asString()).isEqualTo("files:in/a.csv");
    }
  }

  @Test
  void fileWatchRefusesAWholePathInCoresWordsWhenOffAndTheServersOwnDataWhenOn() throws Exception {
    Path in = Files.createDirectories(dir.resolve("in"));
    assertThat(draftRefusal(FileWatch.class, false, FileWatchTest.config("folder", whole(in))))
        .isEqualTo(
            "The node does not pass the draft check: [folder: '" + whole(in) + "'" + OFF + "]");
    Path own = Files.createDirectories(ownData.resolve("in"));
    assertThat(draftRefusal(FileWatch.class, true, FileWatchTest.config("folder", whole(own))))
        .isEqualTo(
            "The node does not pass the draft check: [folder: '" + whole(own) + "'" + OWN + "]");
  }

  // ------------------------------------------------------------------ File Watch -> File Read, -> CSV

  void watchThenRead(boolean anyPath, Path in, Map<String, Object> readConfig, String next)
      throws Exception {
    EngineBuilder b =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(FileWatch.class, FileRead.class, Csv.class, FileWatchFlowTest.Sink.class)
            .fileAreas(
                anyPath
                    ? new FileAreas(
                        List.of(new FileAreas.Area("files", area, Set.of())), p -> 0, true, ownData)
                    : new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0));
    engine = b.build();
    engine.start();
    var nodes =
        new java.util.ArrayList<>(
            List.of(
                FileWatchFlowTest.node(
                    "watch", "file-watch", Map.of("folder", whole(in), "settleSeconds", 0.3, "pollSeconds", 1)),
                FileWatchFlowTest.node("read", "file-read", readConfig),
                FileWatchFlowTest.node("sink-read", "watch-test-sink", Map.of("key", "read")),
                FileWatchFlowTest.node("sink-error", "watch-test-sink", Map.of("key", "error"))));
    var wires =
        new java.util.ArrayList<>(
            List.of(
                FileWatchFlowTest.wire("watch", "out", "read"),
                FileWatchFlowTest.wire("read", "error", "sink-error")));
    if (next == null) wires.add(FileWatchFlowTest.wire("read", "out", "sink-read"));
    else {
      nodes.add(FileWatchFlowTest.node("csv", next, Map.of()));
      wires.add(FileWatchFlowTest.wire("read", "out", "csv"));
      wires.add(FileWatchFlowTest.wire("csv", "out", "sink-read"));
      wires.add(FileWatchFlowTest.wire("csv", "error", "sink-error"));
    }
    engine
        .configure()
        .putFlow(new Flow("f", "default", "f", "", nodes, wires, List.of()));
    var problems = engine.configure().check().problems();
    assertThat(problems.stream().filter(p -> p.severity().name().equals("ERROR")).toList())
        .isEmpty();
    engine.configure().deploy("test");
    Thread.sleep(500); // the watch is open
  }

  @Test
  void fileWatchThenFileReadAtTheirDefaultsReadsAWholePathFile() throws Exception {
    Path in = Files.createDirectories(dir.resolve("in"));
    watchThenRead(true, in, Map.of(), null);
    Files.writeString(in.resolve("orders.csv"), "a,b\n1,2\n");
    Message m = FileWatchFlowTest.Sink.of("read").poll(10, TimeUnit.SECONDS);
    assertThat(m)
        .as("File Read's message; error: " + FileWatchFlowTest.Sink.of("error"))
        .isNotNull();
    assertThat(m.payload().has("area")).isFalse();
    assertThat(m.payload().get("path").asString()).isEqualTo(whole(in.resolve("orders.csv")));
    var a = m.attachments().get("orders.csv");
    assertThat(new String(a.copyBytes(), StandardCharsets.UTF_8)).isEqualTo("a,b\n1,2\n");
    assertThat(FileWatchFlowTest.Sink.of("error")).isEmpty();
  }

  @Test
  void fileWatchThenFileReadThenCsvAtTheirDefaultsParsesAWholePathFile() throws Exception {
    Path in = Files.createDirectories(dir.resolve("in"));
    watchThenRead(true, in, Map.of(), "csv");
    Files.writeString(in.resolve("people.csv"), "Name,Age\nAda,36\nGrace,45\n");
    Message first = FileWatchFlowTest.Sink.of("read").poll(10, TimeUnit.SECONDS);
    assertThat(first)
        .as("a CSV row; error: " + FileWatchFlowTest.Sink.of("error"))
        .isNotNull();
    assertThat(first.payload().get("row").get("Name").asString()).isEqualTo("Ada");
    assertThat(FileWatchFlowTest.Sink.of("error")).isEmpty();
  }

  @Test
  void fileReadAfterFileWatchRefusesAWholePathFileInWordsWhenOnlyInAreaIsSet() throws Exception {
    Path in = Files.createDirectories(dir.resolve("in"));
    watchThenRead(true, in, Map.of("onlyInArea", "files"), null);
    Files.writeString(in.resolve("x.txt"), "x");
    Message err = FileWatchFlowTest.Sink.of("error").poll(10, TimeUnit.SECONDS);
    assertThat(err).isNotNull();
    assertThat(err.error().what()).contains("is a whole path, which names no area");
    assertThat(FileWatchFlowTest.Sink.of("read")).isEmpty();
  }

  // ------------------------------------------------------------------ CSV

  @Test
  void fileReadOfAWholePathThenCsvAtTheirDefaultsParsesIt() throws Exception {
    Path f = dir.resolve("in.csv");
    Files.writeString(f, "Name;Age\nAda;36\n");
    Message read;
    try (var h = harness(FileRead.class, true, config("file", whole(f)))) {
      h.send("{}");
      read = h.next("out");
    }
    try (var h = NodeHarness.of(Csv.class).start()) {
      h.send(read);
      Message row = h.next("out");
      assertThat(row.payload().toString()).contains("Ada");
    }
  }

  // ------------------------------------------------------------------ helpers

  SimulationResult simulate(Class<?> type, boolean anyPath, String config, String payload) {
    return NodeTester.of(type)
        .setUp(
            new NodeTester.SetUp() {
              @Override
              public void configure(EngineBuilder b) {
                b.fileAreas(
                    anyPath
                        ? new FileAreas(
                            List.of(new FileAreas.Area("files", area, Set.of())),
                            p -> 0,
                            true,
                            ownData)
                        : new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0));
              }
            })
        .run(config, payload);
  }
}
