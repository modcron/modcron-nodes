// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.FileAreas;
import com.modcron.node.Field;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

/** File Watch wired into File Read, in a real engine. */
class FileWatchFlowTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  @TempDir Path area;
  Engine engine;

  @NodeType(id = "watch-test-sink", name = "Sink")
  public static class Sink implements ProcessNode<Sink.Config> {
    static final Map<String, LinkedBlockingQueue<Message>> GOT = new ConcurrentHashMap<>();

    public record Config(@Field String key) {}

    static LinkedBlockingQueue<Message> of(String key) {
      return GOT.computeIfAbsent(key, k -> new LinkedBlockingQueue<>());
    }

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      of(host.config().key()).add(in);
      return Outputs.none();
    }
  }

  /** Starts a flow when the test says. */
  @NodeType(id = "watch-test-start", name = "Start", category = "triggers")
  public static class Start implements com.modcron.node.TriggerNode<com.modcron.node.NoConfig> {
    static final java.util.concurrent.atomic.AtomicReference<
            com.modcron.node.TriggerHost<com.modcron.node.NoConfig>>
        HOST = new java.util.concurrent.atomic.AtomicReference<>();

    @Override
    public void start(com.modcron.node.TriggerHost<com.modcron.node.NoConfig> host) {
      HOST.set(host);
    }
  }

  @AfterEach
  void stop() {
    Start.HOST.set(null);
    if (engine != null) engine.close();
    Sink.GOT.clear();
  }

  static Node node(String id, String type, Object config) {
    return new Node(id, null, id, type, JSON.valueToTree(config), null, null);
  }

  static Connection wire(String from, String output, String to) {
    return new Connection(
        from + "-" + output + "-" + to, new Connection.From(from, output), new Connection.To(to));
  }

  void run(Map<String, Object> readConfig) throws Exception {
    Files.createDirectories(area.resolve("in"));
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(FileWatch.class, FileRead.class, Sink.class)
            .fileAreas(new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0))
            .build();
    engine.start();
    List<Node> nodes =
        List.of(
            node("watch", "file-watch", Map.of("folder", "files:in", "settleSeconds", 0.3, "pollSeconds", 1)),
            node("read", "file-read", readConfig),
            node("sink-read", "watch-test-sink", Map.of("key", "read")),
            node("sink-error", "watch-test-sink", Map.of("key", "error")));
    engine
        .configure()
        .putFlow(
            new Flow(
                "f",
                "default",
                "f",
                "",
                nodes,
                List.of(
                    wire("watch", "out", "read"),
                    wire("read", "out", "sink-read"),
                    wire("read", "error", "sink-error")),
                List.of()));
    var problems = engine.configure().check().problems();
    assertThat(problems.stream().filter(p -> p.severity().name().equals("ERROR")).toList())
        .isEmpty();
    engine.configure().deploy("test");
    awaitTheWatchIsOpen();
  }

  /**
   * The watch takes its baseline some time after the deploy, and a file that exists by then is not
   * news. So new files are put in until one is reported: a reported file was new after the
   * baseline, so the watch is open. (A plain wait is a guess that a busy machine breaks.)
   */
  void awaitTheWatchIsOpen() throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    for (int i = 0; System.nanoTime() < end; i++) {
      Files.writeString(area.resolve("in/ready-" + i + ".txt"), "x");
      if (Sink.of("read").poll(200, TimeUnit.MILLISECONDS) != null) return;
    }
    throw new AssertionError(
        "the File Watch did not report a new file in 30 s: it is not open; error: " + Sink.of("error"));
  }

  /** The next message about a file that is not one of the ready-files. */
  static Message nextReal(long seconds) throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    while (System.nanoTime() < end) {
      Message m = Sink.of("read").poll(200, TimeUnit.MILLISECONDS);
      if (m != null && !m.payload().get("path").asString().startsWith("in/ready-")) return m;
    }
    return null;
  }

  @Test
  void fileReadWithNoSettingsReadsTheChangesFile() throws Exception {
    run(Map.of());
    Files.writeString(area.resolve("in/orders.csv"), "a,b\n1,2\n");
    Message m = nextReal(10);
    assertThat(m).as("File Read's message; error: " + Sink.of("error")).isNotNull();
    assertThat(m.payload().get("path").asString()).isEqualTo("in/orders.csv");
    var a = m.attachments().get("orders.csv");
    assertThat(new String(a.copyBytes(), StandardCharsets.UTF_8)).isEqualTo("a,b\n1,2\n");
    assertThat(Sink.of("error")).isEmpty();
  }

  @Test
  void onlyInAreaRefusesAFileInAnotherAreaInWords() throws Exception {
    Files.createDirectories(area.resolve("in"));
    Path other = Files.createDirectories(area.resolveSibling(area.getFileName() + "-other"));
    Files.writeString(other.resolve("secret.txt"), "no");
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(FileRead.class, Sink.class, Start.class)
            .fileAreas(
                new FileAreas(
                    List.of(
                        new FileAreas.Area("files", area, Set.of()),
                        new FileAreas.Area("other", other, Set.of())),
                    p -> 0))
            .build();
    engine.start();
    engine
        .configure()
        .putFlow(
            new Flow(
                "f",
                "default",
                "f",
                "",
                List.of(
                    node("start", "watch-test-start", Map.of()),
                    node("read", "file-read", Map.of("onlyInArea", "files")),
                    node("sink-read", "watch-test-sink", Map.of("key", "read")),
                    node("sink-error", "watch-test-sink", Map.of("key", "error"))),
                List.of(
                    wire("start", "out", "read"),
                    wire("read", "out", "sink-read"),
                    wire("read", "error", "sink-error")),
                List.of()));
    assertThat(
            engine.configure().check().problems().stream()
                .filter(p -> p.severity().name().equals("ERROR")))
        .isEmpty();
    engine.configure().deploy("test");
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (Start.HOST.get() == null && System.nanoTime() < end) Thread.sleep(10);
    Files.writeString(area.resolve("in/ok.txt"), "fine");
    for (String f : List.of("files:in/ok.txt", "other:secret.txt"))
      Start.HOST
          .get()
          .emit("out", Start.HOST.get().newMessage(JSON.readTree("{\"file\": \"" + f + "\"}")));
    Message ok = Sink.of("read").poll(10, TimeUnit.SECONDS);
    assertThat(ok).isNotNull();
    assertThat(ok.attachments().get("ok.txt").copyBytes()).isEqualTo("fine".getBytes());
    Message refused = Sink.of("error").poll(10, TimeUnit.SECONDS);
    assertThat(refused).isNotNull();
    assertThat(refused.error().what())
        .isEqualTo(
            "The file 'other:secret.txt' is not in the area 'files': this node reads only in that"
                + " area (its Only in area setting).");
    assertThat(Sink.of("read")).isEmpty();
  }

  @Test
  void fileWriteStillRequiresItsFile() throws Exception {
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(FileWrite.class)
            .fileAreas(new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0))
            .build();
    engine.start();
    engine
        .configure()
        .putFlow(
            new Flow(
                "f",
                "default",
                "f",
                "",
                List.of(node("write", "file-write", Map.of())),
                List.of(),
                List.of()));
    assertThat(engine.configure().check().problems())
        .anyMatch(p -> p.nodeId().equals("write") && p.message().equals("File is required"));
  }

  /** The warnings on the File Read of a flow that starts with the given trigger. */
  List<String> readWarnings(String triggerType, Object triggerConfig, Map<String, Object> read) {
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(HttpIn.class, FileWatch.class, FileRead.class)
            .fileAreas(new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0))
            .build();
    engine.start();
    engine
        .configure()
        .putFlow(
            new Flow(
                "f",
                "default",
                "f",
                "",
                List.of(
                    new Node(
                        "trigger",
                        null,
                        "Orders hook",
                        triggerType,
                        JSON.valueToTree(triggerConfig),
                        null,
                        null), node("read", "file-read", read)),
                List.of(wire("trigger", "out", "read")),
                List.of()));
    return engine.configure().check().problems().stream()
        .filter(p -> p.nodeId().equals("read") && p.severity().name().equals("WARNING"))
        .map(p -> p.message())
        .filter(m -> m.contains("choose which file"))
        .toList();
  }

  @Test
  void aFileReadTakingItsFileFromAMessageWarnsOnlyBehindATriggerThatTakesOutsideInput()
      throws Exception {
    Files.createDirectories(area.resolve("in"));
    Map<String, Object> hook = Map.of("path", "/orders");
    String words =
        "A caller of Orders hook can choose which file this node reads, in any area this namespace may"
            + " use, or anywhere on the machine if the server allows any path: set Only in area,"
            + " or give the File a fixed folder.";
    assertThat(readWarnings("http-in", hook, Map.of())).containsExactly(words);
    stop();
    assertThat(readWarnings("http-in", hook, Map.of("file", "{{payload.body.file}}")))
        .containsExactly(words);
    stop();
    // limited to an area, or a fixed folder with the message only filling in a name: no warning
    assertThat(readWarnings("http-in", hook, Map.of("onlyInArea", "files"))).isEmpty();
    stop();
    assertThat(readWarnings("http-in", hook, Map.of("file", "files:in/{{payload.body.name}}")))
        .isEmpty();
    stop();
    // File Watch shapes its own payload: no warning at the defaults
    assertThat(readWarnings("file-watch", Map.of("folder", "files:in"), Map.of())).isEmpty();
  }
}
