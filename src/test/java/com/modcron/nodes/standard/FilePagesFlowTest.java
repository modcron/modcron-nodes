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
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Whole flows in a real engine: a large file read page by page, 'more' wired back
 * into the node, each page put back together by Join from the Split marks.
 */
class FilePagesFlowTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  @TempDir Path area;
  Engine engine;

  /** Starts a flow when the test says. */
  @NodeType(id = "pages-test-start", name = "Start", category = "triggers")
  public static class Start implements TriggerNode<NoConfig> {
    static final AtomicReference<TriggerHost<NoConfig>> HOST = new AtomicReference<>();

    @Override
    public void start(TriggerHost<NoConfig> host) {
      HOST.set(host);
    }
  }

  /** Collects what reaches it, by its key. */
  @NodeType(id = "pages-test-sink", name = "Sink")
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

  @AfterEach
  void stop() {
    if (engine != null) engine.close();
    Sink.GOT.clear();
    Start.HOST.set(null);
  }

  static Node node(String id, String type, Object config) {
    return new Node(id, null, id, type, JSON.valueToTree(config), null, null);
  }

  static Connection wire(String from, String output, String to) {
    return new Connection(
        from + "-" + output + "-" + to, new Connection.From(from, output), new Connection.To(to));
  }

  void run(List<Node> nodes, List<Connection> wires) throws Exception {
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Start.class, Sink.class, FileRead.class, Csv.class, Join.class)
            .fileAreas(new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0))
            .build();
    engine.start();
    List<Node> all = new ArrayList<>(nodes);
    all.add(node("start", "pages-test-start", Map.of()));
    for (String k : List.of("joined", "done", "error"))
      all.add(node("sink-" + k, "pages-test-sink", Map.of("key", k)));
    engine.configure().putFlow(new Flow("f", "default", "f", "", all, wires, List.of()));
    var problems = engine.configure().check().problems();
    assertThat(problems.stream().filter(p -> p.severity().name().equals("ERROR")).toList()).isEmpty();
    engine.configure().deploy("test");
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (Start.HOST.get() == null && System.nanoTime() < end) Thread.sleep(10);
    Start.HOST.get().emit("out", Start.HOST.get().newMessage(JSON.readTree("{}")));
  }

  static Message await(String key, Duration within) throws InterruptedException {
    Message m = Sink.of(key).poll(within.toMillis(), TimeUnit.MILLISECONDS);
    Message err = Sink.of("error").poll();
    if (err != null) throw new AssertionError("error output: " + err.error().what());
    return m;
  }

  @Test
  void aCsvOfOnePageFlowsThroughFileReadCsvAndJoinEachRowOnce() throws Exception {
    StringBuilder csv = new StringBuilder("id,name,amount\r\n");
    for (int i = 1; i <= 4_000; i++)
      csv.append(i).append(",\"Name ").append(i).append("\",").append(i % 97).append(".5\r\n");
    Files.writeString(area.resolve("big.csv"), csv);
    run(
        List.of(
            node("read", "file-read", Map.of("file", "files:big.csv")),
            node("csv", "csv", Map.of("types", "numbers-and-booleans")),
            node("join", "join", Map.of("timeoutSeconds", 120))),
        List.of(
            wire("start", "out", "read"),
            wire("read", "out", "csv"),
            wire("csv", "out", "join"),
            wire("join", "out", "sink-joined"),
            wire("csv", "done", "sink-done"),
            wire("read", "error", "sink-error"),
            wire("csv", "error", "sink-error"),
            wire("join", "error", "sink-error")));
    Message done = await("done", Duration.ofSeconds(60));
    assertThat(done).as("the page's done message").isNotNull();
    assertThat(done.payload().get("total").asLong()).isEqualTo(4_000);
    assertThat(done.payload().get("done").asBoolean()).isTrue();
    Message joined = await("joined", Duration.ofSeconds(60));
    assertThat(joined).as("the rows joined back").isNotNull();
    assertThat(joined.payload().size()).isEqualTo(4_000);
    long expect = 1;
    for (JsonNode part : joined.payload()) {
      assertThat(part.get("number").asLong()).isEqualTo(expect);
      assertThat(part.get("row").get("id").asLong()).isEqualTo(expect);
      expect++;
    }
    assertThat(joined.tags()).noneMatch(t -> t.startsWith("split:"));
    JsonNode last = joined.payload().get(3_999).get("row");
    assertThat(last.toString()).isEqualTo("{\"id\":4000,\"name\":\"Name 4000\",\"amount\":" + (4_000 % 97) + ".5}");
  }

  @Test
  void aCsvOneRowOverThePageIsRefusedInWordsAndNothingIsSent() throws Exception {
    StringBuilder csv = new StringBuilder("id,name\r\n");
    for (int i = 1; i <= 2_001; i++) csv.append(i).append(",Name ").append(i).append("\r\n");
    Files.writeString(area.resolve("over.csv"), csv);
    run(
        List.of(
            node("read", "file-read", Map.of("file", "files:over.csv")),
            node("csv", "csv", Map.of("limit", 2_000))),
        List.of(
            wire("start", "out", "read"),
            wire("read", "out", "csv"),
            wire("csv", "out", "sink-joined"),
            wire("csv", "done", "sink-done"),
            wire("read", "error", "sink-error"),
            wire("csv", "error", "sink-error")));
    Message err = Sink.of("error").poll(30, TimeUnit.SECONDS);
    assertThat(err).as("an error").isNotNull();
    assertThat(err.error().what())
        .startsWith("The CSV in the attachment over.csv has more than one page of rows: this node reads up to its Limit of 2,000 rows,")
        .endsWith("or split the file. Nothing was sent.");
    Thread.sleep(300);
    assertThat(Sink.of("joined")).isEmpty();
    assertThat(Sink.of("done")).isEmpty();
  }

  /**
   * A replace that fails part-way (here the area's disk reaches the free space the server
   * keeps after the first check) leaves the old file as it was, with nothing beside it.
   */
  @Test
  void aReplaceThatFailsPartWayKeepsTheOldFile() throws Exception {
    Files.writeString(area.resolve("keep.bin"), "the old file");
    java.util.concurrent.atomic.AtomicInteger looks = new java.util.concurrent.atomic.AtomicInteger();
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Start.class, Sink.class, FileWrite.class)
            .fileAreas(
                new FileAreas(
                    List.of(new FileAreas.Area("files", area, Set.of())),
                    folder -> looks.getAndIncrement() == 0 ? 0 : Long.MAX_VALUE))
            .build();
    engine.start();
    List<Node> nodes =
        List.of(
            node("start", "pages-test-start", Map.of()),
            node("write", "file-write", Map.of("file", "files:keep.bin")),
            node("sink-ok", "pages-test-sink", Map.of("key", "ok")),
            node("sink-error", "pages-test-sink", Map.of("key", "error")));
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
                    wire("start", "out", "write"),
                    wire("write", "out", "sink-ok"),
                    wire("write", "error", "sink-error")),
                List.of()));
    engine.configure().deploy("test");
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (Start.HOST.get() == null && System.nanoTime() < end) Thread.sleep(10);
    var host = Start.HOST.get();
    host.emit(
        "out",
        host.newMessage(JSON.readTree("{}"))
            .withAttachment("x", "application/octet-stream", new byte[3 << 20]));
    Message err = Sink.of("error").poll(10, TimeUnit.SECONDS);
    assertThat(err).isNotNull();
    assertThat(err.error().what()).contains("files:keep.bin").contains("the disk of the file area files");
    assertThat(Sink.of("ok")).isEmpty();
    assertThat(Files.readString(area.resolve("keep.bin"))).isEqualTo("the old file");
    try (var listing = Files.list(area)) {
      assertThat(listing.map(f -> f.getFileName().toString()).toList()).containsExactly("keep.bin");
    }
  }

  @Test
  void aFileOfLinesAtTheLimitIsJoinedBackIntoItsText() throws Exception {
    StringBuilder text = new StringBuilder();
    for (int i = 1; i <= 1_000; i++) text.append("line ").append(i).append('\n');
    Files.writeString(area.resolve("a.log"), text);
    run(
        List.of(
            node("read", "file-read", Map.of("file", "files:a.log", "readAs", "lines", "limit", 1_000)),
            node("join", "join", Map.of("partPath", "payload.line"))),
        List.of(
            wire("start", "out", "read"),
            wire("read", "out", "join"),
            wire("join", "out", "sink-joined"),
            wire("read", "done", "sink-done"),
            wire("read", "error", "sink-error"),
            wire("join", "error", "sink-error")));
    Message done = await("done", Duration.ofSeconds(30));
    assertThat(done.payload().get("total").asLong()).isEqualTo(1_000);
    Message m = await("joined", Duration.ofSeconds(10));
    assertThat(m).isNotNull();
    assertThat(m.payload().asString() + "\n").isEqualTo(text.toString());
  }
}
