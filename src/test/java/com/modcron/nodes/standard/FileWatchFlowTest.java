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

  @AfterEach
  void stop() {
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
            node("watch", "file-watch", Map.of("folder", "files:in", "settleSeconds", 0.3)),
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
    Thread.sleep(500); // the watch is open
  }

  /**
   * File Read has no default File, and the draft check refuses a File that does not begin with an
   * area name, so {{payload.file}} alone is refused; the area written out and {{payload.path}} work.
   */
  @Test
  void fileReadWithItsFileAsTheAreaAndThePathReadsTheChangesFile() throws Exception {
    run(Map.of("file", "files:{{payload.path}}"));
    Files.writeString(area.resolve("in/orders.csv"), "a,b\n1,2\n");
    Message m = Sink.of("read").poll(10, TimeUnit.SECONDS);
    assertThat(m).as("File Read's message; error: " + Sink.of("error")).isNotNull();
    assertThat(m.payload().get("path").asString()).isEqualTo("in/orders.csv");
    var a = m.attachments().get("orders.csv");
    assertThat(new String(a.copyBytes(), StandardCharsets.UTF_8)).isEqualTo("a,b\n1,2\n");
    assertThat(Sink.of("error")).isEmpty();
  }
}
