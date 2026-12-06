// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.FileAreas;
import com.modcron.node.Message;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

/** File Read → XML and File Read → YAML as they come, and a value written to a file, in a real engine. */
class XmlYamlFlowTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  @TempDir Path area;
  Engine engine;

  @AfterEach
  void stop() {
    if (engine != null) engine.close();
    FilePagesFlowTest.Sink.GOT.clear();
    FilePagesFlowTest.Start.HOST.set(null);
  }

  void run(List<Node> nodes, List<com.modcron.engine.configuration.Connection> wires) throws Exception {
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(
                FilePagesFlowTest.Start.class,
                FilePagesFlowTest.Sink.class,
                FileRead.class,
                FileWrite.class,
                Change.class,
                Xml.class,
                Yaml.class)
            .fileAreas(new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0))
            .build();
    engine.start();
    List<Node> all = new ArrayList<>(nodes);
    all.add(FilePagesFlowTest.node("start", "pages-test-start", Map.of()));
    for (String k : List.of("out", "error"))
      all.add(FilePagesFlowTest.node("sink-" + k, "pages-test-sink", Map.of("key", k)));
    engine.configure().putFlow(new Flow("f", "default", "f", "", all, wires, List.of()));
    var problems = engine.configure().check().problems();
    assertThat(problems.stream().filter(p -> p.severity().name().equals("ERROR")).toList()).isEmpty();
    engine.configure().deploy("test");
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (FilePagesFlowTest.Start.HOST.get() == null && System.nanoTime() < end) Thread.sleep(10);
    var host = FilePagesFlowTest.Start.HOST.get();
    host.emit("out", host.newMessage(JSON.readTree("{}")));
  }

  static Message await(String key) throws InterruptedException {
    Message m = FilePagesFlowTest.Sink.of(key).poll(Duration.ofSeconds(15).toMillis(), TimeUnit.MILLISECONDS);
    Message err = FilePagesFlowTest.Sink.of("error").poll();
    if (err != null) throw new AssertionError("error output: " + err.error().what());
    return m;
  }

  @Test
  void aFileReadThenXmlNeedsOnlyDirectionParse() throws Exception {
    Files.writeString(area.resolve("orders.xml"), "<?xml version=\"1.0\"?>\n<orders><order id=\"1\"><sku>A</sku></order><order id=\"2\"><sku>B</sku></order></orders>\n");
    run(
        List.of(
            FilePagesFlowTest.node("read", "file-read", Map.of("file", "files:orders.xml")),
            FilePagesFlowTest.node("xml", "xml", Map.of("direction", "parse"))),
        List.of(
            FilePagesFlowTest.wire("start", "out", "read"),
            FilePagesFlowTest.wire("read", "out", "xml"),
            FilePagesFlowTest.wire("xml", "out", "sink-out"),
            FilePagesFlowTest.wire("xml", "error", "sink-error")));
    Message m = await("out");
    assertThat(m).isNotNull();
    assertThat(m.payload().toString())
        .isEqualTo("{\"orders\":{\"order\":[{\"@id\":\"1\",\"sku\":\"A\"},{\"@id\":\"2\",\"sku\":\"B\"}]}}");
    assertThat(m.attachments()).isEmpty();
  }

  @Test
  void aFileReadThenYamlNeedsOnlyDirectionParse() throws Exception {
    Files.writeString(area.resolve("conf.yaml"), "server:\n  port: 8080\n  hosts: [a, b]\n");
    run(
        List.of(
            FilePagesFlowTest.node("read", "file-read", Map.of("file", "files:conf.yaml")),
            FilePagesFlowTest.node("yaml", "yaml", Map.of("direction", "parse"))),
        List.of(
            FilePagesFlowTest.wire("start", "out", "read"),
            FilePagesFlowTest.wire("read", "out", "yaml"),
            FilePagesFlowTest.wire("yaml", "out", "sink-out"),
            FilePagesFlowTest.wire("yaml", "error", "sink-error")));
    Message m = await("out");
    assertThat(m.payload().toString()).isEqualTo("{\"server\":{\"port\":8080,\"hosts\":[\"a\",\"b\"]}}");
  }

  @Test
  void aDocumentWithADoctypeInAFileLeavesByTheErrorOutput() throws Exception {
    Files.writeString(area.resolve("d.xml"), "<!DOCTYPE a><a/>");
    run(
        List.of(
            FilePagesFlowTest.node("read", "file-read", Map.of("file", "files:d.xml")),
            FilePagesFlowTest.node("xml", "xml", Map.of("direction", "parse"))),
        List.of(
            FilePagesFlowTest.wire("start", "out", "read"),
            FilePagesFlowTest.wire("read", "out", "xml"),
            FilePagesFlowTest.wire("xml", "out", "sink-out"),
            FilePagesFlowTest.wire("xml", "error", "sink-error")));
    Message err = FilePagesFlowTest.Sink.of("error").poll(15, TimeUnit.SECONDS);
    assertThat(err).isNotNull();
    assertThat(err.error().what()).contains("The XML in the attachment d.xml has a DOCTYPE");
  }

  @Test
  void aValueBuiltAsYamlIsWrittenByFileWrite() throws Exception {
    run(
        List.of(
            FilePagesFlowTest.node("change", "change", Map.of("set", List.of(Map.of("path", "payload.name", "value", "Ada")))),
            FilePagesFlowTest.node("yaml", "yaml", Map.of("direction", "build", "outputTo", "attachment", "attachmentName", "out.yaml")),
            FilePagesFlowTest.node("write", "file-write", Map.of("file", "files:out.yaml"))),
        List.of(
            FilePagesFlowTest.wire("start", "out", "change"),
            FilePagesFlowTest.wire("change", "out", "yaml"),
            FilePagesFlowTest.wire("yaml", "out", "write"),
            FilePagesFlowTest.wire("write", "out", "sink-out"),
            FilePagesFlowTest.wire("yaml", "error", "sink-error"),
            FilePagesFlowTest.wire("write", "error", "sink-error")));
    assertThat(await("out")).isNotNull();
    assertThat(Files.readString(area.resolve("out.yaml"))).isEqualTo("name: Ada\n");
  }
}
