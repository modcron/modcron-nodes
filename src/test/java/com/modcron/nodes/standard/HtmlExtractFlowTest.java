// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.FileAreas;
import com.modcron.node.Message;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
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

/**
 * HTML Extract in a real engine: after HTTP Request (against a stand-in server on this machine),
 * after File Read, and with Split's marks followed by Join.
 */
class HtmlExtractFlowTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  @TempDir Path area;
  Engine engine;
  HttpServer server;

  @AfterEach
  void stop() {
    if (engine != null) engine.close();
    if (server != null) server.stop(0);
    FilePagesFlowTest.Sink.GOT.clear();
    FilePagesFlowTest.Start.HOST.set(null);
  }

  String standIn() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/shop/kettles",
        ex -> {
          byte[] b = HtmlExtractTest.fixture("product-list.html").replace("<base href=\"https://shop.example.net/kitchen/\">", "").getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "text/html; charset=utf-8");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.start();
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  void run(List<Node> nodes, List<com.modcron.engine.configuration.Connection> wires) throws Exception {
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(
                FilePagesFlowTest.Start.class,
                FilePagesFlowTest.Sink.class,
                HttpRequestNode.class,
                FileRead.class,
                HtmlExtract.class,
                Join.class)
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
    if (err != null && !key.equals("error")) throw new AssertionError("error output: " + err.error().what());
    return m;
  }

  static List<com.modcron.engine.configuration.Connection> chain(String... nodes) {
    List<com.modcron.engine.configuration.Connection> w = new ArrayList<>();
    String from = "start";
    for (String n : nodes) {
      w.add(FilePagesFlowTest.wire(from, "out", n));
      from = n;
    }
    w.add(FilePagesFlowTest.wire(from, "out", "sink-out"));
    for (String n : nodes) w.add(FilePagesFlowTest.wire(n, "error", "sink-error"));
    return w;
  }

  static final List<Map<String, Object>> PRODUCTS =
      List.of(
          Map.of("name", "sku", "selector", "li", "what", "attribute data-sku"),
          Map.of("name", "name", "selector", "a.name", "what", "text"),
          Map.of("name", "url", "selector", "a.name", "what", "attribute abs:href"));

  @Test
  void anHttpRequestThenHtmlExtractReadsThePageItFetched() throws Exception {
    String base = standIn();
    run(
        List.of(
            FilePagesFlowTest.node("get", "http-request", Map.of("method", "GET", "url", base + "/shop/kettles", "resultPath", "payload.page")),
            FilePagesFlowTest.node(
                "html",
                "html-extract",
                Map.of(
                    "property", "payload.page.body",
                    "baseUrl", base + "/shop/kettles",
                    "resultPath", "payload.found",
                    "extractions", List.of(
                        Map.of("name", "names", "selector", "a.name", "what", "text", "many", true),
                        Map.of("name", "urls", "selector", "a.name", "what", "attribute abs:href", "many", true))))),
        chain("get", "html"));
    Message m = await("out");
    assertThat(m).isNotNull();
    assertThat(m.payload().get("page").get("status").asInt()).isEqualTo(200);
    assertThat(m.payload().get("found").get("names").toString())
        .isEqualTo("[\"Classic kettle 1.7 L\",\"Travel kettle\",\"Smart kettle\",\"Glass kettle\"]");
    assertThat(m.payload().get("found").get("urls").get(0).asString()).isEqualTo(base + "/shop/kettle-100");
    assertThat(m.payload().get("found").get("urls").get(1).asString()).isEqualTo(base + "/kitchen/kettle-205");
  }

  @Test
  void aFileReadThenHtmlExtractNeedsOnlyTheRows() throws Exception {
    String html = "<html><head><meta http-equiv=\"Content-Type\" content=\"text/html; charset=windows-1252\"></head><body><h1>Café Zoë – menu</h1></body></html>";
    Files.write(area.resolve("menu.html"), html.getBytes(Charset.forName("windows-1252")));
    run(
        List.of(
            FilePagesFlowTest.node("read", "file-read", Map.of("file", "files:menu.html")),
            FilePagesFlowTest.node("html", "html-extract", Map.of("extractions", List.of(Map.of("name", "title", "selector", "h1"))))),
        chain("read", "html"));
    Message m = await("out");
    assertThat(m).isNotNull();
    assertThat(m.payload().toString()).isEqualTo("{\"title\":\"Café Zoë – menu\"}");
    assertThat(m.attachments()).isEmpty();
  }

  @Test
  void splitPartsReachJoinAndAreJoinedInPageOrder() throws Exception {
    Files.writeString(area.resolve("p.html"), HtmlExtractTest.fixture("product-list.html"));
    run(
        List.of(
            FilePagesFlowTest.node("read", "file-read", Map.of("file", "files:p.html")),
            FilePagesFlowTest.node("html", "html-extract", Map.of("splitOn", "li.product", "extractions", PRODUCTS)),
            FilePagesFlowTest.node("join", "join", Map.of("mode", "split"))),
        chain("read", "html", "join"));
    Message m = await("out");
    assertThat(m).isNotNull();
    assertThat(m.payload().isArray()).isTrue();
    assertThat(m.payload()).hasSize(4);
    assertThat(m.payload().get(0).get("sku").asString()).isEqualTo("K-100");
    assertThat(m.payload().get(3).get("sku").asString()).isEqualTo("K-410");
    assertThat(m.payload().get(2).get("url").asString()).isEqualTo("https://shop.example.net/kitchen/kettle-310");
  }

  @Test
  void aRequiredMissLeavesByTheErrorOutputNamingTheSelector() throws Exception {
    Files.writeString(area.resolve("p.html"), HtmlExtractTest.fixture("news-article.html"));
    run(
        List.of(
            FilePagesFlowTest.node("read", "file-read", Map.of("file", "files:p.html")),
            FilePagesFlowTest.node(
                "html",
                "html-extract",
                Map.of("extractions", List.of(Map.of("name", "price", "selector", "span.price", "what", "text", "required", true))))),
        chain("read", "html"));
    Message err = FilePagesFlowTest.Sink.of("error").poll(15, TimeUnit.SECONDS);
    assertThat(err).isNotNull();
    assertThat(err.error().what())
        .isEqualTo("The selector 'span.price' of the required extraction 'price' matched nothing in the attachment p.html.");
  }
}
