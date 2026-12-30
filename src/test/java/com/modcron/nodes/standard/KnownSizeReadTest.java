// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** File Read and HTTP Request read what says its size into one array. */
class KnownSizeReadTest {
  private static final byte[] DATA = "x".repeat(100_000).getBytes();

  @TempDir Path area;
  private HttpServer server;
  private String url;

  @BeforeEach
  void serve() throws Exception {
    Files.write(area.resolve("in.txt"), DATA);
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/a",
        x -> {
          x.getRequestBody().readAllBytes();
          x.getResponseHeaders().set("Content-Type", "text/plain");
          x.sendResponseHeaders(200, DATA.length);
          try (var out = x.getResponseBody()) {
            out.write(DATA);
          }
        });
    server.start();
    url = "http://127.0.0.1:" + server.getAddress().getPort() + "/a";
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  @Test
  void fileReadFillsOneArray() throws Exception {
    long before = Bytes.IN_ONE.sum();
    try (var h =
        NodeHarness.of(FileRead.class)
            .fileArea("files", area)
            .config(Map.of("file", "files:in.txt"))
            .start()) {
      h.send("{}");
      h.next("out");
    }
    assertThat(Bytes.IN_ONE.sum() - before).isEqualTo(1);
  }

  @Test
  void httpRequestFillsOneArray() throws Exception {
    long before = Bytes.IN_ONE.sum();
    try (var h =
        NodeHarness.of(HttpRequestNode.class).config(Map.of("method", "GET", "url", url)).start()) {
      h.send("{}");
      h.next("out");
    }
    assertThat(Bytes.IN_ONE.sum() - before).isEqualTo(1);
  }

  /** File Read's stream is read piece by piece, so the one read counted is the answer's. */
  @Test
  void httpRequestWithAStreamedBodyFillsOneArray() throws Exception {
    long before = Bytes.IN_ONE.sum();
    StreamFlows f =
        new StreamFlows(area, b -> b.nodeTypes(HttpRequestNode.class))
            .node("read", "file-read", Map.of("file", "files:in.txt", "readAs", "stream"))
            .node("call", "http-request", Map.of("method", "POST", "url", url))
            .sink("out")
            .sink("error")
            .wire("start", "out", "read")
            .pipe("read", "stream", "call", "body")
            .wire("call", "out", "out")
            .wire("call", "error", "error")
            .wire("read", "error", "error");
    try {
      f.deploy();
      f.fire(Map.of());
      StreamFlows.await("out", Duration.ofSeconds(20));
    } finally {
      f.close();
    }
    assertThat(Bytes.IN_ONE.sum() - before).isEqualTo(1);
  }
}
