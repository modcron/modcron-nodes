// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The Compress node on streams, in a real engine: File Read (stream) → Compress → File Write. */
class CompressStreamTest {
  @TempDir Path area;
  StreamFlows f;

  @AfterEach
  void stop() {
    if (f != null) f.close();
  }

  /** File Read (stream) of {@code from} → each Compress in turn → File Write of {@code to}. */
  StreamFlows flow(String from, String to, List<Map<String, Object>> compresses) {
    f = new StreamFlows(area, b -> b.nodeTypes(Compress.class)).sink("out").sink("ended").sink("error");
    f.node("read", "file-read", Map.of("file", "files:" + from, "readAs", "stream"))
        .node("write", "file-write", Map.of("file", "files:" + to))
        .wire("start", "out", "read")
        .wire("read", "error", "error")
        .wire("write", "out", "out")
        .wire("write", "error", "error");
    String before = "read";
    for (int i = 0; i < compresses.size(); i++) {
      String id = "c" + i;
      f.node(id, "compress", compresses.get(i))
          .pipe(before, "stream", id, "in")
          .wire(id, "error", "error")
          .wire(id, "ended", "ended");
      before = id;
    }
    f.pipe(before, "stream", "write", "stream");
    return f;
  }

  static byte[] random(int n) {
    byte[] b = new byte[n];
    new Random(11).nextBytes(b);
    return b;
  }

  @Test
  void aStreamCompressedThenDecompressedIsTheSameBytes() throws Exception {
    byte[] data = ZipArchives.plain(5 * Sizes.MIB + 123);
    Files.write(area.resolve("in.bin"), data);
    flow("in.bin", "back.bin", List.of(Map.of(), Map.of("operation", "decompress"))).deploy();
    f.fire(Map.of());
    StreamFlows.await("out", Duration.ofSeconds(60));
    assertThat(Files.readAllBytes(area.resolve("back.bin"))).isEqualTo(data);
    StreamFlows.awaitCount("ended", 2, Duration.ofSeconds(10));
    assertThat(StreamFlows.all("ended")).allSatisfy(m -> assertThat(m.payload().get("status").asString()).isEqualTo("ended"));
    assertThat(StreamFlows.all("error")).isEmpty();
  }

  @Test
  void aCompressedStreamIsGzipThatTheJdkReads() throws Exception {
    byte[] data = random(300_000);
    Files.write(area.resolve("in.bin"), data);
    flow("in.bin", "in.bin.gz", List.of(Map.of("level", 9))).deploy();
    f.fire(Map.of());
    StreamFlows.await("out", Duration.ofSeconds(30));
    assertThat(CompressTest.gunzip(Files.readAllBytes(area.resolve("in.bin.gz")))).isEqualTo(data);
  }

  @Test
  void aGzipStreamCutShortFailsTheStreamInWordsAndLeavesNoFile() throws Exception {
    byte[] gz = CompressTest.gzip(random(400_000));
    Files.write(area.resolve("cut.gz"), java.util.Arrays.copyOf(gz, gz.length - 100));
    flow("cut.gz", "cut.bin", List.of(Map.of("operation", "decompress"))).deploy();
    f.fire(Map.of());
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what()).isEqualTo("The gzip data in the stream ends too soon: it was cut short.");
    Message ended = StreamFlows.await("ended", Duration.ofSeconds(10));
    assertThat(ended.payload().get("status").asString()).isEqualTo("failed");
    Thread.sleep(200);
    assertThat(area.resolve("cut.bin")).doesNotExist();
    assertThat(StreamFlows.all("out")).isEmpty();
  }

  @Test
  void aStreamThatIsNotGzipFailsInWords() throws Exception {
    Files.writeString(area.resolve("plain.txt"), "not gzip at all\n");
    flow("plain.txt", "x.bin", List.of(Map.of("operation", "decompress"))).deploy();
    f.fire(Map.of());
    assertThat(StreamFlows.await("error", Duration.ofSeconds(30)).error().what())
        .isEqualTo("The data in the stream is not gzip: it does not start as gzip does.");
    assertThat(area.resolve("x.bin")).doesNotExist();
  }

  @Test
  void aStreamThatDecompressesToMoreThan1000TimesFailsInWords() throws Exception {
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    try (GZIPOutputStream z = new GZIPOutputStream(b) {
          {
            def.setLevel(9);
          }
        }) {
      z.write(new byte[200 * (int) Sizes.MIB]);
    }
    Files.write(area.resolve("zeros.gz"), b.toByteArray());
    flow("zeros.gz", "zeros.bin", List.of(Map.of("operation", "decompress"))).deploy();
    f.fire(Map.of());
    assertThat(StreamFlows.await("error", Duration.ofSeconds(60)).error().what())
        .isEqualTo(
            "The gzip data in the stream decompresses to more than 1,000 times its compressed size,"
                + " which no real data does: it was refused, and nothing more was decompressed.");
    assertThat(area.resolve("zeros.bin")).doesNotExist();
  }
}
