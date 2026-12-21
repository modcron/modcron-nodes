// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Connections;
import com.modcron.engine.spi.FileAreas;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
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

/**
 * HTTP Stream In with Body as: stream, on a real engine and a socket of this machine: an upload to
 * File Write arrives whole, the message on 'out' has no body, and a body past the largest body is
 * answered 413 in words, declared or counted; an upload longer than the wait is not cut (the wait
 * counts from the body's end); no room for the stream is 503 in words.
 */
class HttpStreamInBodyFlowTest {
  @TempDir Path area;
  StreamInRig rig;

  @AfterEach
  void stop() throws Exception {
    if (rig != null) rig.close();
  }

  StreamInRig rig(Connections connections) throws Exception {
    return rig =
        new StreamInRig(
            connections,
            b -> b.fileAreas(new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0)));
  }

  @Test
  void anUploadReachesFileWriteWholeAndTheMessageHasNoBody() throws Exception {
    rig(null).upload(Map.of()).deploy();
    awaitRoute("/up");
    long n = 24L << 20;
    String[] r = rig.post(n);
    assertThat(r[0]).isEqualTo("201");
    assertThat(r[1]).isEqualTo(Long.toString(n));
    Path file = area.resolve("up.bin");
    assertThat(StreamInRig.readAll(Files.newInputStream(file))[1]).isEqualTo(StreamInRig.randomSha(n));
    var got = FilePagesFlowTest.Sink.of("got").poll(10, TimeUnit.SECONDS);
    assertThat(got).isNotNull();
    assertThat(got.payload().has("body")).isFalse();
    assertThat(got.payload().path("method").asString()).isEqualTo("POST");
  }

  @Test
  void anUploadLongerThanTheWaitIsNotCutTheWaitCountsFromItsEnd() throws Exception {
    rig(null).upload(Map.of("waitSeconds", 1)).deploy();
    long n = 3L << 20;
    long t0 = System.nanoTime();
    // 3 MiB sent over about 3 s, far past the wait of 1 s
    var slow =
        java.net.http.HttpRequest.BodyPublishers.fromPublisher(
            java.net.http.HttpRequest.BodyPublishers.ofInputStream(
                () ->
                    new java.io.FilterInputStream(StreamInRig.randomBytes(n)) {
                      @Override
                      public int read(byte[] b, int off, int len) throws java.io.IOException {
                        try {
                          Thread.sleep(60);
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                        }
                        return super.read(b, off, Math.min(len, 64 * 1024));
                      }
                    }),
            n);
    var r =
        rig.client.send(
            java.net.http.HttpRequest.newBuilder(java.net.URI.create(rig.listener.base() + "/up"))
                .POST(slow)
                .header("x-name", "up.bin")
                .build(),
            java.net.http.HttpResponse.BodyHandlers.ofString());
    assertThat((System.nanoTime() - t0) / 1_000_000).isGreaterThan(2_000);
    assertThat(r.statusCode()).isEqualTo(201);
    assertThat(r.body()).isEqualTo(Long.toString(n));
  }

  @Test
  void aBodyDeclaredPastTheLargestBodyIs413AtOnceAndNothingGoesIn() throws Exception {
    rig(null).upload(Map.of("maxBodyMib", 1)).deploy();
    awaitRoute("/up");
    String[] r = rig.post(2L << 20);
    assertThat(r[0]).isEqualTo("413");
    assertThat(r[1]).isEqualTo("The request body is larger than the limit of 1 MB.");
    assertThat(FilePagesFlowTest.Sink.of("got").poll(500, TimeUnit.MILLISECONDS)).isNull();
    assertThat(area.resolve("up.bin")).doesNotExist();
  }

  @Test
  void aBodyRunningPastTheLargestBodyIs413InWordsAndLeavesNoFile() throws Exception {
    rig(null).upload(Map.of("maxBodyMib", 1)).deploy();
    awaitRoute("/up");
    // no Content-Length: the body runs until the sender shuts its side, and is counted as it comes
    try (Socket s = new Socket("127.0.0.1", rig.listener.port())) {
      OutputStream out = s.getOutputStream();
      out.write(
          "POST /up HTTP/1.1\r\nHost: x\r\nx-name: up.bin\r\nContent-Type: application/octet-stream\r\n\r\n"
              .getBytes(StandardCharsets.ISO_8859_1));
      byte[] chunk = new byte[64 * 1024];
      try {
        for (int i = 0; i < 32; i++) out.write(chunk); // 2 MiB
        s.shutdownOutput();
      } catch (java.io.IOException e) {
        // the answer may come, and the connection close, before all is sent
      }
      InputStream in = s.getInputStream();
      String answer = new String(in.readAllBytes(), StandardCharsets.ISO_8859_1);
      assertThat(answer).startsWith("HTTP/1.1 413").endsWith("The request body is larger than the limit of 1 MB.");
    }
    assertThat(area.resolve("up.bin")).doesNotExist();
  }

  @Test
  void noRoomForTheBodyStreamIs503InOurOwnWordsAndNothingGoesIn() throws Exception {
    rig(new Connections(200L * 1024, Connections.DEFAULT_THREADS)).upload(Map.of()).deploy();
    awaitRoute("/up");
    String[] r = rig.post(1L << 20);
    assertThat(r[0]).isEqualTo("503");
    assertThat(r[1]).isEqualTo("The server has no room for this request now; try again later.").doesNotContain(Connections.SETTING, "MiB", "KiB");
    assertThat(FilePagesFlowTest.Sink.of("got").poll(500, TimeUnit.MILLISECONDS)).isNull();
  }

  void awaitRoute(String path) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!rig.listener.hasRoute(path) && System.nanoTime() < end) Thread.sleep(10);
  }
}
