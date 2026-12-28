// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.testing.NodeHarness;
import com.modcron.testing.ServerJvm;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Run in a JVM of its own by {@link AttachmentsSmallHeapTest}, on the shares a server with that
 * heap has: {@code <mode> <MiB> <n>}, {@code n} Attachments nodes given an attachment of that size
 * at once. It prints the working memory share ({@code share: …}), then for each message what
 * came of it, {@code result: …} or {@code refused: <words>}.
 */
public final class AttachmentsSmallHeapMain {
  private AttachmentsSmallHeapMain() {}

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    ForkedWait.shorten();
    int size = (int) (Double.parseDouble(args[1]) * Sizes.MIB);
    int n = Integer.parseInt(args[2]);
    Map<String, Object> config =
        switch (args[0]) {
          // another content type is a copy as another name is, and leaves the name the answer looks for
          case "rename" -> Map.of("operation", "rename", "contentType", "a/b");
          default ->
              Map.of(
                  "operation", "to-payload", "into", "payload.text", "as", args[0].split("-")[0]);
        };
    byte[] data =
        switch (args[0]) {
          case "text" -> TransformSmallHeapMain.lineBytes(size, false);
          case "json" -> utf8(TransformSmallHeapMain.json(size));
          case "json-nested" -> utf8(TransformSmallHeapMain.list(size, "[[1]]"));
          case "json-text" -> utf8('"' + "\u20ac".repeat(size / 3 - 1) + '"');
          default -> TransformSmallHeapMain.random(size);
        };
    try {
      many(config, data, n);
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static void many(Map<String, Object> config, byte[] data, int n) throws Exception {
    // one server's nodes: each sees the working memory the other holds
    NodeHarness.Builder first = NodeHarness.of(Attachments.class).config(config).serverMemory();
    for (int i = 1; i < n; i++) first.beside(NodeHarness.of(Attachments.class).config(config).serverMemory());
    try (NodeHarness server = first.start()) {
      System.out.println("share: " + server.engine().monitor().work());
      Thread[] threads = new Thread[n];
      for (int i = 0; i < n; i++) {
        NodeHarness h = i == 0 ? server : server.beside(i - 1);
        threads[i] =
            Thread.ofPlatform()
                .start(
                    () -> {
                      String said =
                          TransformSmallHeapMain.answer(
                              h,
                              x ->
                                  x.send(
                                      x.message("{}")
                                          .withAttachment("in.bin", "application/octet-stream", data)));
                      System.out.println(said);
                    });
      }
      for (Thread t : threads) t.join();
    }
  }
}
