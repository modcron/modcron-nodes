// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Connections;
import java.io.InputStream;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Run in a JVM of its own with a small heap by {@link HttpStreamInSmallHeapTest}: the proxy flow on
 * a real engine with the smallest server's shares, against our own upstream. Says what happened on
 * one line per request: {@code answered <status> <bytes> <same|different>}, {@code refused <status>
 * <words>}, {@code failed <why>} or {@code out of memory}. Modes: {@code two-2g} (two 2 GiB answers
 * at once, compared byte for byte by SHA-256) and {@code crowd} (40 slow answers at once, more than
 * the default limits hold: each is answered or refused in words), and {@code two-upload} (two 2 GiB
 * uploads at once with Body as stream into File Write, each file compared by SHA-256).
 */
public final class HttpStreamInSmallHeapMain {
  private HttpStreamInSmallHeapMain() {}

  /** The connections share a 128 MB server gives itself (9% of what is left after its base). */
  static final long CONNECTIONS_AT_128M = 7_079_622L;

  static final long TWO_GIB = 2L << 30;
  static final int CROWD = 40;

  public static void main(String[] args) throws Exception {
    String mode = args[0];
    java.nio.file.Path area = java.nio.file.Files.createTempDirectory("stream-in-uploads");
    try (StreamInRig rig =
        new StreamInRig(
            new Connections(CONNECTIONS_AT_128M, Connections.DEFAULT_THREADS),
            b ->
                b.workBytes(16L << 20, 16L << 20)
                    .contextBytes(4L << 20)
                    .inboxBytes(35_441_868L)
                    .fileAreas(
                        new com.modcron.engine.spi.FileAreas(
                            List.of(new com.modcron.engine.spi.FileAreas.Area("files", area, java.util.Set.of())),
                            p -> 0)))) {
      if (mode.equals("two-proxied-upload")) {
        proxiedUploads(rig);
        return;
      }
      if (mode.equals("two-upload")) {
        uploads(rig, area);
        return;
      }
      rig.proxy(Map.of()).deploy();
      int n = mode.equals("crowd") ? CROWD : 2;
      String path = mode.equals("crowd") ? "/slow" : "/bytes?n=" + TWO_GIB;
      List<String> said = java.util.Collections.synchronizedList(new ArrayList<>());
      Thread[] threads = new Thread[n];
      for (int i = 0; i < n; i++) {
        threads[i] = Thread.ofPlatform().start(() -> said.add(one(rig, path)));
      }
      for (Thread t : threads) t.join();
      said.forEach(System.out::println);
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    } finally {
      try (var files = java.nio.file.Files.list(area)) {
        for (var f : files.toList()) java.nio.file.Files.deleteIfExists(f);
      }
      java.nio.file.Files.deleteIfExists(area);
    }
    System.exit(0);
  }

  /** Two 2 GiB uploads at once to File Write: each line says the answer and whether the file is the same. */
  static void uploads(StreamInRig rig, java.nio.file.Path area) throws Exception {
    rig.upload(Map.of("maxBodyMib", 4096)).deploy();
    String sha = StreamInRig.randomSha(TWO_GIB);
    List<String> said = java.util.Collections.synchronizedList(new ArrayList<>());
    Thread[] threads = new Thread[2];
    for (int i = 0; i < 2; i++) {
      String name = "up-" + i + ".bin";
      threads[i] =
          Thread.ofPlatform()
              .start(
                  () -> {
                    try {
                      String[] r = rig.post(TWO_GIB, name);
                      if (!r[0].equals("201")) {
                        said.add("refused " + r[0] + " " + r[1]);
                        return;
                      }
                      String[] got = StreamInRig.readAll(java.nio.file.Files.newInputStream(area.resolve(name)));
                      said.add("answered 201 " + got[0] + " " + (got[1].equals(sha) ? "same" : "different"));
                    } catch (OutOfMemoryError e) {
                      said.add("out of memory");
                    } catch (Exception e) {
                      said.add("failed " + e);
                    }
                  });
    }
    for (Thread t : threads) t.join();
    said.forEach(System.out::println);
  }

  /**
   * Two 2 GiB uploads at once through HTTP Stream In → HTTP Request (body from the stream, answer as
   * a stream) → our upstream → the stream reply; the upstream says what it received: each line says the answer and whether it is the same.
   */
  static void proxiedUploads(StreamInRig rig) throws Exception {
    rig.proxiedUpload("/sink", Map.of(), true).deploy();
    String sha = StreamInRig.randomSha(TWO_GIB);
    String expected = "{\"bytes\":" + TWO_GIB + ",\"sha\":\"" + sha + "\"}";
    List<String> said = java.util.Collections.synchronizedList(new ArrayList<>());
    Thread[] threads = new Thread[2];
    for (int i = 0; i < 2; i++) {
      threads[i] =
          Thread.ofPlatform()
              .start(
                  () -> {
                    try {
                      String[] r = rig.post(TWO_GIB);
                      said.add(
                          r[0].equals("200")
                              ? "answered 200 " + TWO_GIB + " " + (r[1].equals(expected) ? "same" : "different " + r[1])
                              : "refused " + r[0] + " " + r[1]);
                    } catch (OutOfMemoryError e) {
                      said.add("out of memory");
                    } catch (Exception e) {
                      said.add("failed " + e);
                    }
                  });
    }
    for (Thread t : threads) t.join();
    said.forEach(System.out::println);
  }

  static String one(StreamInRig rig, String path) {
    try {
      HttpResponse<InputStream> r = rig.get(path);
      if (r.statusCode() != 200) {
        String words;
        try (InputStream in = r.body()) {
          words = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        return "refused " + r.statusCode() + " " + words;
      }
      String[] got = StreamInRig.readAll(r.body());
      String expected = path.startsWith("/bytes") ? rig.sentSha.get(TWO_GIB) : null;
      boolean same = expected == null || expected.equals(got[1]);
      return "answered 200 " + got[0] + " " + (same ? "same" : "different");
    } catch (OutOfMemoryError e) {
      return "out of memory";
    } catch (Exception e) {
      return "failed " + e;
    }
  }
}
