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
 * the default limits hold: each is answered or refused in words).
 */
public final class HttpStreamInSmallHeapMain {
  private HttpStreamInSmallHeapMain() {}

  /** The connections share a 128 MB server gives itself (9% of what is left after its base). */
  static final long CONNECTIONS_AT_128M = 7_079_622L;

  static final long TWO_GIB = 2L << 30;
  static final int CROWD = 40;

  public static void main(String[] args) throws Exception {
    String mode = args[0];
    try (StreamInRig rig =
        new StreamInRig(
            new Connections(CONNECTIONS_AT_128M, Connections.DEFAULT_THREADS),
            b ->
                b.workBytes(16L << 20, 16L << 20)
                    .contextBytes(4L << 20)
                    .inboxBytes(35_441_868L))) {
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
    }
    System.exit(0);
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
