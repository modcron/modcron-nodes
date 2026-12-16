// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.NoConfig;
import com.modcron.node.TriggerHost;
import com.modcron.testing.NodeHarness;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Run in a JVM of its own with a small heap by {@link FileWatchKeptSmallHeapTest}, the engine on
 * the server's shares for that heap: File Watch stops with more changes waiting than it keeps
 * (10,050, long names). It says on its lines what the kept value is counted at against the
 * context share ({@code kept bytes N of share M}), whether another node may still write context
 * afterwards ({@code other set: ok} or {@code other set: refused …}), and what the start after
 * offers ({@code offered N}).
 */
public final class FileWatchKeptSmallHeapMain {
  private FileWatchKeptSmallHeapMain() {}

  public static void main(String[] args) throws Exception {
    Path area = Files.createTempDirectory("watch-kept");
    Files.createDirectories(area.resolve("in"));
    try (NodeHarness h =
        NodeHarness.of(FileWatch.class)
            .fileArea("files", area)
            .config(FileWatchTest.config())
            .serverMemory()
            .nodeTypes(FileWatchUpgradeTest.Filler.class)
            .start()) {
      for (int i = 0; ; i++) {
        Files.writeString(area.resolve("in/ready-" + i + ".txt"), "x");
        if (FileWatchTest.poll(h, Duration.ofMillis(300)) != null) break;
        if (i > 100) throw new IllegalStateException("the watch did not open");
      }
      while (FileWatchTest.poll(h, Duration.ofMillis(800)) != null) {}
      FileWatchUpgradeTest.backUp(h);
      String longName = "n".repeat(180);
      for (int i = 0; i < 10_050; i++)
        Files.writeString(area.resolve("in/" + longName + "-" + (100_000 + i) + ".txt"), "c");
      long end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
      while (h.log().stream().noneMatch(l -> l.contains("dropped")) && System.nanoTime() < end) {
        h.advance(Duration.ofMillis(200));
        Thread.sleep(20);
      }
      h.perform("disable"); // the stop keeps what waits
      Long kept = h.engine().operate().contextBytes(Context.Level.NODE, NodeHarness.NODE_ID)
          .get(FileWatch.WAITING_KEY);
      var share = h.engine().monitor().context();
      System.out.println(
          "kept bytes " + kept + " of share " + share.capacity() + " (used " + share.used() + ")");
      TriggerHost<NoConfig> other = FileWatchUpgradeTest.Filler.HOST.get();
      try {
        // half the share: the rest of the server's context keeps most of its room
        other
            .context(Context.Level.NODE)
            .set("probe", other.json().stringNode("p".repeat((int) (share.capacity() / 2))));
        System.out.println("other set: ok");
      } catch (ContextFull e) {
        System.out.println("other set: refused " + e.getMessage());
      }
      for (String l : h.log()) if (l.contains("not kept") || l.contains("they are kept")) System.out.println("log: " + l);
      h.perform("enable");
      Thread.sleep(500);
      for (String l : h.log())
        if (l.contains("kept from before")) System.out.println("log: " + l);
    }
    System.exit(0);
  }
}
