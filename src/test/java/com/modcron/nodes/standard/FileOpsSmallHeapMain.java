// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.testing.NodeHarness;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/** Run by {@link FileOpsSmallHeapTest} in a JVM of 128 MB. */
public final class FileOpsSmallHeapMain {
  private FileOpsSmallHeapMain() {}

  public static void main(String[] args) throws Exception {
    Path area = Path.of(args[0]);
    long bytes = Long.parseLong(args[1]);
    try (var f = new RandomAccessFile(area.resolve("big.bin").toFile(), "rw")) {
      f.setLength(bytes);
      f.seek(bytes - 1);
      f.write(7);
    }
    var one = harness(area, "copy", "files:big.bin", "files:one.bin", "fail");
    var two = harness(area, "copy", "files:big.bin", "files:two.bin", "fail");
    try (one;
        two) {
      Thread a = new Thread(() -> one.send("{}"));
      Thread b = new Thread(() -> two.send("{}"));
      a.start();
      b.start();
      a.join();
      b.join();
      int copied = 0;
      for (var h : new NodeHarness[] {one, two}) {
        var m = h.poll("out", java.time.Duration.ofMinutes(5));
        if (m != null) copied++;
        else System.out.println("refused: " + h.nextError().error().what());
      }
      System.out.println("copied " + copied);
    }
    // a move onto a taken name keeps both: the new one is numbered
    var move = harness(area, "move", "files:two.bin", "files:one.bin", "number");
    try (move) {
      move.send("{}");
      var m = move.poll("out", java.time.Duration.ofMinutes(5));
      System.out.println(m != null ? "numbered 1" : "refused: " + move.nextError().error().what());
    }
    // a copy that replaces a taken name: the big file goes over the old one, whole
    Files.writeString(area.resolve("old.bin"), "old");
    var replace = harness(area, "copy", "files:big.bin", "files:old.bin", "replace");
    try (replace) {
      replace.send("{}");
      var m = replace.poll("out", java.time.Duration.ofMinutes(5));
      System.out.println(m != null ? "replaced" : "refused: " + replace.nextError().error().what());
    }
    boolean ok =
        Files.size(area.resolve("old.bin")) == bytes
            && Files.list(area).noneMatch(f -> f.getFileName().toString().startsWith(".")) // nothing left beside it
            && Files.size(area.resolve("one.bin")) == bytes
            && Files.size(area.resolve("one (1).bin")) == bytes
            && Files.size(area.resolve("big.bin")) == bytes
            && !Files.exists(area.resolve("two.bin"));
    System.out.println(ok ? "sizes ok" : "sizes WRONG");
    System.exit(ok ? 0 : 1);
  }

  private static NodeHarness harness(Path area, String op, String file, String to, String ifExists) {
    return NodeHarness.of(FileOps.class)
        .smallestServer()
        .fileArea("files", area)
        .config(Map.of("operation", op, "file", file, "to", to, "ifExists", ifExists))
        .start();
  }
}
