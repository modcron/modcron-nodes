// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.FileAreas;
import com.modcron.node.NoConfig;
import com.modcron.node.TriggerHost;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run in a JVM of its own with a small heap by {@link FileWatchSmallHeapTest}: File Watch at its
 * default bound of waiting changes, in a real engine whose flow is backed up, with more new files
 * (long names) than may wait. It says on its lines how many changes the flow took once there was
 * room ({@code taken N}) and whether the node's alarm said changes were dropped ({@code said
 * dropped: true}).
 */
public final class FileWatchSmallHeapMain {
  private FileWatchSmallHeapMain() {}

  static final int MORE = 50;

  public static void main(String[] args) throws Exception {
    JsonMapper json = JsonMapper.builder().build();
    Path area = Files.createTempDirectory("watch-small-heap");
    Files.createDirectories(area.resolve("in"));
    AtomicLong used = new AtomicLong(10);
    Engine e =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(FileWatch.class, FileWatchBusyTest.Gate.class, FileWatchBusyTest.Filler.class)
            .fileAreas(new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0))
            .memoryHighWater(0.8)
            .memoryGauge(used::get, () -> 100)
            .memoryCalm(Duration.ofSeconds(1))
            .inboxBytes(1 << 20) // the big messages alone fill it past its mark
            .build();
    e.start();
    try {
      e.configure()
          .putFlow(
              new Flow(
                  "f",
                  "default",
                  "f",
                  "",
                  List.of(
                      new Node(
                          "watch",
                          null,
                          "watch",
                          "file-watch",
                          json.valueToTree(
                              Map.of("folder", "files:in", "settleSeconds", 0.2, "pollSeconds", 1)),
                          null,
                          null),
                      new Node("fill", null, "fill", "watch-busy-filler", null, null, null),
                      new Node("g", null, "g", "watch-busy-gate", json.readTree("{}"), null, null)),
                  List.of(
                      new Connection(
                          "c", new Connection.From("watch", "out"), new Connection.To("g")),
                      new Connection(
                          "c2", new Connection.From("fill", "out"), new Connection.To("g"))),
                  List.of()));
      e.configure().deploy("test");
      long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      for (int i = 0; FileWatchBusyTest.Gate.TAKEN.isEmpty(); i++) {
        if (System.nanoTime() > end) throw new IllegalStateException("the watch did not open");
        Files.writeString(area.resolve("in/ready-" + i + ".txt"), "x");
        Thread.sleep(200);
      }
      Thread.sleep(500);
      while (FileWatchBusyTest.Filler.HOST.get() == null) Thread.sleep(10);
      // the gate holds one big message and three wait; memory short: its inbox closes
      FileWatchBusyTest.Gate.HOLD = true;
      TriggerHost<NoConfig> filler = FileWatchBusyTest.Filler.HOST.get();
      for (int i = 0; i < 4; i++)
        filler.emit(
            "out",
            filler.newMessage(
                json.readTree("{\"i\": " + i + ", \"s\": \"" + "x".repeat(80_000) + "\"}")));
      used.set(90);
      while (e.monitor().alarms().stream()
          .noneMatch(a -> a.text() != null && a.text().contains("closed"))) Thread.sleep(10);
      String longName = "n".repeat(180);
      for (int i = 0; i < FileWatch.MOST_WAITING + MORE; i++)
        Files.writeString(area.resolve("in/" + longName + "-" + (100_000 + i) + ".txt"), "c");
      boolean saidDropped = false;
      end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
      while (!saidDropped && System.nanoTime() < end) {
        saidDropped =
            e.monitor().alarms().stream()
                .anyMatch(a -> a.text() != null && a.text().contains(MORE + " dropped"));
        Thread.sleep(50);
      }
      System.gc();
      Runtime r = Runtime.getRuntime();
      System.out.println("heap used while waiting: " + ((r.totalMemory() - r.freeMemory()) >> 20) + " MB");
      used.set(10);
      FileWatchBusyTest.Gate.HOLD = false;
      end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
      while (taken() < FileWatch.MOST_WAITING && System.nanoTime() < end) Thread.sleep(50);
      Thread.sleep(3000);
      System.out.println("taken " + taken());
      System.out.println("said dropped: " + saidDropped);
    } finally {
      e.close();
    }
    System.exit(0);
  }

  static int taken() {
    int n = 0;
    for (String p : FileWatchBusyTest.Gate.TAKEN) if (!p.startsWith("in/ready-")) n++;
    return n;
  }
}
