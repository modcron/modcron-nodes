// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** File Watch in a temporary file area, through the engine and its real folder watch. */
class FileWatchTest {
  static final Duration QUIET = Duration.ofMillis(1200);

  @TempDir Path area;

  NodeHarness harness(Object... kv) throws IOException {
    Files.createDirectories(area.resolve("in"));
    return start(config(kv));
  }

  NodeHarness start(Map<String, Object> config) {
    return NodeHarness.of(FileWatch.class).fileArea("files", area).config(config).start();
  }

  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    m.put("folder", "files:in");
    m.put("settleSeconds", 0.3);
    // if the machine gives no folder watch, the server looks at the folder every Poll every seconds
    // instead (its smallest is 1): a change is then still reported inside the waits below
    m.put("pollSeconds", 1);
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static String kind(Message m) {
    return m.payload().get("kind").asString();
  }

  static String path(Message m) {
    return m.payload().get("path").asString();
  }

  /**
   * The harness's clock is a fake one that stands still until it is moved, and the folder watch's
   * timers run on it: so every wait here moves it on, 20 ms for 20 ms of real time.
   */
  static Message poll(NodeHarness h, Duration time) {
    long end = System.nanoTime() + time.toNanos();
    do {
      h.advance(Duration.ofMillis(20));
      Message m = h.poll("out", Duration.ofMillis(20));
      if (m != null) return m;
    } while (System.nanoTime() < end);
    return null;
  }

  static Message next(NodeHarness h) {
    Message m = poll(h, Duration.ofSeconds(10));
    assertThat(m)
        .as(
            "a message within 10 s (if the machine gave the node no folder watch, for example its"
                + " limit of watches is used up, the server looks every Poll every seconds instead:"
                + " its log line 'Watching … by looking every …' says so)")
        .isNotNull();
    return m;
  }

  static void nothing(NodeHarness h, Duration time) {
    Message m = poll(h, time);
    assertThat(m == null ? null : kind(m) + " " + path(m)).as("nothing reported").isNull();
  }

  /** What arrives within the time, as kind + path. */
  static List<String> within(NodeHarness h, Duration time) {
    List<String> got = new ArrayList<>();
    long end = System.nanoTime() + time.toNanos();
    while (System.nanoTime() < end) {
      Message m = poll(h, Duration.ofMillis(40));
      if (m != null) got.add(kind(m) + " " + path(m));
    }
    return got;
  }

  @Test
  void aNewFileIsReportedWithItsFacts() throws Exception {
    try (var h = harness()) {
      Files.writeString(area.resolve("in/a.csv"), "x,y\n1,2\n");
      Message m = next(h);
      var p = m.payload();
      assertThat(p.get("area").asString()).isEqualTo("files");
      assertThat(p.get("path").asString()).isEqualTo("in/a.csv");
      assertThat(p.get("file").asString()).isEqualTo("files:in/a.csv");
      assertThat(p.get("kind").asString()).isEqualTo("new");
      assertThat(p.get("size").asLong()).isEqualTo(8);
      assertThat(p.get("modified").asString()).isNotBlank();
      assertThat(java.time.Instant.parse(p.get("at").asString())).isNotNull();
      assertThat(m.tags()).containsExactly("new");
      nothing(h, QUIET);
    }
  }

  @Test
  void byDefaultNewAndChangedAreReportedAndDeletedIsNot() throws Exception {
    try (var h = harness()) {
      Path f = area.resolve("in/a.txt");
      Files.writeString(f, "one");
      assertThat(kind(next(h))).isEqualTo("new");
      Files.writeString(f, "one and two");
      Message changed = next(h);
      assertThat(kind(changed)).isEqualTo("changed");
      assertThat(changed.payload().get("size").asLong()).isEqualTo(11);
      assertThat(changed.tags()).containsExactly("changed");
      Files.delete(f);
      nothing(h, QUIET);
    }
  }

  @Test
  void onlyNewWhenOnlyNewIsChosen() throws Exception {
    try (var h =
        harness("reportNew", true, "reportChanged", false, "reportDeleted", false)) {
      Path f = area.resolve("in/a.txt");
      Files.writeString(f, "one");
      assertThat(kind(next(h))).isEqualTo("new");
      Files.writeString(f, "one and two");
      Files.delete(f);
      nothing(h, QUIET);
    }
  }

  @Test
  void onlyChangedWhenOnlyChangedIsChosen() throws Exception {
    Files.createDirectories(area.resolve("in"));
    Files.writeString(area.resolve("in/old.txt"), "there before");
    try (var h = harness("reportNew", false, "reportChanged", true, "reportDeleted", false)) {
      Files.writeString(area.resolve("in/fresh.txt"), "new file");
      nothing(h, QUIET);
      Files.writeString(area.resolve("in/old.txt"), "there before, and more");
      Message m = next(h);
      assertThat(kind(m)).isEqualTo("changed");
      assertThat(path(m)).isEqualTo("in/old.txt");
      Files.delete(area.resolve("in/old.txt"));
      nothing(h, QUIET);
    }
  }

  @Test
  void onlyDeletedWhenOnlyDeletedIsChosenAndItHasNoSize() throws Exception {
    Files.createDirectories(area.resolve("in"));
    Files.writeString(area.resolve("in/old.txt"), "there before");
    try (var h = harness("reportNew", false, "reportChanged", false, "reportDeleted", true)) {
      Files.writeString(area.resolve("in/fresh.txt"), "new file");
      Files.writeString(area.resolve("in/fresh.txt"), "new file, changed");
      nothing(h, QUIET);
      Files.delete(area.resolve("in/old.txt"));
      Message m = next(h);
      assertThat(kind(m)).isEqualTo("deleted");
      assertThat(m.tags()).containsExactly("deleted");
      assertThat(m.payload().get("file").asString()).isEqualTo("files:in/old.txt");
      assertThat(m.payload().get("size").isNull()).isTrue();
      assertThat(m.payload().get("modified").isNull()).isTrue();
    }
  }

  @Test
  void whatWasThereAtStartIsNotReported() throws Exception {
    Files.createDirectories(area.resolve("in"));
    Files.writeString(area.resolve("in/old.txt"), "there before");
    try (var h = harness()) {
      nothing(h, QUIET);
    }
  }

  @Test
  void theNamePatternIsMatchedOnTheFileName() throws Exception {
    try (var h = harness("pattern", "*.csv")) {
      Files.writeString(area.resolve("in/a.txt"), "no");
      Files.writeString(area.resolve("in/data.csv.bak"), "no");
      Files.writeString(area.resolve("in/b.csv"), "yes");
      assertThat(path(next(h))).isEqualTo("in/b.csv");
      nothing(h, QUIET);
    }
  }

  @Test
  void theNamePatternAlsoMatchesInSubfolders() throws Exception {
    Files.createDirectories(area.resolve("in/sub"));
    try (var h = harness("pattern", "*.csv", "recursive", true)) {
      Files.writeString(area.resolve("in/sub/a.txt"), "no");
      Files.writeString(area.resolve("in/sub/b.csv"), "yes");
      assertThat(path(next(h))).isEqualTo("in/sub/b.csv");
      nothing(h, QUIET);
    }
  }

  @Test
  void subfoldersAreNotWatchedByDefault() throws Exception {
    Files.createDirectories(area.resolve("in/sub"));
    try (var h = harness()) {
      Files.writeString(area.resolve("in/sub/deep.txt"), "x");
      Files.writeString(area.resolve("in/top.txt"), "x");
      assertThat(within(h, QUIET)).containsExactly("new in/top.txt");
    }
  }

  @Test
  void subfoldersAreWatchedWhenIncluded() throws Exception {
    Files.createDirectories(area.resolve("in/sub"));
    try (var h = harness("recursive", true)) {
      Files.writeString(area.resolve("in/sub/deep.txt"), "x");
      Files.writeString(area.resolve("in/top.txt"), "x");
      assertThat(within(h, QUIET))
          .containsExactlyInAnyOrder("new in/sub/deep.txt", "new in/top.txt");
    }
  }

  @Test
  void aFileStillBeingWrittenIsReportedOnceAfterItSettles() throws Exception {
    try (var h = harness("settleSeconds", 0.5)) {
      long writing;
      try (OutputStream out =
          Files.newOutputStream(area.resolve("in/big.bin"), StandardOpenOption.CREATE_NEW)) {
        for (int i = 0; i < 10; i++) {
          out.write(new byte[1000]);
          out.flush();
          Thread.sleep(150);
          assertThat(poll(h, Duration.ofMillis(1))).as("while writing").isNull();
        }
        writing = System.nanoTime();
      }
      Message m = next(h);
      assertThat(System.nanoTime() - writing).isGreaterThan(Duration.ofMillis(300).toNanos());
      assertThat(kind(m)).isEqualTo("new");
      assertThat(m.payload().get("size").asLong()).isEqualTo(10_000);
      assertThat(within(h, Duration.ofSeconds(2))).isEmpty();
    }
  }

  @Test
  void aDisabledTriggerReportsNothingAndAfterAnEnableOnlyNewChanges() throws Exception {
    try (var h = harness()) {
      h.disable();
      Files.writeString(area.resolve("in/while-off.txt"), "x");
      Files.delete(area.resolve("in/while-off.txt"));
      Files.writeString(area.resolve("in/kept-off.txt"), "x");
      nothing(h, QUIET);
      h.enable();
      nothing(h, QUIET);
      Files.writeString(area.resolve("in/after.txt"), "x");
      assertThat(path(next(h))).isEqualTo("in/after.txt");
      nothing(h, QUIET);
    }
  }

  @Test
  void aMissingFolderIsTheNodesAlarmInWords() throws Exception {
    try (var h = start(config("folder", "files:nowhere"))) {
      assertThat(h.awaitAlarm().text())
          .isEqualTo(
              "There is no folder files:nowhere, so nothing is watched. Create it, then disable"
                  + " and enable this node.");
    }
  }

  @Test
  void aFileInsteadOfAFolderIsTheNodesAlarmInWords() throws Exception {
    Files.writeString(area.resolve("plain.txt"), "x");
    try (var h = start(config("folder", "files:plain.txt"))) {
      assertThat(h.awaitAlarm().text())
          .isEqualTo("files:plain.txt is a file, not a folder, so nothing is watched.");
    }
  }

  // ---------------------------------------------------------------- draft check

  static FileWatch.Config cfg(
      String folder, Boolean n, Boolean c, Boolean d, String pattern, Double settle, Double poll) {
    return new FileWatch.Config(folder, n, c, d, false, pattern, settle, poll);
  }

  static List<String> problems(FileWatch.Config c) {
    return new FileWatch().validate(c, null).stream()
        .map(p -> p.field() + ": " + p.message())
        .toList();
  }

  @Test
  void theDraftCheckSaysWhatIsWrongInWords() {
    assertThat(problems(cfg("files:in", null, null, null, "*.csv", null, null))).isEmpty();
    assertThat(problems(cfg("in", null, null, null, null, null, null)))
        .containsExactly(
            "folder: 'in' does not name a file area: write it as area:path, such as files:in.");
    assertThat(problems(cfg("files:{{payload.x}}", null, null, null, null, null, null)))
        .containsExactly("folder: The folder has no templates: write it as area:path.");
    assertThat(problems(cfg("files:in", false, false, false, null, null, null)))
        .containsExactly(
            "reportNew: Choose at least one of new, changed and deleted files to report.");
    assertThat(problems(cfg("files:in", null, null, null, "in/*.csv", null, null)))
        .containsExactly(
            "pattern: The name pattern is matched on the file's name, so it has no /: write *.csv,"
                + " not in/*.csv.");
    assertThat(problems(cfg("files:in", null, null, null, "*.{csv", null, null))).hasSize(1);
    assertThat(problems(cfg("files:in", null, null, null, null, 0.01, 0.5)))
        .containsExactly(
            "settleSeconds: Settle is at least 0.1 seconds.",
            "pollSeconds: Poll every is at least 1 second.");
  }
}
