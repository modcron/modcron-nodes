// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The File node (rename, move, copy, delete, list) in temporary file areas, through the engine. */
class FileOpsTest {
  @TempDir Path area;
  @TempDir Path other;

  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  NodeHarness harness(Map<String, ?> config) {
    return NodeHarness.of(FileOps.class)
        .fileArea("files", area)
        .fileArea("more", other)
        .config(config)
        .start();
  }

  String put(Path folder, String name, String text) throws Exception {
    Path p = folder.resolve(name);
    Files.createDirectories(p.getParent());
    Files.writeString(p, text);
    return name;
  }

  // move

  @Test
  void renamesAFileAndSaysWhereItIs() throws Exception {
    put(area, "in/a.csv", "x,y\n");
    try (var h = harness(config("operation", "move", "file", "files:in/a.csv", "to", "files:in/b.csv"))) {
      h.send("{\"keep\": 1}");
      var p = h.next("out").payload();
      assertThat(p.get("keep").asInt()).isEqualTo(1);
      var f = p.get("file");
      assertThat(f.get("operation").asString()).isEqualTo("moved");
      assertThat(f.get("area").asString()).isEqualTo("files");
      assertThat(f.get("path").asString()).isEqualTo("in/b.csv");
      assertThat(f.get("size").asLong()).isEqualTo(4);
      assertThat(f.get("from").get("path").asString()).isEqualTo("in/a.csv");
    }
    assertThat(area.resolve("in/a.csv")).doesNotExist();
    assertThat(Files.readString(area.resolve("in/b.csv"))).isEqualTo("x,y\n");
  }

  @Test
  void movesBetweenAreasAndMakesFolders() throws Exception {
    put(area, "a.txt", "hello");
    try (var h =
        harness(config("file", "files:a.txt", "to", "more:deep/er/{{payload.n}}.txt"))) {
      h.send("{\"n\": \"z\"}");
      var f = h.next("out").payload().get("file");
      assertThat(f.get("area").asString()).isEqualTo("more");
      assertThat(f.get("path").asString()).isEqualTo("deep/er/z.txt");
    }
    assertThat(area.resolve("a.txt")).doesNotExist();
    assertThat(Files.readString(other.resolve("deep/er/z.txt"))).isEqualTo("hello");
  }

  @Test
  void aMissingTargetFolderIsRefusedWhenMakeFoldersIsOff() throws Exception {
    put(area, "a.txt", "hello");
    try (var h =
        harness(config("file", "files:a.txt", "to", "files:nope/a.txt", "makeFolders", false))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "There is no folder files:nope to put files:nope/a.txt in, and Make folders is off.");
    }
    assertThat(area.resolve("a.txt")).exists();
  }

  @Test
  void aFolderMovesWithWhatIsInIt() throws Exception {
    put(area, "d/one.txt", "1");
    try (var h = harness(config("file", "files:d", "to", "more:moved"))) {
      h.send("{}");
      h.next("out");
    }
    assertThat(Files.readString(other.resolve("moved/one.txt"))).isEqualTo("1");
    assertThat(area.resolve("d")).doesNotExist();
  }

  @Test
  void aFolderIsNotMovedIntoItself() throws Exception {
    put(area, "d/one.txt", "1");
    try (var h = harness(config("file", "files:d", "to", "files:d/sub"))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo("The folder files:d is not moved into itself (files:d/sub).");
    }
  }

  @Test
  void aMissingSourceIsSaidInWords() throws Exception {
    try (var h = harness(config("file", "files:gone.txt", "to", "files:b.txt"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("There is no file files:gone.txt to move.");
    }
  }

  @Test
  void theSameFileIsRefused() throws Exception {
    put(area, "a.txt", "1");
    try (var h = harness(config("file", "files:a.txt", "to", "files:a.txt"))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo("From and To are the same file, files:a.txt: it is not moved onto itself. Nothing was changed.");
    }
    assertThat(Files.readString(area.resolve("a.txt"))).isEqualTo("1");
  }

  // existing target

  @Test
  void anExistingTargetFailsByDefaultAndBothStay() throws Exception {
    put(area, "a.txt", "new");
    put(area, "b.txt", "old");
    for (String op : List.of("move", "copy")) {
      try (var h = harness(config("operation", op, "file", "files:a.txt", "to", "files:b.txt"))) {
        h.send("{}");
        assertThat(h.nextError().error().what())
            .startsWith("A file named files:b.txt exists already, so files:a.txt is not ")
            .endsWith("Nothing was changed.");
      }
    }
    assertThat(Files.readString(area.resolve("a.txt"))).isEqualTo("new");
    assertThat(Files.readString(area.resolve("b.txt"))).isEqualTo("old");
  }

  @Test
  void numberKeepsBothAndNamesTheNextFreeNumber() throws Exception {
    put(area, "a.csv", "new");
    put(area, "b.csv", "old");
    put(area, "b (1).csv", "older");
    put(area, "noext", "n");
    try (var h =
        harness(config("operation", "copy", "file", "files:a.csv", "to", "files:b.csv", "ifExists", "number"))) {
      h.send("{}");
      assertThat(h.next("out").payload().get("file").get("path").asString()).isEqualTo("b (2).csv");
    }
    try (var h =
        harness(config("operation", "move", "file", "files:a.csv", "to", "files:b.csv", "ifExists", "number"))) {
      h.send("{}");
      assertThat(h.next("out").payload().get("file").get("path").asString()).isEqualTo("b (3).csv");
    }
    try (var h =
        harness(config("operation", "copy", "file", "files:noext", "to", "files:noext", "ifExists", "number"))) {
      h.send("{}");
      assertThat(h.next("out").payload().get("file").get("path").asString()).isEqualTo("noext (1)");
    }
    assertThat(Files.readString(area.resolve("b.csv"))).isEqualTo("old");
    assertThat(Files.readString(area.resolve("b (2).csv"))).isEqualTo("new");
    assertThat(area.resolve("a.csv")).doesNotExist();
  }

  // copy

  @Test
  void copyMakesASecondFileAndKeepsTheFirst() throws Exception {
    put(area, "a.bin", "abc");
    try (var h = harness(config("operation", "copy", "file", "files:a.bin", "to", "more:copy/a.bin"))) {
      h.send("{}");
      var f = h.next("out").payload().get("file");
      assertThat(f.get("operation").asString()).isEqualTo("copied");
      assertThat(f.get("area").asString()).isEqualTo("more");
      assertThat(f.get("size").asLong()).isEqualTo(3);
    }
    assertThat(Files.readString(area.resolve("a.bin"))).isEqualTo("abc");
    assertThat(Files.readString(other.resolve("copy/a.bin"))).isEqualTo("abc");
  }

  @Test
  void aFolderIsNotCopied() throws Exception {
    put(area, "d/x.txt", "1");
    try (var h = harness(config("operation", "copy", "file", "files:d", "to", "files:e"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("files:d is a folder: this node copies files, not folders.");
    }
  }

  // delete

  @Test
  void deletesAFileAndAnEmptyFolderButNotAFullOne() throws Exception {
    put(area, "a.txt", "abc");
    Files.createDirectories(area.resolve("empty"));
    put(area, "full/x.txt", "1");
    try (var h = harness(config("operation", "delete", "file", "files:{{payload.f}}"))) {
      h.send("{\"f\": \"a.txt\"}");
      var f = h.next("out").payload().get("file");
      assertThat(f.get("operation").asString()).isEqualTo("deleted");
      assertThat(f.get("path").asString()).isEqualTo("a.txt");
      assertThat(f.get("size").asLong()).isEqualTo(3);
      h.send("{\"f\": \"empty\"}");
      h.next("out");
      h.send("{\"f\": \"full\"}");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The folder files:full is not empty, so it is not deleted: this node deletes a file or"
                  + " an empty folder, never a folder with things in it.");
      h.send("{\"f\": \"gone\"}");
      assertThat(h.nextError().error().what()).isEqualTo("There is no file files:gone to delete.");
      h.send("{\"f\": \"\"}");
      assertThat(h.nextError().error().what()).contains("leaves the end of the path empty");
    }
    try (var h = harness(config("operation", "delete", "file", "{{payload.f}}"))) {
      h.send("{\"f\": \"files:\"}"); // the whole place from the message: it names the area
      assertThat(h.nextError().error().what()).isEqualTo("The area files itself is not deleted.");
    }
    assertThat(area.resolve("a.txt")).doesNotExist();
    assertThat(area.resolve("empty")).doesNotExist();
    assertThat(area.resolve("full/x.txt")).exists();
  }

  // paths

  @Test
  void pathsLeadingOutAreRefusedInWords() throws Exception {
    // the folder above the area is the test's own: a file another process has there would be found
    Path inner = Files.createDirectory(area.resolve("inner"));
    put(inner, "a.txt", "1");
    put(area, "x.txt", "outside");
    put(other, "x.txt", "outside");
    Files.createSymbolicLink(inner.resolve("link"), other);
    for (String bad :
        List.of("files:../x.txt", "files:/etc/passwd", "files:link/x.txt", "files:a/../../x.txt")) {
      try (var h = in(inner, config("operation", "delete", "file", "{{payload.f}}"))) {
        h.send("{\"f\": \"" + bad + "\"}");
        String what = h.nextError().error().what();
        assertThat(what).as(bad).isNotBlank().doesNotContain("Exception");
      }
      try (var h = in(inner, config("file", "files:a.txt", "to", "{{payload.f}}", "ifExists", "replace"))) {
        h.send("{\"f\": \"" + bad + "\"}");
        assertThat(h.nextError().error().what()).as(bad).isNotBlank().doesNotContain("Exception");
      }
    }
    try (var h = in(inner, config("file", "{{payload.f}}", "to", "files:b"))) {
      h.send("{\"f\": \"nowhere:a.txt\"}");
      assertThat(h.nextError().error().what()).isNotBlank();
    }
    assertThat(inner.resolve("a.txt")).exists();
    assertThat(area.resolve("x.txt")).hasContent("outside");
    assertThat(other.resolve("x.txt")).hasContent("outside");
  }

  private NodeHarness in(Path folder, Map<String, ?> config) {
    return NodeHarness.of(FileOps.class).fileArea("files", folder).config(config).start();
  }

  /** A name from the message led the file to another folder of the area. */
  @Test
  void aValueThatBringsDotsIsRefusedInFileAndInTo() throws Exception {
    put(area, "in/a.txt", "1");
    put(area, "b.txt", "2");
    try (var h = harness(config("operation", "delete", "file", "files:in/{{payload.f}}"))) {
      h.send("{\"f\": \"../b.txt\"}");
      assertThat(h.nextError().error().what()).startsWith("File is refused: the value of {{payload.f}} ");
    }
    try (var h = harness(config("file", "files:in/a.txt", "to", "files:in/{{payload.f}}"))) {
      h.send("{\"f\": \"../c.txt\"}");
      assertThat(h.nextError().error().what()).startsWith("To is refused: the value of {{payload.f}} ");
    }
    assertThat(area.resolve("in/a.txt")).exists();
    assertThat(area.resolve("b.txt")).exists();
    assertThat(area.resolve("c.txt")).doesNotExist();
  }

  @Test
  void anEmptyNameIsRefusedButListsTheFolder() throws Exception {
    put(area, "a.txt", "1");
    put(area, "in/b.txt", "2");
    try (var h = harness(config("operation", "copy", "file", "files:a.txt", "to", "files:out/{{payload.f}}"))) {
      h.send("{\"f\": \"\"}");
      assertThat(h.nextError().error().what()).startsWith("To is refused: ").contains("leaves the end of the path empty");
    }
    assertThat(area.resolve("out")).doesNotExist();
    try (var h = harness(config("operation", "list", "file", "files:in/{{payload.f}}"))) {
      h.send("{\"f\": \"\"}");
      assertThat(h.next("out").payload().get("list").toString()).contains("b.txt");
    }
  }

  /** The server's operator sets a variable, not the sender of the message. */
  @Test
  void dotsFromAVariableAreTaken() throws Exception {
    put(area, "b.txt", "2");
    try (var h =
        NodeHarness.of(FileOps.class)
            .fileArea("files", area)
            .variable("up", "..")
            .config(config("operation", "delete", "file", "files:in/{{vars.up}}/{{payload.f}}"))
            .start()) {
      h.send("{\"f\": \"b.txt\"}");
      assertThat(h.next("out").payload().get("file").get("operation").asString()).isEqualTo("deleted");
    }
    assertThat(area.resolve("b.txt")).doesNotExist();
  }

  // list

  @Test
  void listsAFolderInPagesWithNamesSizesAndTimes() throws Exception {
    for (String n : List.of("a.txt", "b.txt", "c.txt")) put(area, "d/" + n, n + n);
    Files.createDirectories(area.resolve("d/sub"));
    try (var h = harness(config("operation", "list", "file", "files:d", "maxEntries", 3))) {
      h.send("{}");
      var l = h.next("out").payload().get("list");
      assertThat(l.get("path").asString()).isEqualTo("d");
      var names = new ArrayList<String>();
      l.get("entries").forEach(e -> names.add(e.get("name").asString()));
      assertThat(names).containsExactly("a.txt", "b.txt", "c.txt");
      assertThat(l.get("entries").get(0).get("size").asLong()).isEqualTo(10);
      assertThat(l.get("entries").get(0).get("kind").asString()).isEqualTo("file");
      assertThat(l.get("entries").get(0).get("modified").asString()).endsWith("Z");
      assertThat(l.get("next").asString()).isEqualTo("c.txt");
    }
    try (var h =
        harness(config("operation", "list", "file", "files:d", "after", "{{payload.next}}"))) {
      h.send("{\"next\": \"c.txt\"}");
      var l = h.next("out").payload().get("list");
      assertThat(l.get("entries")).hasSize(1);
      assertThat(l.get("entries").get(0).get("name").asString()).isEqualTo("sub");
      assertThat(l.get("entries").get(0).get("kind").asString()).isEqualTo("folder");
      assertThat(l.get("next").isNull()).isTrue();
    }
  }

  @Test
  void listRefusesAFileAMissingFolderAndAWrongLimit() throws Exception {
    put(area, "a.txt", "1");
    try (var h = harness(config("operation", "list", "file", "files:a.txt"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("files:a.txt is a file, not a folder.");
    }
    try (var h = harness(config("operation", "list", "file", "files:nope"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("There is no folder files:nope to list.");
    }
    assertThat(
            new FileOps().validate(new FileOps.Config("list", "files:d", null, null, null, 5000, null), null))
        .extracting(p -> p.message())
        .containsExactly("Most entries is 1 to 1,000.");
  }

  // two at once

  @Test
  void twoMovesOfTheSameFileAtOnceOneWinsAndTheOtherSaysWhy() throws Exception {
    for (int round = 0; round < 20; round++) {
      put(area, "r" + round + ".txt", "data");
      var h1 = harness(config("file", "files:r" + round + ".txt", "to", "files:one/r" + round));
      var h2 = harness(config("file", "files:r" + round + ".txt", "to", "files:two/r" + round));
      try (h1;
          h2) {
        CountDownLatch go = new CountDownLatch(1);
        Thread a = new Thread(() -> { await(go); h1.send("{}"); });
        Thread b = new Thread(() -> { await(go); h2.send("{}"); });
        a.start();
        b.start();
        go.countDown();
        a.join();
        b.join();
        var r1 = outcome(h1);
        var r2 = outcome(h2);
        assertThat(r1 == null ^ r2 == null).as("exactly one moved it (round " + round + ")").isTrue();
        String what = r1 == null ? r2 : r1;
        assertThat(what).contains("files:r" + round + ".txt").doesNotContain("Exception");
      }
      assertThat(Files.readString(area.resolve((Files.exists(area.resolve("one/r" + round)) ? "one" : "two") + "/r" + round)))
          .isEqualTo("data");
      assertThat(area.resolve("r" + round + ".txt")).doesNotExist();
    }
  }

  @Test
  void twoCopiesToTheSameNameAtOnceWithNumberKeepBoth() throws Exception {
    put(area, "a.txt", "data");
    var h1 = harness(config("operation", "copy", "file", "files:a.txt", "to", "files:t.txt", "ifExists", "number"));
    // one harness, so one engine and one lock table, as on a server
    var h2 = h1;
    try (h1) {
      CountDownLatch go = new CountDownLatch(1);
      Thread a = new Thread(() -> { await(go); h1.send("{}"); });
      Thread b = new Thread(() -> { await(go); h2.send("{}"); });
      a.start();
      b.start();
      go.countDown();
      a.join();
      b.join();
      String p1 = h1.next("out").payload().get("file").get("path").asString();
      String p2 = h2.next("out").payload().get("file").get("path").asString();
      assertThat(List.of(p1, p2)).doesNotHaveDuplicates();
    }
    assertThat(Files.readString(area.resolve("t.txt"))).isEqualTo("data");
  }

  /** null when the message went on by out; else what the error output said. */
  private static String outcome(NodeHarness h) {
    for (int i = 0; i < 250; i++) {
      if (h.poll("out", java.time.Duration.ofMillis(10)) != null) return null;
      Message err = h.poll("error", java.time.Duration.ofMillis(10));
      if (err != null) return err.error().what();
    }
    throw new AssertionError("neither output answered");
  }

  private static void await(CountDownLatch l) {
    try {
      l.await(10, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  // the message and the settings

  @Test
  void theSettingsAreChecked() {
    var node = new FileOps();
    var bad = new FileOps.Config("rename", "files:a", null, "later", null, 0, null);
    var problems = node.validate(bad, null);
    assertThat(problems).extracting(p -> p.field()).contains("operation", "ifExists", "maxEntries");
    var noTo = new FileOps.Config("copy", "files:a", " ", null, null, null, null);
    assertThat(node.validate(noTo, null)).extracting(p -> p.field()).containsExactly("to");
    assertThat(node.validate(new FileOps.Config("delete", "files:a", null, null, null, null, null), null))
        .isEmpty();
  }

  @Test
  void aNodeWithoutTheMessageHelpStillAnswersWithTheOriginalPayloadKept() throws Exception {
    put(area, "a.txt", "1");
    try (var h = harness(config("operation", "delete", "file", "files:a.txt"))) {
      Message m = h.message("{\"id\": 7}");
      h.send(m);
      assertThat(h.next("out").payload().get("id").asInt()).isEqualTo(7);
    }
  }

  /** The same real file under two names is never moved, copied or deleted onto itself. */
  @Test
  void oneFileUnderTwoNamesIsLeftAloneInWords() throws Exception {
    put(area, "in/a.csv", "data");
    Files.createSymbolicLink(area.resolve("in/sym.csv"), area.resolve("in/a.csv"));
    Files.createLink(area.resolve("in/hard.csv"), area.resolve("in/a.csv"));
    Path ownData = Files.createTempDirectory("own-data");
    String whole = area.resolve("in/a.csv").toString();
    String[][] pairs = {
      {"files:in/a.csv", "in:a.csv"}, // overlapping areas
      {"in:a.csv", "files:in/a.csv"},
      {"files:in/a.csv", whole}, // an area path and a whole path
      {whole, "files:in/a.csv"},
      {"files:in/a.csv", "files:in/sym.csv"}, // a symbolic link
      {"files:in/sym.csv", "files:in/a.csv"},
      {"files:in/a.csv", "files:in/hard.csv"}, // a hard link
      {"files:in/hard.csv", "files:in/a.csv"},
    };
    for (String op : List.of("move", "copy")) {
      for (String[] pair : pairs) {
        try (var h =
            NodeHarness.of(FileOps.class)
                .fileArea("files", area)
                .fileArea("in", area.resolve("in"))
                .filesAnyPath(ownData)
                .config(config("operation", op, "file", pair[0], "to", pair[1]))
                .start()) {
          h.send("{}");
          assertThat(h.nextError().error().what())
              .as(op + " " + pair[0] + " -> " + pair[1])
              .endsWith("Nothing was changed.");
        }
      }
    }
    assertThat(Files.readString(area.resolve("in/a.csv"))).isEqualTo("data");
    assertThat(Files.readString(area.resolve("in/hard.csv"))).isEqualTo("data");
    assertThat(Files.isSymbolicLink(area.resolve("in/sym.csv"))).isTrue();
  }

  /** A file a stream is writing is not deleted or moved from under it; core says who writes it. */
  @Test
  void aFileAStreamIsWritingIsNotDeletedOrMovedAndCoreSaysWhoWritesIt() throws Exception {
    put(area, "busy.log", "so far");
    try (var del = harness(config("operation", "delete", "file", "files:busy.log"));
        var mv = harness(config("file", "files:busy.log", "to", "files:moved.log"));
        var hold = del.holdFile("files:busy.log");
        var holdToo = mv.holdFile("files:busy.log")) {
      del.send("{}");
      assertThat(del.nextError().error().what())
          .contains("files:busy.log is being written by a stream")
          .endsWith("nothing was deleted.");
      mv.send("{}");
      assertThat(mv.nextError().error().what())
          .contains("files:busy.log is being written by a stream")
          .endsWith("nothing was moved.");
    }
    assertThat(Files.readString(area.resolve("busy.log"))).isEqualTo("so far");
    assertThat(area.resolve("moved.log")).doesNotExist();
    // once the stream has ended, the file goes
    try (var del = harness(config("operation", "delete", "file", "files:busy.log"))) {
      del.send("{}");
      del.next("out");
    }
    assertThat(area.resolve("busy.log")).doesNotExist();
  }

  /** Core's copy takes the lock too: a file a stream appends to is not copied, nor copied onto. */
  @Test
  void aFileAStreamIsWritingIsNotCopiedFromOrOntoAndNothingIsCopied() throws Exception {
    put(area, "busy.log", "so far");
    put(area, "other.txt", "other");
    try (var from = harness(config("operation", "copy", "file", "files:busy.log", "to", "files:c.log"));
        var onto = harness(config("operation", "copy", "file", "files:other.txt", "to", "files:busy2.log"));
        var hold = from.holdFile("files:busy.log")) {
      from.send("{}");
      assertThat(from.nextError().error().what())
          .contains("files:busy.log is being written by a stream")
          .endsWith("nothing was copied.");
    }
    assertThat(area.resolve("c.log")).doesNotExist();
    put(area, "busy2.log", "x");
    try (var onto = harness(config("operation", "copy", "file", "files:other.txt", "to", "files:busy2.log", "ifExists", "number"));
        var hold = onto.holdFile("files:busy2.log")) {
      onto.send("{}");
      // the number path takes a free name, so the held target is not touched
      assertThat(onto.next("out").payload().get("file").get("path").asString()).isEqualTo("busy2 (1).log");
    }
    assertThat(Files.readString(area.resolve("busy2.log"))).isEqualTo("x");
  }

  // replace

  private static List<String> names(Path dir) throws Exception {
    try (var l = Files.list(dir)) {
      return l.map(f -> f.getFileName().toString()).sorted().toList();
    }
  }

  @Test
  void replaceMovesOrCopiesOverTheOldFileAndLeavesNothingBehind() throws Exception {
    put(area, "new.txt", "new");
    put(area, "old.txt", "old");
    try (var h = harness(config("operation", "copy", "file", "files:new.txt", "to", "files:old.txt", "ifExists", "replace"))) {
      h.send("{}");
      var file = h.next("out").payload().get("file");
      assertThat(file.get("path").asString()).isEqualTo("old.txt");
      assertThat(file.get("operation").asString()).isEqualTo("copied");
    }
    assertThat(Files.readString(area.resolve("old.txt"))).isEqualTo("new");
    put(area, "new.txt", "newer"); // already there: copy left it
    try (var h = harness(config("operation", "move", "file", "files:new.txt", "to", "files:old.txt", "ifExists", "replace"))) {
      h.send("{}");
      assertThat(h.next("out").payload().get("file").get("operation").asString()).isEqualTo("moved");
    }
    assertThat(Files.readString(area.resolve("old.txt"))).isEqualTo("newer");
    assertThat(names(area)).containsExactly("old.txt");
    // no file there: it is a plain move
    put(area, "x.txt", "x");
    try (var h = harness(config("operation", "move", "file", "files:x.txt", "to", "files:y.txt", "ifExists", "replace"))) {
      h.send("{}");
      h.next("out");
    }
    assertThat(names(area)).containsExactly("old.txt", "y.txt");
  }

  /** A reader of the name finds the old file or the new one while it is replaced, never none. */
  @Test
  void aReaderFindsTheOldFileOrTheNewOneWhileItIsReplacedNeverNone() throws Exception {
    put(area, "old.txt", "old");
    var stop = new java.util.concurrent.atomic.AtomicBoolean();
    var missing = new java.util.concurrent.atomic.AtomicInteger();
    var seen = new java.util.concurrent.atomic.AtomicInteger();
    Thread reader =
        new Thread(
            () -> {
              while (!stop.get()) {
                try {
                  String t = Files.readString(area.resolve("old.txt"));
                  if (!t.startsWith("old") && !t.startsWith("new")) missing.incrementAndGet();
                  seen.incrementAndGet();
                } catch (java.nio.file.NoSuchFileException e) {
                  missing.incrementAndGet();
                } catch (Exception e) {
                  // a read that raced the rename: not a missing file
                }
              }
            });
    reader.start();
    try {
      for (int i = 0; i < 40; i++) {
        put(area, "new.txt", "new" + i);
        try (var h = harness(config("operation", "copy", "file", "files:new.txt", "to", "files:old.txt", "ifExists", "replace"))) {
          h.send("{}");
          h.next("out");
        }
      }
    } finally {
      stop.set(true);
      reader.join();
    }
    assertThat(missing.get()).as("times the file was not there or not whole").isZero();
    assertThat(seen.get()).isPositive();
    assertThat(Files.readString(area.resolve("old.txt"))).isEqualTo("new39");
    assertThat(names(area)).containsExactly("new.txt", "old.txt");
  }

  @Test
  void replaceNeverGoesOntoTheSameFileOrAFolderAndChangesNothing() throws Exception {
    put(area, "a.csv", "data");
    Files.createLink(area.resolve("hard.csv"), area.resolve("a.csv"));
    Files.createDirectory(area.resolve("dir"));
    for (String op : List.of("move", "copy")) {
      for (String to : List.of("files:hard.csv", "files:a.csv")) {
        try (var h = harness(config("operation", op, "file", "files:a.csv", "to", to, "ifExists", "replace"))) {
          h.send("{}");
          assertThat(h.nextError().error().what()).contains("same file").endsWith("Nothing was changed.");
        }
      }
      try (var h = harness(config("operation", op, "file", "files:a.csv", "to", "files:dir", "ifExists", "replace"))) {
        h.send("{}");
        assertThat(h.nextError().error().what())
            .contains("files:dir is a folder, so it is not replaced")
            .endsWith(op.equals("move") ? "nothing was moved." : "nothing was copied.");
      }
    }
    // a folder never replaces a file
    put(area, "taken.txt", "keep");
    try (var h = harness(config("file", "files:dir", "to", "files:taken.txt", "ifExists", "replace"))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .startsWith("The folder files:dir does not replace files:taken.txt")
          .endsWith("Nothing was changed.");
    }
    assertThat(Files.readString(area.resolve("taken.txt"))).isEqualTo("keep");
    assertThat(Files.readString(area.resolve("a.csv"))).isEqualTo("data");
    assertThat(Files.readString(area.resolve("hard.csv"))).isEqualTo("data");
    assertThat(names(area)).containsExactly("a.csv", "dir", "hard.csv", "taken.txt");
  }

  /** A file a stream writes is not replaced, nor is one copied from it: the old file stays. */
  @Test
  void replaceIsRefusedWhileAStreamWritesTheTargetOrTheSourceAndTheOldFileStays() throws Exception {
    put(area, "new.txt", "new");
    put(area, "old.txt", "old");
    try (var onto = harness(config("operation", "copy", "file", "files:new.txt", "to", "files:old.txt", "ifExists", "replace"));
        var hold = onto.holdFile("files:old.txt")) {
      onto.send("{}");
      assertThat(onto.nextError().error().what()).contains("files:old.txt is being written by a stream");
    }
    assertThat(Files.readString(area.resolve("old.txt"))).isEqualTo("old");
    try (var from = harness(config("operation", "copy", "file", "files:new.txt", "to", "files:old.txt", "ifExists", "replace"));
        var hold = from.holdFile("files:new.txt")) {
      from.send("{}");
      assertThat(from.nextError().error().what())
          .contains("files:new.txt is being written by a stream")
          .endsWith("nothing was copied.");
    }
    assertThat(Files.readString(area.resolve("old.txt"))).isEqualTo("old");
    assertThat(Files.readString(area.resolve("new.txt"))).isEqualTo("new");
    assertThat(names(area)).containsExactly("new.txt", "old.txt");
  }
}
