// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** File Read in a temporary file area, through the engine. */
class FileReadTest {
  @TempDir Path area;

  NodeHarness harness(Map<String, ?> config) {
    return NodeHarness.of(FileRead.class).fileArea("files", area).config(config).start();
  }

  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  @Test
  void readsAFileAsAnAttachmentByDefault() throws Exception {
    Files.writeString(area.resolve("orders.csv"), "a,b\n1,2\n");
    try (var h = harness(config("file", "files:orders.csv"))) {
      h.send("{}");
      Message m = h.next("out");
      assertThat(m.payload().get("area").asString()).isEqualTo("files");
      assertThat(m.payload().get("path").asString()).isEqualTo("orders.csv");
      assertThat(m.payload().get("size").asLong()).isEqualTo(8);
      assertThat(m.payload().get("modified").asString()).isNotBlank();
      var a = m.attachments().get("orders.csv");
      assertThat(a.contentType()).isEqualTo("text/csv");
      assertThat(new String(a.copyBytes(), StandardCharsets.UTF_8)).isEqualTo("a,b\n1,2\n");
    }
  }

  @Test
  void aFileOverTheSizeLimitIsRefusedInWords() throws Exception {
    Files.write(area.resolve("big.bin"), new byte[(int) (Sizes.MIB + 10)]);
    try (var h = harness(config("file", "files:big.bin", "sizeLimitMib", 1))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "File files:big.bin is 1.0 MB, over this node's size limit of 1.0 MB: read it as"
                  + " lines or chunks, or raise the limit (at most 256 MB).");
    }
  }

  @Test
  void aMissingFileIsAnErrorOrSkipped() {
    try (var h = harness(config("file", "files:nope.txt"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("There is no file files:nope.txt.");
    }
    try (var h = harness(config("file", "files:nope.txt", "ifMissing", "skip"))) {
      h.send("{}");
      h.expectNothing(Duration.ofMillis(200));
      assertThat(h.log()).anyMatch(l -> l.contains("There is no file files:nope.txt; nothing sent"));
    }
  }

  @Test
  void aTemplatedPathComesFromTheMessageAndOneLeadingOutIsRefused() throws Exception {
    Files.createDirectories(area.resolve("in"));
    Files.writeString(area.resolve("in/x.txt"), "hello");
    try (var h = harness(config("file", "files:in/{{payload.name}}", "readAs", "text"))) {
      h.send("{\"name\": \"x.txt\"}");
      assertThat(h.next("out").payload().get("text").asString()).isEqualTo("hello");
      h.send("{\"name\": \"../../etc/passwd\"}");
      assertThat(h.nextError().error().what())
          .startsWith("File is refused: the value of {{payload.name}} in the message brings a \"..\" into the path");
      h.send("{\"name\": \"\"}");
      assertThat(h.nextError().error().what())
          .startsWith("File is refused: the value of {{payload.name}} in the message leaves the end of the path empty");
    }
  }

  @Test
  void textInEveryEncodingWithTheByteOrderMarkDroppedAndBadBytesCounted() throws Exception {
    Files.write(area.resolve("excel.txt"), "Größe;€\r\n".getBytes(Charset.forName("windows-1252")));
    Files.write(area.resolve("u16.txt"), "\uFEFFhé".getBytes(StandardCharsets.UTF_16LE));
    Files.write(area.resolve("bom.txt"), "\uFEFFhi".getBytes(StandardCharsets.UTF_8));
    Files.write(area.resolve("bad.txt"), new byte[] {'o', 'k', (byte) 0xFF});
    record Case(String file, String encoding, String text, long replaced) {}
    for (Case c :
        List.of(
            new Case("excel.txt", "Windows-1252", "Größe;€\r\n", 0),
            new Case("u16.txt", "UTF-16", "hé", 0),
            new Case("bom.txt", "UTF-8", "hi", 0),
            new Case("bad.txt", "UTF-8", "ok\uFFFD", 1))) {
      try (var h =
          harness(config("file", "files:" + c.file(), "readAs", "text", "encoding", c.encoding()))) {
        h.send("{}");
        var p = h.next("out").payload();
        assertThat(p.get("text").asString()).as(c.file()).isEqualTo(c.text());
        assertThat(p.get("replaced").asLong()).as(c.file()).isEqualTo(c.replaced());
      }
    }
  }

  /**
   * A large file read as text (it is read twice: to count, then to build), with a byte order mark,
   * pairs of surrogates and a bad byte, comes out whole with its size and count; one over the size
   * limit is refused in words.
   */
  @Test
  void aLargeTextFileIsReadWholeAndOneOverTheLimitIsRefused() throws Exception {
    String text = "caf\u00e9 \u20ac \uD83D\uDE00 line\n".repeat(30_000);
    byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
    java.io.ByteArrayOutputStream b = new java.io.ByteArrayOutputStream();
    b.write(new byte[] {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF});
    b.write(utf8);
    b.write(0xFF);
    Files.write(area.resolve("big.txt"), b.toByteArray());
    try (var h = harness(config("file", "files:big.txt", "readAs", "text"))) {
      h.send("{}");
      var p = h.next("out").payload();
      assertThat(p.get("text").asString()).isEqualTo(text + "\uFFFD");
      assertThat(p.get("replaced").asLong()).isEqualTo(1);
      assertThat(p.get("size").asLong()).isEqualTo(b.size());
    }
    Files.write(area.resolve("over.txt"), new byte[(int) Sizes.MIB + 1]);
    try (var h = harness(config("file", "files:over.txt", "readAs", "text", "sizeLimitMib", 1))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "File files:over.txt is 1.0 MB, over this node's size limit of 1.0 MB: read it as"
                  + " lines, or raise the limit (at most 256 MB).");
    }
  }

  /** Every line of a page, then its page message. */
  record Page(List<Message> lines, Message page, String output) {}

  static Page page(NodeHarness h, String payload) {
    h.send(payload);
    return collect(h);
  }

  static Page page(NodeHarness h, Message in) {
    h.send(in);
    return collect(h);
  }

  static Page collect(NodeHarness h) {
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < end) {
      Message done = h.poll("done", Duration.ofMillis(5));
      Message err = done == null ? h.poll("error", Duration.ofMillis(5)) : null;
      if (err != null) throw new AssertionError("error output: " + err.error().what());
      if (done != null) {
        // the parts may reach the harness just after 'done': wait for as many as it counts
        long count = -1;
        for (String k : List.of("lines", "chunks", "rows"))
          if (done.payload().path(k).isIntegralNumber()) count = done.payload().get(k).asLong();
        List<Message> lines = new ArrayList<>();
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (count < 0 ? true : lines.size() < count) {
          Message m = h.poll("out", Duration.ofMillis(count < 0 ? 1 : 50));
          if (m != null) lines.add(m);
          else if (count < 0 || System.nanoTime() > until) break;
        }
        return new Page(lines, done, "done");
      }
    }
    throw new AssertionError("no page within 10 s");
  }

  static List<String> texts(Page p) {
    return p.lines().stream().map(m -> m.payload().get("line").asString()).toList();
  }

  @Test
  void linesWithCrlfLfAndNoFinalNewlineEachMarkedAsSplitMarksParts() throws Exception {
    Files.writeString(area.resolve("a.log"), "one\r\ntwo\nthree\r\rfive");
    try (var h = harness(config("file", "files:a.log", "readAs", "lines"))) {
      Page p = page(h, "{}");
      assertThat(texts(p)).containsExactly("one", "two", "three", "", "five");
      assertThat(p.output()).isEqualTo("done");
      assertThat(p.page().payload().get("lines").asLong()).isEqualTo(5);
      assertThat(p.page().payload().get("done").asBoolean()).isTrue();
      Message first = p.lines().getFirst();
      assertThat(first.payload().get("number").asLong()).isEqualTo(1);
      assertThat(first.payload().get("path").asString()).isEqualTo("a.log");
      var mark = SplitParts.find(first);
      assertThat(mark.count()).isEqualTo(5);
      assertThat(mark.kind()).isEqualTo("string");
      assertThat(mark.info()).isEqualTo("\n");
      assertThat(p.lines().getLast().payload().get("done").asBoolean()).isTrue();
    }
    Files.writeString(area.resolve("b.log"), "x\n");
    try (var h = harness(config("file", "files:b.log", "readAs", "lines"))) {
      assertThat(texts(page(h, "{}"))).containsExactly("x");
    }
  }

  @Test
  void linesInUtf16LittleEndianAndWindows1252AcrossPages() throws Exception {
    Files.write(
        area.resolve("u16.txt"), "\uFEFFä\r\nb€\nc".getBytes(StandardCharsets.UTF_16LE));
    Files.write(
        area.resolve("w.txt"), "Käse\r\nWürstchen\r\n".getBytes(Charset.forName("windows-1252")));
    try (var h =
        harness(
            config("file", "files:u16.txt", "readAs", "lines", "encoding", "UTF-16", "limit", 2))) {
      Page p1 = page(h, "{\"next\":1}");
      assertThat(texts(p1)).containsExactly("ä", "b€");
      Page p2 = page(h, p1.page());
      assertThat(texts(p2)).containsExactly("c");
      assertThat(p2.lines().getFirst().payload().get("number").asLong()).isEqualTo(3);
    }
    try (var h =
        harness(config("file", "files:w.txt", "readAs", "lines", "encoding", "Windows-1252"))) {
      Page p = page(h, "{}");
      assertThat(texts(p)).containsExactly("Käse", "Würstchen");
      assertThat(p.page().payload().get("replaced").asLong()).isZero();
    }
  }

  @Test
  void aFileWithMoreLinesThanOnePageIsRefusedInWordsAndNothingIsSent() throws Exception {
    StringBuilder sb = new StringBuilder();
    for (int i = 1; i <= 11; i++) sb.append("line ").append(i).append('\n');
    Files.writeString(area.resolve("p.log"), sb);
    try (var h = harness(config("file", "files:p.log", "readAs", "lines", "limit", 10))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .startsWith("File files:p.log has more than one page of lines: this node reads up to its Limit of 10 lines, and the file has about 1")
          .contains("Raise Limit (at most 100,000; a page is also cut at about 1.0 MB as the inboxes count it)")
          .endsWith("Nothing was sent.");
      assertThat(h.poll("out", Duration.ofMillis(100))).isNull();
      assertThat(h.poll("done", Duration.ofMillis(100))).isNull();
    }
  }

  @Test
  void aFileWithMoreChunksThanOnePageIsRefusedInWords() throws Exception {
    Files.write(area.resolve("d.bin"), new byte[5 * 65536]);
    try (var h = harness(config("file", "files:d.bin", "readAs", "chunks", "chunkSize", 65536, "limit", 4))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "File files:d.bin has more than one page of chunks: this build reads up to 4 chunks of 64 KB, and the file has 5. Raise Limit (and the Size limit, which a page of that many chunks must fit), or Chunk size, or split the file. Nothing was sent.");
      assertThat(h.poll("out", Duration.ofMillis(100))).isNull();
    }
  }

  @Test
  void aFileAtTheLimitIsReadWholeEachLineOnce() throws Exception {
    StringBuilder sb = new StringBuilder();
    for (int i = 1; i <= 10; i++) sb.append("line ").append(i).append('\n');
    Files.writeString(area.resolve("p.log"), sb);
    try (var h = harness(config("file", "files:p.log", "readAs", "lines", "limit", 10))) {
      Page p = page(h, "{}");
      assertThat(texts(p)).hasSize(10).startsWith("line 1").endsWith("line 10");
      assertThat(p.output()).isEqualTo("done");
      assertThat(p.page().payload().get("total").asLong()).isEqualTo(10);
    }
  }

  @Test
  void aPageFromANumberIsReadFromThatStartAndSaysWhereTheNextStarts() throws Exception {
    StringBuilder sb = new StringBuilder();
    for (int i = 1; i <= 25; i++) sb.append("line ").append(i).append('\n');
    Files.writeString(area.resolve("p.log"), sb);
    try (var h = harness(config("file", "files:p.log", "readAs", "lines", "limit", 10))) {
      List<String> all = new ArrayList<>();
      Page p = page(h, "{\"next\":1}");
      int pages = 1;
      while (!p.page().payload().get("done").asBoolean()) {
        all.addAll(texts(p));
        // a flow that wants the next page feeds the page message back in itself
        p = page(h, p.page());
        pages++;
      }
      all.addAll(texts(p));
      assertThat(pages).isEqualTo(3);
      assertThat(all).hasSize(25).startsWith("line 1").endsWith("line 25");
    }
  }

  @Test
  void aFromNumberStartsThereAndOnePastTheEndIsAnError() throws Exception {
    Files.writeString(area.resolve("f.log"), "a\nb\nc\n");
    try (var h = harness(config("file", "files:f.log", "readAs", "lines", "from", "2"))) {
      assertThat(texts(page(h, "{}"))).containsExactly("b", "c");
    }
    try (var h = harness(config("file", "files:f.log", "readAs", "lines", "from", "9"))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo("File files:f.log has 3 lines, so there is no line 9 to start from.");
    }
  }

  @Test
  void aLineOverTheLimitNamesItsNumber() throws Exception {
    Files.writeString(area.resolve("l.log"), "short\n" + "x".repeat(100) + "\n");
    try (var h = harness(config("file", "files:l.log", "readAs", "lines", "lineLimit", 50))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .startsWith(
              "Line 2 of files:l.log is longer than this node's line length limit of 50 bytes:"
                  + " read the file as chunks, or raise the limit.");
    }
  }

  @Test
  void aPageOverTheSizeLimitIsAnErrorInWords() throws Exception {
    String line = "y".repeat(1000) + "\n";
    Files.writeString(area.resolve("s.log"), line.repeat(1100));
    try (var h =
        harness(config("file", "files:s.log", "readAs", "lines", "sizeLimitMib", 1, "limit", 2000))) {
      h.send("{}");
      // the page is cut at what the inboxes count (about 1 MiB), and a file with more is refused
      assertThat(h.nextError().error().what())
          .startsWith("File files:s.log has more lines than this node reads at once: a page is at most about 1.0 MB as the inboxes count it, which is about")
          .contains("lines of this file (it has about 1,1")
          .endsWith("and this build cannot raise that. Split the file, or read it as chunks. Nothing was sent.");
    }
  }

  @Test
  void aFileThatGrowsBetweenPagesIsReadOnAndOneThatShrankOrWasReplacedIsAnError()
      throws Exception {
    Path log = area.resolve("grow.log");
    Files.writeString(log, "a\nb\nc\n");
    try (var h = harness(config("file", "files:grow.log", "readAs", "lines", "limit", 2))) {
      Page p1 = page(h, "{\"next\":1}");
      assertThat(texts(p1)).containsExactly("a", "b");
      Files.writeString(log, "d\n", java.nio.file.StandardOpenOption.APPEND);
      Page p2 = page(h, p1.page());
      assertThat(texts(p2)).containsExactly("c", "d");
      assertThat(p2.output()).isEqualTo("done");

      Files.writeString(log, "a\nb\nc\nd\ne\n");
      Page q1 = page(h, "{\"next\":1}");
      Files.writeString(log, "a\n"); // shrank
      h.send(q1.page());
      assertThat(h.nextError().error().what())
          .startsWith("File files:grow.log is now 2 bytes, shorter than where this page starts")
          .contains("it shrank or was replaced since the last page");

      Files.writeString(log, "a\nb\nc\nd\ne\n");
      Page r1 = page(h, "{\"next\":1}");
      Files.writeString(log, "A\nB\nC\nD\nE\nF\n"); // replaced, and longer
      h.send(r1.page());
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "File files:grow.log was replaced since the last page: its first bytes are not the"
                  + " ones the last page read. Read it again from the start (From empty).");
    }
  }

  /**
   * A CRLF split by the size a page started with (a file still being written): the page that reads
   * up to the CR is the last, so no later page starts at the LF; one that stops before it reads the
   * CRLF whole once the rest is there. No empty line either way.
   */
  @Test
  void aCrlfSplitAtThePagesEndGivesNoEmptyLine() throws Exception {
    Path log = area.resolve("w.log");
    Files.writeString(log, "x\na\r");
    try (var h = harness(config("file", "files:w.log", "readAs", "lines", "limit", 1))) {
      Page p1 = page(h, "{\"next\":1}");
      assertThat(texts(p1)).containsExactly("x");
      Files.writeString(log, "\nb\n", java.nio.file.StandardOpenOption.APPEND);
      Page p2 = page(h, p1.page());
      assertThat(texts(p2)).containsExactly("a");
      Page p3 = page(h, p2.page());
      assertThat(texts(p3)).containsExactly("b");
      assertThat(p3.output()).isEqualTo("done");
    }
    Files.writeString(log, "x\na\r");
    try (var h = harness(config("file", "files:w.log", "readAs", "lines", "limit", 5))) {
      Page p = page(h, "{}");
      assertThat(texts(p)).containsExactly("x", "a");
      assertThat(p.output()).isEqualTo("done");
    }
  }

  @Test
  void chunksCarryTheirOffsetsAndJoinInOrder() throws Exception {
    byte[] data = new byte[200_000];
    for (int i = 0; i < data.length; i++) data[i] = (byte) i;
    Files.write(area.resolve("d.bin"), data);
    try (var h =
        harness(config("file", "files:d.bin", "readAs", "chunks", "chunkSize", 65536, "limit", 2))) {
      var out = new java.io.ByteArrayOutputStream();
      Page p = page(h, "{\"next\":0}");
      List<Long> offsets = new ArrayList<>();
      while (true) {
        for (Message m : p.lines()) {
          offsets.add(m.payload().get("offset").asLong());
          out.write(m.attachments().get("d.bin").copyBytes());
        }
        if (p.page().payload().get("done").asBoolean()) break;
        p = page(h, p.page());
      }
      assertThat(offsets).containsExactly(0L, 65536L, 131072L, 196608L);
      assertThat(out.toByteArray()).isEqualTo(data);
      assertThat(p.lines().getLast().payload().get("last").asBoolean()).isTrue();
    }
  }
}
