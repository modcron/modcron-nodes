// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.EngineBuilder;
import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.engine.spi.FileAreas;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

/** File Write in a temporary file area, through the engine. */
class FileWriteTest {
  @TempDir Path area;

  NodeHarness harness(Map<String, ?> config) {
    return NodeHarness.of(FileWrite.class).fileArea("files", area).config(config).start();
  }

  static Map<String, Object> config(Object... kv) {
    return FileReadTest.config(kv);
  }

  @Test
  void writesAnAttachmentAndSaysWhatItWrote() throws Exception {
    try (var h = harness(config("file", "files:out/{{payload.name}}"))) {
      Message in =
          h.message("{\"name\": \"a.bin\"}")
              .withAttachment("x", "application/octet-stream", new byte[] {1, 2, 3});
      h.send(in);
      var file = h.next("out").payload().get("file");
      assertThat(file.get("area").asString()).isEqualTo("files");
      assertThat(file.get("path").asString()).isEqualTo("out/a.bin");
      assertThat(file.get("size").asLong()).isEqualTo(3);
      assertThat(file.get("written").asLong()).isEqualTo(3);
    }
    assertThat(Files.readAllBytes(area.resolve("out/a.bin"))).containsExactly(1, 2, 3);
  }

  @Test
  void appendAddsANewlinePerMessageByDefault() throws Exception {
    try (var h =
        harness(
            config(
                "file", "files:log.txt", "write", "append", "contentFrom", "payload-text"))) {
      h.send("\"one\"");
      h.next("out");
      h.send("\"two\\n\"");
      h.next("out");
      h.send("{\"n\": 3}");
      assertThat(h.next("out").payload().get("file").get("size").asLong()).isEqualTo(16);
    }
    assertThat(Files.readString(area.resolve("log.txt"))).isEqualTo("one\ntwo\n{\"n\":3}\n");
  }

  @Test
  void createNewRefusesAFileThatExistsAndMakeFoldersOffRefusesAMissingFolder() throws Exception {
    Files.writeString(area.resolve("there.txt"), "old");
    try (var h =
        harness(config("file", "files:there.txt", "write", "create-new", "contentFrom", "payload-text"))) {
      h.send("\"new\"");
      assertThat(h.nextError().error().what())
          .isEqualTo("There is a file files:there.txt already, and this write makes only new ones.");
    }
    assertThat(Files.readString(area.resolve("there.txt"))).isEqualTo("old");
    try (var h =
        harness(
            config(
                "file", "files:no/such/x.txt", "contentFrom", "payload-text", "makeFolders", false))) {
      h.send("\"x\"");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "There is no folder files:no/such to write files:no/such/x.txt in, and Make folders"
                  + " is off.");
    }
  }

  @Test
  void noAttachmentOrSeveralAreErrorsInWords() {
    try (var h = harness(config("file", "files:a.txt"))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .startsWith("The message has no attachment to write: Content from is attachment.");
      h.send(
          h.message("{}")
              .withAttachment("a", "text/plain", new byte[] {1})
              .withAttachment("b", "text/plain", new byte[] {2}));
      assertThat(h.nextError().error().what())
          .isEqualTo("The message has 2 attachments (a, b): name the one to write in Attachment name.");
    }
  }

  @Test
  void writesTheEncodingChosenAndRefusesACharacterItCannotHold() throws Exception {
    try (var h =
        harness(
            config(
                "file", "files:w.txt", "contentFrom", "payload-text", "encoding", "Windows-1252"))) {
      h.send("\"Größe €\"");
      h.next("out");
    }
    assertThat(Files.readAllBytes(area.resolve("w.txt")))
        .isEqualTo("Größe €".getBytes(Charset.forName("windows-1252")));
    try (var h =
        harness(
            config("file", "files:l.txt", "contentFrom", "payload-text", "encoding", "ISO-8859-1"))) {
      h.send("\"ok € no\"");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The text has '€' (character 4), which ISO-8859-1 cannot encode: choose UTF-8 or"
                  + " UTF-16. Nothing was written.");
    }
    assertThat(Files.exists(area.resolve("l.txt"))).isFalse();
  }

  @Test
  void aPathLeadingOutIsRefused() {
    try (var h = harness(config("file", "files:{{payload.p}}", "contentFrom", "payload-text"))) {
      h.send("{\"p\": \"../x.txt\"}");
      assertThat(h.nextError().error().what()).startsWith("File is refused: the value of {{payload.p}} in the message brings a \"..\" into the path");
    }
  }

  /** With an empty name the text was written to a file called as the folder. */
  @Test
  void anEmptyNameIsRefused() {
    try (var h = harness(config("file", "files:out/{{payload.p}}", "contentFrom", "payload-text"))) {
      h.send("{\"p\": \"\"}");
      assertThat(h.nextError().error().what()).startsWith("File is refused: ").contains("leaves the end of the path empty");
    }
    assertThat(area.resolve("out")).doesNotExist();
  }

  /** A whole-file replace is put in place in one step: a reader sees the old or the new, never half. */
  @Test
  void aReaderNeverSeesHalfOfAReplace() throws Exception {
    String a = "A".repeat(2_000_000);
    String b = "B".repeat(2_000_000);
    Path file = area.resolve("big.txt");
    Files.writeString(file, a);
    AtomicBoolean stop = new AtomicBoolean();
    AtomicReference<String> bad = new AtomicReference<>();
    Thread reader =
        Thread.ofPlatform()
            .start(
                () -> {
                  while (!stop.get()) {
                    try {
                      String s = Files.readString(file);
                      if (!s.equals(a) && !s.equals(b)) bad.set("read " + s.length() + " chars, mixed");
                    } catch (Exception e) {
                      bad.set("read failed: " + e);
                    }
                  }
                });
    try (var h = harness(config("file", "files:big.txt", "contentFrom", "payload-text"))) {
      for (int i = 0; i < 10; i++) {
        h.send(JsonMapper.builder().build().getNodeFactory().stringNode(i % 2 == 0 ? b : a), Set.of(), null);
        h.next("out");
      }
    } finally {
      stop.set(true);
      reader.join();
    }
    assertThat(bad.get()).isNull();
  }

  static SimulationResult simulate(Path area, String config, String payload) {
    return NodeTester.of(FileWrite.class)
        .setUp(
            new NodeTester.SetUp() {
              @Override
              public void configure(EngineBuilder b) {
                b.fileAreas(
                    new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0));
              }
            })
        .run(config, payload);
  }

  @Test
  void simulateWritesNothingAndShowsWhatItWouldWrite() throws Exception {
    Files.writeString(area.resolve("keep.csv"), "old");
    StringBuilder csv = new StringBuilder();
    for (int i = 1; i <= 20; i++) csv.append("row ").append(i).append('\n');
    SimulationResult r =
        simulate(
            area,
            "{\"file\": \"files:keep.csv\", \"contentFrom\": \"payload-text\"}",
            JsonMapper.builder().build().writeValueAsString(csv.toString()));
    assertThat(r.error()).isNull();
    var file = r.outputs().getFirst().message().payload().get("file");
    assertThat(file.get("simulated").asBoolean()).isTrue();
    assertThat(file.get("area").asString()).isEqualTo("files");
    assertThat(file.get("path").asString()).isEqualTo("keep.csv");
    assertThat(file.get("mode").asString()).isEqualTo("replace");
    assertThat(file.get("size").asLong()).isEqualTo(csv.length());
    assertThat(file.get("written").asLong()).isZero();
    assertThat(file.get("contentStart").asString())
        .startsWith("row 1\nrow 2\n")
        .contains("row 10\n")
        .doesNotContain("row 11")
        .endsWith("…");
    assertThat(r.logLines().toString()).contains("Simulated: would replace files:keep.csv");
    assertThat(Files.readString(area.resolve("keep.csv"))).isEqualTo("old");
    assertThat(Files.list(area).toList()).hasSize(1);
  }

  /**
   * A large text is written as it is turned into bytes: UTF-16's byte order mark once, the line feed
   * added after it in the same encoding; a character the encoding cannot hold is refused before
   * anything is appended.
   */
  @Test
  void aLargeTextIsWrittenAsItIsEncodedAndAnUnencodableOneAppendsNothing() throws Exception {
    String text = "caf\u00e9 \u20ac \uD83D\uDE00 line".repeat(20_000);
    var f = StreamFlows.JSON.getNodeFactory();
    for (String encoding : List.of("UTF-8", "UTF-16")) {
      try (var h =
          harness(config("file", "files:t.txt", "contentFrom", "payload-text", "textPath", "payload.text", "addNewline", true, "encoding", encoding))) {
        h.send(h.message("{}").withPayload(f.objectNode().put("text", text)));
        byte[] want = (text + "\n").getBytes(java.nio.charset.Charset.forName(encoding));
        assertThat(h.next("out").payload().get("file").get("written").asLong()).isEqualTo(want.length);
        assertThat(Files.readAllBytes(area.resolve("t.txt"))).as(encoding).isEqualTo(want);
      }
    }
    Files.writeString(area.resolve("log.txt"), "kept\n");
    try (var h =
        harness(config("file", "files:log.txt", "write", "append", "contentFrom", "payload-text", "textPath", "payload.text", "encoding", "ISO-8859-1"))) {
      h.send(h.message("{}").withPayload(f.objectNode().put("text", "caf\u00e9 ".repeat(10_000) + "\u20ac")));
      assertThat(h.nextError().error().what())
          .isEqualTo("The text has '\u20ac' (character 50,001), which ISO-8859-1 cannot encode: choose UTF-8 or UTF-16. Nothing was written.");
    }
    assertThat(Files.readString(area.resolve("log.txt"))).isEqualTo("kept\n");
  }

  @Test
  void theStartOfBinaryContentShownIsItsFirstBytesInHex() {
    byte[] b = new byte[100];
    b[0] = 0x50;
    b[1] = 0x4b;
    b[2] = 3;
    String p = FileWrite.contentStart(new FileWrite.Content(b));
    assertThat(p).startsWith("50 4b 03 00").endsWith(" …");
    assertThat(FileWrite.contentStart(new FileWrite.Content("é ok".getBytes(StandardCharsets.UTF_8))))
        .isEqualTo("é ok");
  }
}
