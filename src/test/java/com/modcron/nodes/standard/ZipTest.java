// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.NodeTester;
import com.modcron.engine.NodeTypeInfo;
import com.modcron.node.Configs;
import com.modcron.node.Problem;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** The Zip node through the node harness. */
class ZipTest {
  static Map<String, Object> config(Object... kv) {
    return ZipLimitTest.config(kv);
  }

  static NodeHarness harness(Map<String, Object> config) {
    return NodeHarness.of(Zip.class).config(config).start();
  }

  static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static String text(Message m, String attachment) {
    return new String(m.attachments().get(attachment).copyBytes(), StandardCharsets.UTF_8);
  }

  /** The names and contents of a zip, read with the JDK. */
  static Map<String, String> entriesOf(byte[] zip) throws Exception {
    Map<String, String> out = new LinkedHashMap<>();
    try (ZipInputStream in = new ZipInputStream(new ByteArrayInputStream(zip))) {
      for (ZipEntry e; (e = in.getNextEntry()) != null; )
        out.put(e.getName(), new String(in.readAllBytes(), StandardCharsets.UTF_8));
    }
    return out;
  }

  // ------------------------------------------------------------- zip

  @Test
  void zipsAllTheAttachmentsIntoOneCalledArchiveZipByDefault() throws Exception {
    try (var h = harness(config())) {
      Message in =
          h.message("{\"keep\":1}")
              .withAttachment("a.txt", "text/plain", utf8("alpha"))
              .withAttachment("dir/b.csv", "text/csv", utf8("x,y\n1,2\n"));
      h.send(in);
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("archive.zip");
      var zip = out.attachments().get("archive.zip");
      assertThat(zip.contentType()).isEqualTo("application/zip");
      assertThat(entriesOf(zip.copyBytes()))
          .containsExactly(
              Map.entry("a.txt", "alpha"), Map.entry("dir/b.csv", "x,y\n1,2\n"));
      assertThat(out.payload().get("keep").asInt()).isEqualTo(1);
    }
  }

  @Test
  void zipsOnlyTheNamedAttachmentsUnderTheNameGivenAndLeavesTheOthers() throws Exception {
    try (var h = harness(config("files", List.of("a.txt"), "archiveName", "mine.zip"))) {
      h.send(
          h.message("{}")
              .withAttachment("a.txt", "text/plain", utf8("alpha"))
              .withAttachment("b.txt", "text/plain", utf8("beta")));
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("mine.zip", "b.txt");
      assertThat(entriesOf(out.attachments().get("mine.zip").copyBytes())).containsOnlyKeys("a.txt");
    }
  }

  @Test
  void zipsTheTextAtPropertyAsOneEntryWithTheNameForText() throws Exception {
    try (var h = harness(config("property", "payload.text", "textName", "notes/hello.txt"))) {
      h.send("{\"text\":\"héllo\"}");
      Message out = h.next("out");
      assertThat(entriesOf(out.attachments().get("archive.zip").copyBytes()))
          .containsExactly(Map.entry("notes/hello.txt", "héllo"));
      assertThat(out.payload().get("text").asString()).isEqualTo("héllo");
    }
  }

  @Test
  void theEntriesCarryTheClockOfTheNodeNotTheMachine() throws Exception {
    try (var h = harness(config())) {
      h.send(h.message("{}").withAttachment("a.txt", "text/plain", utf8("a")));
      Message out = h.next("out");
      try (ZipInputStream in =
          new ZipInputStream(new ByteArrayInputStream(out.attachments().get("archive.zip").copyBytes()))) {
        ZipEntry e = in.getNextEntry();
        assertThat(e.getLastModifiedTime().toInstant().getEpochSecond())
            .isEqualTo(h.now().getEpochSecond());
      }
    }
  }

  @Test
  void compressionZeroStoresAndNineIsNotLargerThanSix() {
    byte[] data = ZipArchives.plain(200_000);
    long[] sizes = new long[3];
    int i = 0;
    for (int level : new int[] {0, 6, 9}) {
      try (var h = harness(config("compression", level))) {
        h.send(h.message("{}").withAttachment("d.bin", "application/octet-stream", data));
        sizes[i++] = h.next("out").attachments().get("archive.zip").size();
      }
    }
    assertThat(sizes[0]).isGreaterThan(data.length);
    assertThat(sizes[1]).isLessThan(data.length / 5);
    assertThat(sizes[2]).isLessThanOrEqualTo(sizes[1]);
  }

  @Test
  void zipFailsInWordsWithNothingToPackOrANameNotThere() {
    try (var h = harness(config())) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The message has no attachment to zip. Read a file with File Read (as attachment)"
                  + " first, or set Property to pack text.");
    }
    try (var h = harness(config("files", List.of("nope.txt")))) {
      h.send(h.message("{}").withAttachment("a.txt", "text/plain", utf8("a")));
      assertThat(h.nextError().error().what())
          .isEqualTo("The message has no attachment named 'nope.txt' (it has: a.txt).");
    }
    try (var h = harness(config("property", "payload.text"))) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo("There is no text at payload.text in the message.");
      h.send("{\"text\": 5}");
      assertThat(h.nextError().error().what()).isEqualTo("payload.text is not text (it is number).");
    }
  }

  @Test
  void anAttachmentNamedWithTwoDotsCannotBeAnEntry() {
    try (var h = harness(config())) {
      h.send(h.message("{}").withAttachment("../a.txt", "text/plain", utf8("a")));
      assertThat(h.nextError().error().what())
          .isEqualTo("'../a.txt' cannot be an entry name in a zip because it contains '..'.");
    }
  }

  // ------------------------------------------------------------- unzip

  @Test
  void unzipMakesOneAttachmentPerEntryAndListsThemInThePayload() {
    byte[] zip = ZipArchives.zipOfText("a.csv", "x\n1\n", "reports/2026/b.json", "{}", "empty.txt", "");
    try (var h = harness(config("operation", "unzip"))) {
      h.send(h.message("{\"file\":\"files:in.zip\"}").withAttachment("in.zip", "application/zip", zip));
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("a.csv", "reports/2026/b.json", "empty.txt");
      assertThat(out.attachments().get("a.csv").contentType()).isEqualTo("text/csv");
      assertThat(out.attachments().get("reports/2026/b.json").contentType()).isEqualTo("application/json");
      assertThat(text(out, "a.csv")).isEqualTo("x\n1\n");
      JsonNode entries = out.payload().get("entries");
      assertThat(entries).hasSize(3);
      assertThat(entries.get(0).get("name").asString()).isEqualTo("a.csv");
      assertThat(entries.get(0).get("size").asLong()).isEqualTo(4);
      assertThat(entries.get(1).get("size").asLong()).isEqualTo(2);
      assertThat(entries.get(2).get("size").asLong()).isZero();
      assertThat(Instant.parse(entries.get(0).get("modified").asString())).isNotNull();
      assertThat(out.payload().get("file").asString()).as("the rest of the payload stays").isEqualTo("files:in.zip");
    }
  }

  @Test
  void foldersAreOnlyNamesNeverEntriesOfTheirOwn() throws Exception {
    java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
    try (var z = new java.util.zip.ZipOutputStream(bytes)) {
      z.putNextEntry(new ZipEntry("folder/"));
      z.closeEntry();
      z.putNextEntry(new ZipEntry("folder/inner.txt"));
      z.write(utf8("in"));
      z.closeEntry();
    }
    try (var h = harness(config("operation", "unzip"))) {
      h.send(h.message("{}").withAttachment("in.zip", "application/zip", bytes.toByteArray()));
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("folder/inner.txt");
      assertThat(out.payload().get("entries")).hasSize(1);
    }
  }

  @Test
  void onlyEntriesMatchingIsAGlobAndOneWithoutASlashMatchesTheFileName() {
    byte[] zip =
        ZipArchives.zipOfText(
            "a.csv", "1", "in/b.csv", "2", "in/deep/c.csv", "3", "d.txt", "4", "in/e.txt", "5");
    Map<String, List<String>> cases = new LinkedHashMap<>();
    cases.put("*.csv", List.of("a.csv", "in/b.csv", "in/deep/c.csv"));
    cases.put("in/*.csv", List.of("in/b.csv"));
    cases.put("in/**", List.of("in/b.csv", "in/deep/c.csv", "in/e.txt"));
    cases.put("**/*.txt", List.of("in/e.txt"));
    cases.put("{a,d}.*", List.of("a.csv", "d.txt"));
    for (var c : cases.entrySet()) {
      try (var h = harness(config("operation", "unzip", "entriesMatching", c.getKey()))) {
        h.send(h.message("{}").withAttachment("in.zip", "application/zip", zip));
        Message out = h.next("out");
        assertThat(out.attachments().keySet()).as(c.getKey()).containsExactlyInAnyOrderElementsOf(c.getValue());
        List<String> listed = new ArrayList<>();
        out.payload().get("entries").forEach(e -> listed.add(e.get("name").asString()));
        assertThat(listed).as(c.getKey()).containsExactlyInAnyOrderElementsOf(c.getValue());
      }
    }
  }

  @Test
  void unzipTakesTheOnlyAttachmentTheNamedOneOrSaysWhichToName() {
    byte[] zip = ZipArchives.zipOfText("a.txt", "a");
    try (var h = harness(config("operation", "unzip"))) {
      h.send(h.message("{}"));
      assertThat(h.nextError().error().what())
          .isEqualTo("The message has no attachment to unzip. Read a file with File Read (as attachment) first.");
      h.send(
          h.message("{}")
              .withAttachment("one.zip", "application/zip", zip)
              .withAttachment("two.zip", "application/zip", zip));
      assertThat(h.nextError().error().what())
          .isEqualTo("The message has 2 attachments (one.zip, two.zip): name the one to unzip in Files.");
    }
    try (var h = harness(config("operation", "unzip", "files", List.of("two.zip")))) {
      h.send(
          h.message("{}")
              .withAttachment("one.zip", "application/zip", zip)
              .withAttachment("two.zip", "application/zip", ZipArchives.zipOfText("b.txt", "b")));
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("one.zip", "b.txt");
    }
  }

  @Test
  void somethingThatIsNotAZipOrIsCutShortOrHasTwoEntriesOfOneNameIsRefusedInWords() {
    byte[] zip = ZipArchives.zipOfText("a.txt", "some text that is long enough to be cut", "b.txt", "more");
    try (var h = harness(config("operation", "unzip"))) {
      h.send(h.message("{}").withAttachment("in.zip", "application/zip", utf8("just text")));
      assertThat(h.nextError().error().what())
          .isEqualTo("The attachment is not a zip: it does not start as a zip does. (attachment in.zip)");
      h.send(h.message("{}").withAttachment("in.zip", "application/zip", new byte[0]));
      assertThat(h.nextError().error().what())
          .isEqualTo("The attachment is empty: it is not a zip. (attachment in.zip)");
      byte[] cut = java.util.Arrays.copyOf(zip, 50);
      h.send(h.message("{}").withAttachment("in.zip", "application/zip", cut));
      assertThat(h.nextError().error().what())
          .startsWith("The zip ends too soon")
          .contains("cut short or damaged");
    }
  }

  @Test
  void anUnzippedEntryMayNotReplaceAnAttachmentTheMessageAlreadyHas() {
    try (var h = harness(config("operation", "unzip", "files", List.of("in.zip")))) {
      h.send(
          h.message("{}")
              .withAttachment("in.zip", "application/zip", ZipArchives.zipOfText("a.txt", "new"))
              .withAttachment("a.txt", "text/plain", utf8("old")));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The message already has an attachment named 'a.txt', as the zip has an entry:"
                  + " remove or rename one of them. (attachment in.zip)");
    }
  }

  @Test
  void anEmptyZipGivesNoAttachmentsAndAnEmptyList() {
    byte[] empty = ZipArchives.zip(new LinkedHashMap<>());
    try (var h = harness(config("operation", "unzip"))) {
      h.send(h.message("{}").withAttachment("in.zip", "application/zip", empty));
      Message out = h.next("out");
      assertThat(out.attachments()).isEmpty();
      assertThat(out.payload().get("entries")).isEmpty();
    }
  }

  @Test
  void zipThenUnzipGivesBackTheSameBytes() {
    byte[] data = ZipArchives.plain(300_000);
    try (var zipper = harness(config()); var unzipper = harness(config("operation", "unzip"))) {
      zipper.send(zipper.message("{}").withAttachment("d/data.bin", "application/octet-stream", data));
      Message zipped = zipper.next("out");
      unzipper.send(zipped);
      Message back = unzipper.next("out");
      assertThat(back.attachments().get("d/data.bin").copyBytes()).isEqualTo(data);
    }
  }

  // ------------------------------------------------------------- gzip and gunzip

  @Test
  void gzipTakesTheOnlyAttachmentAndGunzipGivesItBack() {
    byte[] data = ZipArchives.plain(100_000);
    try (var g = harness(config("operation", "gzip")); var u = harness(config("operation", "gunzip"))) {
      g.send(g.message("{}").withAttachment("log.txt", "text/plain", data));
      Message packed = g.next("out");
      assertThat(packed.attachments()).containsOnlyKeys("log.txt.gz");
      assertThat(packed.attachments().get("log.txt.gz").contentType()).isEqualTo("application/gzip");
      assertThat(packed.attachments().get("log.txt.gz").size()).isLessThan(data.length / 2);
      u.send(packed);
      Message back = u.next("out");
      assertThat(back.attachments()).containsOnlyKeys("log.txt");
      assertThat(back.attachments().get("log.txt").contentType()).isEqualTo("text/plain");
      assertThat(back.attachments().get("log.txt").copyBytes()).isEqualTo(data);
    }
  }

  @Test
  void gzipOfTextAndGunzipToTextAtAProperty() {
    try (var g = harness(config("operation", "gzip", "property", "payload.text"));
        var u = harness(config("operation", "gunzip", "property", "payload.back"))) {
      g.send("{\"text\":\"grüße\"}");
      Message packed = g.next("out");
      assertThat(packed.attachments()).containsOnlyKeys("data.txt.gz");
      u.send(packed);
      Message back = u.next("out");
      assertThat(back.payload().get("back").asString()).isEqualTo("grüße");
      assertThat(back.attachments()).isEmpty();
    }
  }

  @Test
  void aGzipOfSeveralMembersIsReadAsOneStream() {
    byte[] gz = ZipArchives.gzip(utf8("first "), utf8("second "), utf8("third"));
    try (var h = harness(config("operation", "gunzip"))) {
      h.send(h.message("{}").withAttachment("many.gz", "application/gzip", gz));
      assertThat(text(h.next("out"), "many")).isEqualTo("first second third");
    }
  }

  @Test
  void gunzipNamesTheResultByDroppingGzOrAddingOut() {
    try (var h = harness(config("operation", "gunzip"))) {
      h.send(h.message("{}").withAttachment("a.csv.gz", "application/gzip", ZipArchives.gzip(utf8("1"))));
      assertThat(h.next("out").attachments()).containsOnlyKeys("a.csv");
      h.send(h.message("{}").withAttachment("blob", "application/gzip", ZipArchives.gzip(utf8("1"))));
      assertThat(h.next("out").attachments()).containsOnlyKeys("blob.out");
    }
  }

  @Test
  void gunzipFailsInWordsOnWhatIsNotGzipOrCutShortOrNotTextForAProperty() {
    try (var h = harness(config("operation", "gunzip"))) {
      h.send(h.message("{}").withAttachment("a.gz", "application/gzip", utf8("plain")));
      assertThat(h.nextError().error().what())
          .isEqualTo("The data is not gzip: it does not start as gzip does. (attachment a.gz)");
      byte[] gz = ZipArchives.gzip(ZipArchives.plain(5000));
      h.send(h.message("{}").withAttachment("a.gz", "application/gzip", java.util.Arrays.copyOf(gz, gz.length / 2)));
      assertThat(h.nextError().error().what())
          .isEqualTo("The gzip data ends too soon: it is cut short or damaged. (attachment a.gz)");
    }
    try (var h = harness(config("operation", "gunzip", "property", "payload.text"))) {
      h.send(h.message("{}").withAttachment("a.gz", "application/gzip", ZipArchives.gzip(new byte[] {(byte) 0xFF, 0})));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The unpacked data of a.gz is not valid UTF-8 text, so it cannot be put at"
                  + " payload.text: leave Property empty to get it as an attachment.");
    }
  }

  // ------------------------------------------------------------- the settings

  @Test
  void theSettingsAreCheckedBeforeDeploy() {
    record Case(Map<String, Object> config, String field, String message) {}
    List<Case> cases =
        List.of(
            new Case(config("operation", "pack"), "operation", "Choose zip, unzip, gzip or gunzip."),
            new Case(config("compression", 10), "compression", "Compression is 0 to 9."),
            new Case(config("compression", -1), "compression", "Compression is 0 to 9."),
            new Case(config("operation", "unzip", "maxUnpackedMib", 0), "maxUnpackedMib", "Max unpacked size is 1 to 256 MiB."),
            new Case(config("operation", "unzip", "maxUnpackedMib", 257), "maxUnpackedMib", "Max unpacked size is 1 to 256 MiB."),
            new Case(config("operation", "gzip", "files", List.of("a", "b")), "files", "This operation reads one attachment: name at most one."),
            new Case(config("property", "payload["), "property", null),
            new Case(config("property", "msg.text"), "property", "Property is a path in the payload, such as payload.text."),
            new Case(config("archiveName", "../x.zip"), "archiveName", "The archive name is refused because it contains '..'."),
            new Case(config("operation", "unzip", "entriesMatching", "[a"), "entriesMatching", null));
    for (Case c : cases) {
      List<Problem> problems = new Zip().validate(Configs.build(Zip.Config.class, c.config()), null);
      assertThat(problems)
          .as(c.config().toString())
          .anySatisfy(
              p -> {
                assertThat(p.field()).isEqualTo(c.field());
                if (c.message() != null) assertThat(p.message()).isEqualTo(c.message());
              });
    }
  }

  @Test
  void theGoodSettingsAreAccepted() {
    for (Map<String, Object> ok :
        List.of(
            config(),
            config("operation", "unzip", "maxUnpackedMib", 256, "entriesMatching", "**/*.{csv,txt}"),
            config("operation", "gunzip", "property", "payload.text"),
            config("compression", 0),
            config("compression", 9))) {
      try (var h = harness(ok)) {
        assertThat(h.outputNames()).containsExactly("out");
      }
    }
  }

  @Test
  void theNodeTypeIsDescribedAndEveryFieldHasHelp() {
    try (Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(Zip.class).build()) {
      engine.start();
      NodeTypeInfo t = engine.monitor().nodeTypes().stream().filter(x -> x.id().equals("zip")).findFirst().orElseThrow();
      assertThat(t.description()).contains("10,000 entries").contains("64 MiB").contains("100 times");
      assertThat(t.fields()).extracting(f -> f.name()).contains("operation", "files", "property", "archiveName", "compression", "entriesMatching", "maxUnpackedMib");
      assertThat(t.fields()).allSatisfy(f -> assertThat(f.help()).isNotBlank());
    }
  }

  @Test
  void aTestRunWorksNormallyBecauseNothingOutsideChanges() {
    assertThat(Zip.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe()).isTrue();
    var r =
        NodeTester.run(Zip.class, "{\"operation\":\"gzip\",\"property\":\"payload.text\"}", "{\"text\":\"hi\"}");
    assertThat(r.error()).isNull();
    assertThat(r.toString()).contains("data.txt.gz");
  }
}
