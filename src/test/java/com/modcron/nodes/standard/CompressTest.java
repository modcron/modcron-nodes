// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.NodeTester;
import com.modcron.engine.NodeTypeInfo;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;

/** The Compress node on messages, through the node harness. */
class CompressTest {
  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static NodeHarness harness(Map<String, Object> config) {
    return NodeHarness.of(Compress.class).config(config).start();
  }

  static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static byte[] gzip(byte[] data) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (GZIPOutputStream z = new GZIPOutputStream(out)) {
      z.write(data);
    }
    return out.toByteArray();
  }

  static byte[] gunzip(byte[] gz) throws Exception {
    try (GZIPInputStream z = new GZIPInputStream(new ByteArrayInputStream(gz))) {
      return z.readAllBytes();
    }
  }

  static byte[] random(int n, long seed) {
    byte[] b = new byte[n];
    new Random(seed).nextBytes(b);
    return b;
  }

  // ------------------------------------------------------------- compress

  @Test
  void compressesTheOnlyAttachmentIntoGzipNamedWithGz() throws Exception {
    byte[] data = utf8("a,b\n1,2\n".repeat(1000));
    try (var h = harness(config())) {
      h.send(h.message("{\"keep\":1}").withAttachment("a.csv", "text/csv", data));
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("a.csv.gz");
      var gz = out.attachments().get("a.csv.gz");
      assertThat(gz.contentType()).isEqualTo("application/gzip");
      assertThat(gz.copyBytes().length).isLessThan(data.length / 10);
      assertThat(gunzip(gz.copyBytes())).isEqualTo(data);
      assertThat(out.payload().get("keep").asInt()).isEqualTo(1);
    }
  }

  @Test
  void compressesTheNamedAttachmentUnderTheResultNameAndLeavesTheOthers() throws Exception {
    try (var h = harness(config("attachmentName", "b.txt", "resultName", "packed.gz"))) {
      h.send(
          h.message("{}")
              .withAttachment("a.txt", "text/plain", utf8("alpha"))
              .withAttachment("b.txt", "text/plain", utf8("beta")));
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("a.txt", "packed.gz");
      assertThat(gunzip(out.attachments().get("packed.gz").copyBytes())).isEqualTo(utf8("beta"));
    }
  }

  @Test
  void compressesTextIntoBase64AtTheResultPathAndBack() throws Exception {
    String text = "Grüße, 世界! ".repeat(200);
    String b64;
    try (var h =
        harness(config("input", "text", "property", "payload.text", "output", "text", "resultPath", "payload.gz"))) {
      h.send(h.message("{\"text\":\"" + text + "\"}"));
      Message out = h.next("out");
      b64 = out.payload().get("gz").asString();
      assertThat(gunzip(Base64.getDecoder().decode(b64))).isEqualTo(utf8(text));
      assertThat(out.payload().get("text").asString()).isEqualTo(text);
    }
    try (var h =
        harness(
            config(
                "operation", "decompress", "input", "text", "property", "payload.gz", "output", "text",
                "resultPath", "payload.back"))) {
      h.send(h.message("{\"gz\":\"" + b64 + "\"}"));
      assertThat(h.next("out").payload().get("back").asString()).isEqualTo(text);
    }
  }

  @Test
  void textCompressedToAnAttachmentIsCalledDataGz() throws Exception {
    try (var h = harness(config("input", "text"))) {
      h.send(h.message("\"hello\""));
      Message out = h.next("out");
      assertThat(gunzip(out.attachments().get("data.gz").copyBytes())).isEqualTo(utf8("hello"));
    }
  }

  @Test
  void level9IsNoLargerThanLevel1() throws Exception {
    byte[] data = ZipArchives.plain(1 << 20);
    long[] sizes = new long[2];
    int i = 0;
    for (int level : new int[] {1, 9}) {
      try (var h = harness(config("level", level))) {
        h.send(h.message("{}").withAttachment("d.bin", "application/octet-stream", data));
        byte[] gz = h.next("out").attachments().get("d.bin.gz").copyBytes();
        assertThat(gunzip(gz)).isEqualTo(data);
        sizes[i++] = gz.length;
      }
    }
    assertThat(sizes[1]).isLessThanOrEqualTo(sizes[0]);
  }

  // ------------------------------------------------------------- decompress

  @Test
  void decompressesAGzipAttachmentAndTakesGzOffItsName() throws Exception {
    byte[] data = random(100_000, 3);
    try (var h = harness(config("operation", "decompress"))) {
      h.send(h.message("{}").withAttachment("report.pdf.gz", "application/gzip", gzip(data)));
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("report.pdf");
      assertThat(out.attachments().get("report.pdf").copyBytes()).isEqualTo(data);
      assertThat(out.attachments().get("report.pdf").contentType()).isEqualTo("application/pdf");
    }
  }

  @Test
  void aNameWithoutGzGetsOut() {
    assertThat(Compress.decompressedName("a.csv.gz")).isEqualTo("a.csv");
    assertThat(Compress.decompressedName("a.csv.gzip")).isEqualTo("a.csv");
    assertThat(Compress.decompressedName("blob")).isEqualTo("blob.out");
    assertThat(Compress.decompressedName(".gz")).isEqualTo(".gz.out");
  }

  @Test
  void aGzipOfSeveralMembersIsReadAsOne() throws Exception {
    byte[] both = ZipArchives.gzip(utf8("one,"), utf8("two"));
    try (var h = harness(config("operation", "decompress", "output", "text"))) {
      h.send(h.message("{}").withAttachment("x.gz", "application/gzip", both));
      assertThat(h.next("out").payload().asString()).isEqualTo("one,two");
    }
  }

  @Test
  void anEmptyGzipGivesAnEmptyResult() throws Exception {
    try (var h = harness(config("operation", "decompress"))) {
      h.send(h.message("{}").withAttachment("e.gz", "application/gzip", gzip(new byte[0])));
      assertThat(h.next("out").attachments().get("e").copyBytes()).isEmpty();
    }
  }

  // ------------------------------------------------------------- wrong content, in words

  @Test
  void dataThatIsNotGzipIsRefusedInWords() throws Exception {
    try (var h = harness(config("operation", "decompress"))) {
      h.send(h.message("{}").withAttachment("a.txt", "text/plain", utf8("just some text")));
      assertThat(h.nextError().error().what())
          .isEqualTo("The data in the attachment a.txt is not gzip: it does not start as gzip does.");
    }
  }

  @Test
  void anEmptyAttachmentIsNothingToDecompress() throws Exception {
    try (var h = harness(config("operation", "decompress"))) {
      h.send(h.message("{}").withAttachment("a.gz", "application/gzip", new byte[0]));
      assertThat(h.nextError().error().what()).isEqualTo("There is nothing to decompress: the attachment a.gz is empty.");
    }
  }

  @Test
  void aMissingOrAmbiguousAttachmentIsRefusedInWords() throws Exception {
    try (var h = harness(config())) {
      h.send(h.message("{}"));
      assertThat(h.nextError().error().what())
          .isEqualTo("The message has no attachment to compress. Set Input to text to compress text.");
    }
    try (var h = harness(config())) {
      h.send(h.message("{}").withAttachment("a", "text/plain", utf8("a")).withAttachment("b", "text/plain", utf8("b")));
      assertThat(h.nextError().error().what()).isEqualTo("The message has 2 attachments (a, b): name the one to compress in Attachment.");
    }
    try (var h = harness(config("attachmentName", "c"))) {
      h.send(h.message("{}").withAttachment("a", "text/plain", utf8("a")));
      assertThat(h.nextError().error().what()).isEqualTo("The message has no attachment named 'c' (it has: a).");
    }
  }

  @Test
  void missingTextOrTextThatIsNotBase64IsRefusedInWords() throws Exception {
    try (var h = harness(config("input", "text", "property", "payload.x"))) {
      h.send(h.message("{}"));
      assertThat(h.nextError().error().what()).isEqualTo("There is no text at payload.x in the message.");
    }
    try (var h = harness(config("input", "text"))) {
      h.send(h.message("{\"a\":1}"));
      assertThat(h.nextError().error().what()).isEqualTo("payload is not text (it is object).");
    }
    try (var h = harness(config("operation", "decompress", "input", "text"))) {
      h.send(h.message("\"plain words, not base64\""));
      assertThat(h.nextError().error().what()).startsWith("The text at payload is not base64");
    }
  }

  @Test
  void aGzipCutShortIsRefusedInWords() throws Exception {
    byte[] gz = gzip(random(50_000, 4));
    byte[] cut = java.util.Arrays.copyOf(gz, gz.length / 2);
    try (var h = harness(config("operation", "decompress"))) {
      h.send(h.message("{}").withAttachment("a.gz", "application/gzip", cut));
      assertThat(h.nextError().error().what())
          .isEqualTo("The gzip data in the attachment a.gz ends too soon: it was cut short.");
    }
  }

  /** A gzip whose data was changed after it was made: its check value no longer matches. */
  @Test
  void aGzipWhoseCheckValueDoesNotMatchIsRefusedInWords() throws Exception {
    byte[] gz = gzip(utf8("the data as it was"));
    gz[gz.length - 8] ^= 1; // the CRC-32 of the data, in the trailer
    try (var h = harness(config("operation", "decompress"))) {
      h.send(h.message("{}").withAttachment("a.gz", "application/gzip", gz));
      assertThat(h.nextError().error().what())
          .startsWith("The gzip data in the attachment a.gz is damaged and cannot be decompressed (");
    }
  }

  @Test
  void dataThatDecompressesToMoreThanLargestResultIsRefusedAndJustInsideIsRead() throws Exception {
    byte[] inside = random((int) Sizes.MIB, 5);
    byte[] over = random((int) Sizes.MIB + 1, 5);
    try (var h = harness(config("operation", "decompress", "largestResultMib", 1))) {
      h.send(h.message("{}").withAttachment("in.gz", "application/gzip", gzip(inside)));
      assertThat(h.next("out").attachments().get("in").copyBytes()).isEqualTo(inside);
    }
    try (var h = harness(config("operation", "decompress", "largestResultMib", 1))) {
      h.send(h.message("{}").withAttachment("over.gz", "application/gzip", gzip(over)));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The gzip data in the attachment over.gz decompresses to more than 1.0 MB, the limit set"
                  + " by Largest result (MiB); nothing was decompressed.");
    }
  }

  /** Zeros compress about 1,030 to 1 at the best level: past the guard. Text compresses far less. */
  @Test
  void dataThatDecompressesToMoreThan1000TimesItsSizeIsRefused() throws Exception {
    byte[] zeros = new byte[8 * (int) Sizes.MIB];
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    try (GZIPOutputStream z = new GZIPOutputStream(b) {
          {
            def.setLevel(9);
          }
        }) {
      z.write(zeros);
    }
    assertThat(zeros.length / b.size()).isGreaterThan(1000);
    try (var h = harness(config("operation", "decompress"))) {
      h.send(h.message("{}").withAttachment("z.gz", "application/gzip", b.toByteArray()));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The gzip data in the attachment z.gz decompresses to more than 1,000 times its"
                  + " compressed size, which no real data does: it was refused, and nothing more"
                  + " was decompressed.");
    }
    byte[] text = utf8("a,b,c\n".repeat(100_000));
    try (var h = harness(config("operation", "decompress"))) {
      h.send(h.message("{}").withAttachment("t.gz", "application/gzip", gzip(text)));
      assertThat(h.next("out").attachments().get("t").copyBytes()).isEqualTo(text);
    }
  }

  /**
   * Asked for as text, the gzip is decompressed twice (to count, then to build) with the same
   * limits and words as for bytes, and the text is the same as from its bytes.
   */
  @Test
  void asTextTheSameLimitsAndWordsApplyAndTheTextIsTheSame() throws Exception {
    String text = "caf\u00e9 \u20ac \uD83D\uDE00 line\n".repeat(40_000);
    try (var h = harness(config("operation", "decompress", "output", "text", "resultPath", "payload.text"))) {
      h.send(h.message("{}").withAttachment("t.gz", "application/gzip", gzip(utf8(text))));
      assertThat(h.next("out").payload().get("text").asString()).isEqualTo(text);
    }
    String latin1 = "caf\u00e9 line\n".repeat(40_000);
    try (var h = harness(config("operation", "decompress", "output", "text", "resultPath", "payload.text"))) {
      h.send(h.message("{}").withAttachment("l.gz", "application/gzip", gzip(utf8(latin1))));
      assertThat(h.next("out").payload().get("text").asString()).isEqualTo(latin1);
    }
    try (var h = harness(config("operation", "decompress", "output", "text", "largestResultMib", 1))) {
      h.send(h.message("{}").withAttachment("over.gz", "application/gzip", gzip(utf8("x".repeat((int) Sizes.MIB + 1)))));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The gzip data in the attachment over.gz decompresses to more than 1.0 MB, the limit set"
                  + " by Largest result (MiB); nothing was decompressed.");
    }
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    try (GZIPOutputStream z = new GZIPOutputStream(b) {
          {
            def.setLevel(9);
          }
        }) {
      z.write(new byte[8 * (int) Sizes.MIB]);
    }
    try (var h = harness(config("operation", "decompress", "output", "text"))) {
      h.send(h.message("{}").withAttachment("z.gz", "application/gzip", b.toByteArray()));
      assertThat(h.nextError().error().what()).startsWith("The gzip data in the attachment z.gz decompresses to more than 1,000 times");
    }
    byte[] gz = gzip(utf8("the data as it was"));
    gz[gz.length - 8] ^= 1;
    try (var h = harness(config("operation", "decompress", "output", "text"))) {
      h.send(h.message("{}").withAttachment("a.gz", "application/gzip", gz));
      assertThat(h.nextError().error().what())
          .startsWith("The gzip data in the attachment a.gz is damaged and cannot be decompressed (");
    }
  }

  @Test
  void dataThatIsNotUtf8AskedForAsTextIsRefusedInWords() throws Exception {
    try (var h = harness(config("operation", "decompress", "output", "text"))) {
      h.send(h.message("{}").withAttachment("b.gz", "application/gzip", gzip(new byte[] {(byte) 0xff, (byte) 0xfe})));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The decompressed data of the attachment b.gz is not valid UTF-8 text: set Output to"
                  + " attachment to get it as it is.");
    }
  }

  @Test
  void aResultNameTakenByAnotherAttachmentIsRefused() throws Exception {
    try (var h = harness(config("attachmentName", "a", "resultName", "b"))) {
      h.send(h.message("{}").withAttachment("a", "text/plain", utf8("a")).withAttachment("b", "text/plain", utf8("b")));
      assertThat(h.nextError().error().what()).isEqualTo("The message already has an attachment named 'b': set Result name to another name.");
    }
  }

  // ------------------------------------------------------------- settings

  @Test
  void wrongSettingsAreProblemsInWords() {
    var node = new Compress();
    assertThat(node.validate(cfg("operation", "zip"), null)).extracting(p -> p.field() + ": " + p.message())
        .contains("operation: Choose compress or decompress.");
    assertThat(node.validate(cfg("level", 0), null)).extracting(p -> p.message()).contains("Level is 1 to 9.");
    assertThat(node.validate(cfg("level", 10), null)).extracting(p -> p.message()).contains("Level is 1 to 9.");
    assertThat(node.validate(cfg("operation", "decompress", "largestResultMib", 257), null))
        .extracting(p -> p.message())
        .contains("Largest result is 1 to 256 MB.");
    assertThat(node.validate(cfg("output", "text", "resultPath", "attachments.x"), null))
        .extracting(p -> p.message())
        .contains("Only payload, tags and priority can be written: attachments.x");
    assertThat(node.validate(cfg("resultName", "../x.gz"), null)).extracting(p -> p.field()).contains("resultName");
    assertThat(node.validate(cfg(), null)).isEmpty();
    assertThat(node.validate(cfg("operation", "decompress", "largestResultMib", 256, "level", 9), null)).isEmpty();
  }

  static Compress.Config cfg(Object... kv) {
    return StreamFlows.JSON.convertValue(config(kv), Compress.Config.class);
  }

  @Test
  void theNodeTypeIsDescribedAndEveryFieldHasHelp() {
    try (Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(Compress.class).build()) {
      engine.start();
      NodeTypeInfo t =
          engine.monitor().nodeTypes().stream().filter(x -> x.id().equals("compress")).findFirst().orElseThrow();
      assertThat(t.description()).contains("1,000 times").contains("16 MiB").contains("safe to simulate");
      assertThat(t.fields()).allSatisfy(f -> assertThat(f.help()).isNotBlank());
    }
  }

  @Test
  void simulatingWorksAsARealRunBecauseNothingOutsideChanges() {
    var r = NodeTester.run(Compress.class, "{\"input\":\"text\",\"output\":\"text\"}", "\"hi\"");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).hasSize(1);
  }

  @Test
  void theDefaultsAreAccepted() {
    for (Map<String, Object> ok :
        List.of(config(), config("operation", "decompress"), config("input", "text", "output", "text"))) {
      try (var h = harness(ok)) {
        assertThat(h.outputNames()).contains("out");
      }
    }
  }
}
