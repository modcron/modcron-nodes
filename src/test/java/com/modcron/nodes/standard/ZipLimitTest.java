// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Limit tests of the Zip node: each one is a small, plain archive just past one limit, and the node
 * refuses it in words, naming the entry and the limit, and emits nothing.
 */
class ZipLimitTest {
  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static Message withZip(NodeHarness h, byte[] zip) {
    return h.message("{}").withAttachment("in.zip", "application/zip", zip);
  }

  /** What the node says about an archive it refuses; also checks that nothing was emitted. */
  static String refused(Map<String, Object> config, byte[] zip) {
    try (NodeHarness h = NodeHarness.of(Zip.class).config(config).start()) {
      h.send(withZip(h, zip));
      String what = h.nextError().error().what();
      assertThat(h.received("out")).as("nothing is emitted").isEmpty();
      return what;
    }
  }

  static Message unpacked(Map<String, Object> config, byte[] zip) {
    try (NodeHarness h = NodeHarness.of(Zip.class).config(config).start()) {
      h.send(withZip(h, zip));
      return h.next("out");
    }
  }

  // ------------------------------------------------------------- entries

  static byte[] emptyEntries(int n) {
    Map<String, byte[]> m = new LinkedHashMap<>();
    for (int i = 0; i < n; i++) m.put("e" + i, new byte[0]);
    return ZipArchives.zip(m);
  }

  @Test
  void limitTestOneEntryPastTenThousandIsRefusedAndTenThousandIsNot() {
    assertThat(refused(config("operation", "unzip"), emptyEntries(10_001)))
        .isEqualTo(
            "The zip has more than 10,000 entries, which is the limit; nothing was unpacked."
                + " (attachment in.zip)");
    // exactly at the limit is read; nothing matches the glob, so nothing is kept
    Message m =
        unpacked(config("operation", "unzip", "entriesMatching", "nothing-like-this"), emptyEntries(10_000));
    assertThat(m.attachments()).isEmpty();
    assertThat(m.payload().get("entries")).isEmpty();
  }

  // ------------------------------------------------------------- one entry

  @Test
  void limitTestOneEntryOneByteOver64MiBIsRefused() {
    byte[] zip = ZipArchives.zip("big.bin", ZipArchives.plain(64 * Sizes.MIB + 1));
    assertThat(zip.length).as("a small archive").isLessThan(2 * (int) Sizes.MIB);
    assertThat(refused(config("operation", "unzip", "maxUnpackedMib", 256), zip))
        .isEqualTo(
            "Entry 'big.bin' unpacks to more than 64 MiB, which is the limit for one entry;"
                + " nothing was unpacked. (attachment in.zip)");
  }

  // ------------------------------------------------------------- everything unpacked

  @Test
  void limitTestTwoEntriesPast32MiBTogetherNameTheSettingThatRaisesIt() {
    Map<String, byte[]> m = new LinkedHashMap<>();
    m.put("a.bin", ZipArchives.plain(16 * Sizes.MIB));
    m.put("b.bin", ZipArchives.plain(16 * Sizes.MIB + 1));
    byte[] zip = ZipArchives.zip(m);
    assertThat(zip.length).as("a small archive").isLessThan(3 * (int) Sizes.MIB);
    assertThat(refused(config("operation", "unzip"), zip))
        .isEqualTo(
            "The zip unpacks to more than 32 MiB (reached at entry 'b.bin'), which is the limit"
                + " set by Max unpacked size: raise it (up to 256 MiB) if you expect this; nothing"
                + " was unpacked. (attachment in.zip)");
  }

  /** The default is 32 MiB, and the help tells what a 128 MB server does with a result that large. */
  @Test
  void theMaxUnpackedSizeHelpSaysWhatASmallServerRefuses() {
    var field =
        java.util.Arrays.stream(Zip.Config.class.getRecordComponents())
            .filter(r -> r.getName().equals("maxUnpackedMib"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class);
    assertThat(field.help())
        .contains("128 MB server a result over about 28 MiB is refused")
        .contains("grows with the server's memory");
  }

  @Test
  void limitTestMaxUnpackedSizeSetToOneMiBAcceptsOneMiBAndRefusesOneByteMore() {
    Map<String, Object> cfg = config("operation", "unzip", "maxUnpackedMib", 1);
    Map<String, byte[]> half = new LinkedHashMap<>();
    half.put("a", ZipArchives.plain(Sizes.MIB / 2));
    half.put("b", ZipArchives.plain(Sizes.MIB / 2));
    Message ok = unpacked(cfg, ZipArchives.zip(half));
    assertThat(ok.attachments()).containsOnlyKeys("a", "b");

    half.put("c", new byte[] {1});
    assertThat(refused(cfg, ZipArchives.zip(half)))
        .isEqualTo(
            "The zip unpacks to more than 1 MiB (reached at entry 'c'), which is the limit set"
                + " by Max unpacked size: raise it (up to 256 MiB) if you expect this; nothing was"
                + " unpacked. (attachment in.zip)");
    // the same archive, with the setting raised, is read
    cfg.put("maxUnpackedMib", 2);
    assertThat(unpacked(cfg, ZipArchives.zip(half)).attachments()).containsOnlyKeys("a", "b", "c");
  }

  @Test
  void limitTestAnEntryThatTheGlobLeavesOutStillCountsAgainstTheTotal() {
    Map<String, byte[]> m = new LinkedHashMap<>();
    m.put("skipped.bin", ZipArchives.plain(Sizes.MIB + 1));
    m.put("wanted.txt", new byte[] {1});
    assertThat(refused(config("operation", "unzip", "maxUnpackedMib", 1, "entriesMatching", "*.txt"), ZipArchives.zip(m)))
        .contains("more than 1 MiB (reached at entry 'skipped.bin')");
  }

  // ------------------------------------------------------------- ratio

  /** The smallest run of zeros that packs to under a hundredth of its size. */
  static int firstPastTheRatio() {
    for (int n = 1; ; n++) if (n > 100L * ZipArchives.packedZeros(n)) return n;
  }

  @Test
  void limitTestAnEntryJustPast100To1IsRefusedAndOneByteLessIsNot() {
    int past = firstPastTheRatio();
    assertThat(past).as("a tiny archive").isLessThan(10_000);
    String words =
        "Entry 'zeros' unpacks to more than 100 times its packed size (the limit is 100:1 for one"
            + " entry); nothing was unpacked. (attachment in.zip)";
    assertThat(refused(config("operation", "unzip"), ZipArchives.zip("zeros", new byte[past])))
        .isEqualTo(words);
    Message m = unpacked(config("operation", "unzip"), ZipArchives.zip("zeros", new byte[past - 1]));
    assertThat(m.attachments().get("zeros").size()).isEqualTo(past - 1);
  }

  @Test
  void limitTestALargeEntryOfZerosIsRefusedForItsRatio() {
    // 4 MiB of zeros packs to about 4 KiB: refused while it is read, long before 64 MiB
    assertThat(refused(config("operation", "unzip"), ZipArchives.zip("zeros", new byte[4 << 20])))
        .contains("Entry 'zeros' unpacks to more than 100 times its packed size");
  }

  @Test
  void limitTestAGzipJustPast100To1IsRefusedAndOneByteLessIsNot() {
    int past = 1;
    while (past <= 100L * ZipArchives.gzip(new byte[past]).length) past++;
    Map<String, Object> cfg = config("operation", "gunzip");
    try (NodeHarness h = NodeHarness.of(Zip.class).config(cfg).start()) {
      h.send(h.message("{}").withAttachment("z.gz", "application/gzip", ZipArchives.gzip(new byte[past])));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The gzip data unpacks to more than 100 times its packed size (the limit is 100:1);"
                  + " nothing was unpacked. (attachment z.gz)");
      h.send(h.message("{}").withAttachment("z.gz", "application/gzip", ZipArchives.gzip(new byte[past - 1])));
      assertThat(h.next("out").attachments().get("z").size()).isEqualTo(past - 1);
    }
  }

  @Test
  void limitTestAGzipPast64MiBIsRefusedForTheOneEntryLimit() {
    byte[] gz = ZipArchives.gzip(ZipArchives.plain(64 * Sizes.MIB + 1));
    try (NodeHarness h = NodeHarness.of(Zip.class).config(config("operation", "gunzip", "maxUnpackedMib", 256)).start()) {
      h.send(h.message("{}").withAttachment("big.gz", "application/gzip", gz));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The gzip data unpacks to more than 64 MiB, which is the limit for one unpacked"
                  + " piece; nothing was unpacked. (attachment big.gz)");
    }
  }

  @Test
  void limitTestAGzipPastTheMaxUnpackedSizeNamesTheSetting() {
    byte[] gz = ZipArchives.gzip(ZipArchives.plain(Sizes.MIB + 1));
    try (NodeHarness h = NodeHarness.of(Zip.class).config(config("operation", "gunzip", "maxUnpackedMib", 1)).start()) {
      h.send(h.message("{}").withAttachment("a.gz", "application/gzip", gz));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The gzip data unpacks to more than 1 MiB, which is the limit set by Max unpacked"
                  + " size; nothing was unpacked. (attachment a.gz)");
    }
  }

  // ------------------------------------------------------------- names and encryption

  @Test
  void anEntryNameThatLeavesItsFolderIsRefusedWhateverTheWayOfWritingIt() {
    Map<String, String> names =
        new LinkedHashMap<>(
            Map.of(
                "../evil.txt", "it contains '..'",
                "a/../../evil.txt", "it contains '..'",
                "a\\..\\evil.txt", "it contains '..'",
                "/etc/passwd", "it is an absolute path",
                "\\windows\\system32", "it is an absolute path",
                "C:\\evil.txt", "it starts with a drive letter",
                "d:evil.txt", "it starts with a drive letter"));
    for (var e : names.entrySet()) {
      assertThat(refused(config("operation", "unzip"), ZipArchives.zipOfText("fine.txt", "ok", e.getKey(), "x")))
          .as(e.getKey())
          .isEqualTo(
              "The zip has an entry named '"
                  + e.getKey()
                  + "', which is refused because "
                  + e.getValue()
                  + "; nothing was unpacked. (attachment in.zip)");
    }
  }

  @Test
  void anEntryNamedWithTwoDotsInsideAWordIsFine() {
    Message m = unpacked(config("operation", "unzip"), ZipArchives.zipOfText("a..b/c..d.txt", "ok"));
    assertThat(m.attachments()).containsOnlyKeys("a..b/c..d.txt");
  }

  @Test
  void anEncryptedEntryIsRefusedInWords() {
    byte[] zip = ZipArchives.zipOfText("first.txt", "one", "secret.txt", "two");
    // set the encrypted flag in the local header of the second entry
    int second = indexOf(zip, "secret.txt".getBytes(StandardCharsets.UTF_8)) - 30;
    assertThat(zip[second]).isEqualTo((byte) 'P');
    zip[second + 6] |= 1;
    assertThat(refused(config("operation", "unzip"), zip))
        .isEqualTo(
            "The zip has an encrypted entry after 'first.txt'. Encrypted entries are not supported"
                + " (there is no password setting); nothing was unpacked. (attachment in.zip)");
  }

  static int indexOf(byte[] all, byte[] part) {
    outer:
    for (int i = 0; i + part.length <= all.length; i++) {
      for (int j = 0; j < part.length; j++) if (all[i + j] != part[j]) continue outer;
      return i;
    }
    throw new AssertionError("not found");
  }
}
