// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.HashSupport.hex;
import static com.modcron.nodes.standard.HashSupport.run;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Known-answer tests: the NIST (FIPS 180) digests, the RFC 1321 MD5 suite and the RFC 4231 HMAC
 * vectors, through the node.
 */
class HashKnownAnswerTest {
  static final String ABC = "abc";
  static final String TWO_BLOCKS_448 = "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";
  static final String TWO_BLOCKS_896 =
      "abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu";

  String digest(String algorithm, String text) throws Exception {
    Message m =
        run(
            Map.of("operation", "hash", "hashAlgorithm", algorithm, "property", "payload.v"),
            "{\"v\":" + TestMessage.JSON.writeValueAsString(text) + "}");
    return m.payload().asString();
  }

  @Test
  void sha1MatchesFips180() throws Exception {
    assertThat(digest("SHA-1", ABC)).isEqualTo("a9993e364706816aba3e25717850c26c9cd0d89d");
    assertThat(digest("SHA-1", TWO_BLOCKS_448))
        .isEqualTo("84983e441c3bd26ebaae4aa1f95129e5e54670f1");
    assertThat(digest("SHA-1", "")).isEqualTo("da39a3ee5e6b4b0d3255bfef95601890afd80709");
  }

  @Test
  void sha256MatchesFips180() throws Exception {
    assertThat(digest("SHA-256", ABC))
        .isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    assertThat(digest("SHA-256", TWO_BLOCKS_448))
        .isEqualTo("248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
    assertThat(digest("SHA-256", ""))
        .isEqualTo("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  }

  @Test
  void sha256IsTheDefault() throws Exception {
    Message m = run(Map.of("property", "payload.v"), "{\"v\":\"abc\"}");
    assertThat(m.payload().asString())
        .isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  }

  @Test
  void sha384MatchesFips180() throws Exception {
    assertThat(digest("SHA-384", ABC))
        .isEqualTo(
            "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed"
                + "8086072ba1e7cc2358baeca134c825a7");
    assertThat(digest("SHA-384", TWO_BLOCKS_896))
        .isEqualTo(
            "09330c33f71147e83d192fc782cd1b4753111b173b3b05d22fa08086e3b0f712"
                + "fcc7c71a557e2db966c3e9fa91746039");
  }

  @Test
  void sha512MatchesFips180() throws Exception {
    assertThat(digest("SHA-512", ABC))
        .isEqualTo(
            "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a"
                + "2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f");
    assertThat(digest("SHA-512", TWO_BLOCKS_896))
        .isEqualTo(
            "8e959b75dae313da8cf4f72814fc143f8f7779c6eb9f7fa17299aeadb6889018"
                + "501d289e4900f7e4331b99dec4b5433ac7d329eeb6dd26545e96e55b874be909");
  }

  @Test
  void aMillionAs() throws Exception {
    String million = "a".repeat(1_000_000);
    assertThat(digest("SHA-1", million)).isEqualTo("34aa973cd4c4daa4f61eeb2bdbad27316534016f");
    assertThat(digest("SHA-256", million))
        .isEqualTo("cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
  }

  @Test
  void md5MatchesRfc1321() throws Exception {
    assertThat(digest("MD5", "")).isEqualTo("d41d8cd98f00b204e9800998ecf8427e");
    assertThat(digest("MD5", "a")).isEqualTo("0cc175b9c0f1b6a831c399e269772661");
    assertThat(digest("MD5", "abc")).isEqualTo("900150983cd24fb0d6963f7d28e17f72");
    assertThat(digest("MD5", "message digest")).isEqualTo("f96b697d7cb7938d525a2f31aaf161d0");
    assertThat(digest("MD5", "abcdefghijklmnopqrstuvwxyz"))
        .isEqualTo("c3fcd3d76192e4007dfb496cca67e13b");
    assertThat(digest("MD5", "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"))
        .isEqualTo("d174ab98d277d9f5a5611c2c9f419d9f");
    assertThat(
            digest(
                "MD5",
                "12345678901234567890123456789012345678901234567890123456789012345678901234567890"))
        .isEqualTo("57edf4a22be3c955ac49da2e2107b67a");
  }

  @Test
  void anAttachmentIsHashedByItsBytes() throws Exception {
    byte[] bytes = {0, 1, 2, (byte) 0xff, (byte) 0xfe};
    Message in = TestMessage.of("{}").withAttachment("f.bin", "application/octet-stream", bytes);
    Message out =
        run(
            Map.of("operation", "hash", "attachmentName", "f.bin", "output", "base64"),
            in,
            null,
            HashSupport.NOW);
    byte[] expected = java.security.MessageDigest.getInstance("SHA-256").digest(bytes);
    assertThat(out.payload().asString()).isEqualTo(Base64.getEncoder().encodeToString(expected));
  }

  @Test
  void theEncodingTurnsTextIntoBytes() throws Exception {
    Message a = run(Map.of("property", "payload.v", "output", "hex"), "{\"v\":\"é\"}");
    Message b =
        run(
            Map.of("property", "payload.v", "output", "hex", "encoding", "ISO-8859-1"),
            "{\"v\":\"é\"}");
    byte[] latin1 = {(byte) 0xe9};
    assertThat(a.payload().asString())
        .isEqualTo(
            HexFormat.of()
                .formatHex(
                    java.security.MessageDigest.getInstance("SHA-256")
                        .digest("é".getBytes(StandardCharsets.UTF_8))));
    assertThat(b.payload().asString())
        .isEqualTo(
            HexFormat.of()
                .formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(latin1)));
    assertThat(a.payload().asString()).isNotEqualTo(b.payload().asString());
  }

  // ---- RFC 4231

  @Test
  void hmacMatchesRfc4231() throws Exception {
    for (RfcVectors.Hmac v : RfcVectors.RFC_4231) {
      // The data is binary in some cases: send it as an attachment, which is hashed byte for byte.
      Message in =
          TestMessage.of("{}")
              .withAttachment("d", "application/octet-stream", HexFormat.of().parseHex(v.data()));
      Object[][] expected = {
        {"SHA-256", v.sha256()}, {"SHA-384", v.sha384()}, {"SHA-512", v.sha512()}
      };
      for (Object[] e : expected) {
        Message out =
            run(
                Map.of("operation", "hmac", "hashAlgorithm", e[0], "attachmentName", "d"),
                in,
                hex(v.key()),
                HashSupport.NOW);
        String got = out.payload().asString();
        if (v.testCase() == 5) {
          // Test case 5 gives the output cut to 128 bits.
          assertThat(got).as("case 5 " + e[0]).startsWith((String) e[1]);
        } else {
          assertThat(got).as("case " + v.testCase() + " " + e[0]).isEqualTo(e[1]);
        }
      }
    }
  }

  @Test
  void hmacWithTextKeyAndText() throws Exception {
    // RFC 4231 test case 2: "Jefe" and "what do ya want for nothing?"
    Message out =
        run(
            Map.of("operation", "hmac", "property", "payload.v"),
            "{\"v\":\"what do ya want for nothing?\"}",
            HashSupport.text("Jefe"),
            HashSupport.NOW);
    assertThat(out.payload().asString())
        .isEqualTo("5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
  }

  @Test
  void hmacCompareGivesValidTrueOrFalse() throws Exception {
    var key = HashSupport.text("Jefe");
    String mac = "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843";
    Map<String, Object> config =
        Map.of("operation", "hmac", "property", "payload.v", "compareWith", "payload.mac");
    String data = "\"v\":\"what do ya want for nothing?\"";

    Message good = run(config, "{" + data + ",\"mac\":\"" + mac + "\"}", key, HashSupport.NOW);
    assertThat(good.payload().toString()).isEqualTo("{\"valid\":true}");

    Message upper =
        run(config, "{" + data + ",\"mac\":\"" + mac.toUpperCase() + "\"}", key, HashSupport.NOW);
    assertThat(upper.payload().get("valid").asBoolean()).isTrue();

    String oneOff = mac.substring(0, 63) + "4";
    Message bad = run(config, "{" + data + ",\"mac\":\"" + oneOff + "\"}", key, HashSupport.NOW);
    assertThat(bad.payload().toString()).isEqualTo("{\"valid\":false}");

    Message shorter = run(config, "{" + data + ",\"mac\":\"5bdc\"}", key, HashSupport.NOW);
    assertThat(shorter.payload().get("valid").asBoolean()).isFalse();

    Message notHex = run(config, "{" + data + ",\"mac\":\"zz\"}", key, HashSupport.NOW);
    assertThat(notHex.payload().get("valid").asBoolean()).isFalse();
  }

  @Test
  void hmacCompareInBase64() throws Exception {
    var key = HashSupport.text("Jefe");
    String mac =
        Base64.getEncoder()
            .encodeToString(
                HexFormat.of()
                    .parseHex("5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"));
    Message out =
        run(
            Map.of(
                "operation", "hmac",
                "property", "payload.v",
                "output", "base64",
                "compareWith", "payload.mac"),
            "{\"v\":\"what do ya want for nothing?\",\"mac\":\"" + mac + "\"}",
            key,
            HashSupport.NOW);
    assertThat(out.payload().get("valid").asBoolean()).isTrue();
  }
}
