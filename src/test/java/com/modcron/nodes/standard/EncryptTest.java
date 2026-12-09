// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.Engine;
import com.modcron.engine.NodeTester;
import com.modcron.engine.NodeTypeInfo;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The Encrypt node on messages, through the node harness. */
class EncryptTest {
  static final String SECRET = Age.newSecretKey();
  static final String PUBLIC = publicOf(SECRET);
  static final String IMPORTED = Age.newSecretKey();

  static String publicOf(String secret) {
    try {
      return Age.publicKeyText(Age.publicKey(Age.parseSecretKey(secret, "k")));
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("keyPair", "mine");
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  /** The node with an Age key pair 'mine' (holding SECRET, generated) and a passphrase 'words'. */
  static NodeHarness harness(Map<String, Object> config) {
    return NodeHarness.of(Encrypt.class)
        .service("mine", new AgeKeyPair(null))
        .ownSecret("mine", AgeKeyPair.NAME, SECRET)
        .service("imported", new AgeKeyPair(IMPORTED))
        .service("empty", new AgeKeyPair(null))
        .service("words", new SecretKey("text", "correct horse battery staple"))
        .config(config)
        .start();
  }

  static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static byte[] decryptWith(String secret, byte[] file) throws Exception {
    return AgeTest.decrypt(file, List.of(new Age.X25519Identity(Age.parseSecretKey(secret, "k"))));
  }

  // ------------------------------------------------------------- key pair

  @Test
  void encryptsAnAttachmentToTheKeyPairAndNamesItAge() throws Exception {
    byte[] data = AgeTest.random(200_000, 1);
    try (var h = harness(config())) {
      h.send(h.message("{\"keep\":1}").withAttachment("report.pdf", "application/pdf", data));
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("report.pdf.age");
      var a = out.attachments().get("report.pdf.age");
      assertThat(a.contentType()).isEqualTo("application/octet-stream");
      assertThat(new String(a.copyBytes(), 0, 21, StandardCharsets.US_ASCII)).isEqualTo("age-encryption.org/v1");
      assertThat(decryptWith(SECRET, a.copyBytes())).isEqualTo(data);
      assertThat(out.payload().get("keep").asInt()).isEqualTo(1);
    }
  }

  @Test
  void decryptsAnAttachmentWithTheKeyPairAndTakesAgeOffItsName() throws Exception {
    byte[] data = AgeTest.random(70_000, 2);
    byte[] file = AgeTest.encrypt(data, List.of(new Age.X25519Recipient(Age.parsePublicKey(PUBLIC))), false);
    try (var h = harness(config("operation", "decrypt"))) {
      h.send(h.message("{}").withAttachment("report.pdf.age", "application/octet-stream", file));
      Message out = h.next("out");
      assertThat(out.attachments()).containsOnlyKeys("report.pdf");
      assertThat(out.attachments().get("report.pdf").copyBytes()).isEqualTo(data);
      assertThat(out.attachments().get("report.pdf").contentType()).isEqualTo("application/pdf");
    }
  }

  @Test
  void armorOnAnAttachmentIsText() throws Exception {
    try (var h = harness(config("armor", "armor"))) {
      h.send(h.message("{}").withAttachment("a.txt", "text/plain", utf8("hello")));
      var a = h.next("out").attachments().get("a.txt.age");
      assertThat(a.contentType()).isEqualTo("text/plain");
      assertThat(new String(a.copyBytes(), StandardCharsets.US_ASCII)).startsWith("-----BEGIN AGE ENCRYPTED FILE-----\n");
      assertThat(decryptWith(SECRET, a.copyBytes())).isEqualTo(utf8("hello"));
    }
  }

  @Test
  void textIsEncryptedToArmorAtTheResultPathAndBack() throws Exception {
    String text = "Grüße 🔐 ".repeat(50);
    String armored;
    try (var h = harness(config("input", "text", "property", "payload.text", "resultPath", "payload.sealed"))) {
      h.send(h.message("{\"text\":\"" + text + "\"}"));
      Message out = h.next("out");
      armored = out.payload().get("sealed").asString();
      assertThat(armored).startsWith("-----BEGIN AGE ENCRYPTED FILE-----");
      assertThat(out.payload().get("text").asString()).isEqualTo(text);
    }
    try (var h = harness(config("operation", "decrypt", "input", "text", "property", "payload.sealed", "resultPath", "payload.back"))) {
      h.send(h.message("{}").withValueAt("payload.sealed", StreamFlows.JSON.getNodeFactory().stringNode(armored)));
      assertThat(h.next("out").payload().get("back").asString()).isEqualTo(text);
    }
  }

  @Test
  void anImportedKeyIsUsedInsteadOfAGeneratedOne() throws Exception {
    try (var h = harness(config("keyPair", "imported"))) {
      h.send(h.message("{}").withAttachment("a", "text/plain", utf8("x")));
      byte[] file = h.next("out").attachments().get("a.age").copyBytes();
      assertThat(decryptWith(IMPORTED, file)).isEqualTo(utf8("x"));
      try (var d = harness(config("operation", "decrypt", "keyPair", "imported"))) {
        d.send(d.message("{}").withAttachment("a.age", "application/octet-stream", file));
        assertThat(d.next("out").attachments().get("a").copyBytes()).isEqualTo(utf8("x"));
      }
    }
  }

  // ------------------------------------------------------------- recipients

  @Test
  void recipientsGivenAsTextOrAtAPathCanEachDecrypt() throws Exception {
    String a = Age.newSecretKey(), b = Age.newSecretKey(), c = Age.newSecretKey();
    var cfg = config("keyPair", "", "recipients", List.of(publicOf(a), "{{payload.keys}}", "{{payload.one}}"));
    try (var h = harness(cfg)) {
      Message in =
          h.message("{\"keys\":[\"" + publicOf(b) + "\"],\"one\":\"" + publicOf(c) + ", " + publicOf(a) + "\"}")
              .withAttachment("d", "text/plain", utf8("for three"));
      h.send(in);
      byte[] file = h.next("out").attachments().get("d.age").copyBytes();
      assertThat(new String(file, StandardCharsets.ISO_8859_1).split("-> X25519 ", -1)).hasSize(4);
      for (String k : List.of(a, b, c)) assertThat(decryptWith(k, file)).isEqualTo(utf8("for three"));
      assertThatThrownBy(() -> decryptWith(SECRET, file)).isInstanceOf(Age.Failed.class);
    }
  }

  @Test
  void aRecipientThatIsNotAPublicKeyIsRefusedInWords() {
    try (var h = harness(config("recipients", List.of("{{payload.k}}")))) {
      h.send(h.message("{\"k\":\"ssh-ed25519 AAAA\"}").withAttachment("d", "text/plain", utf8("x")));
      assertThat(h.nextError().error().what()).isEqualTo("'ssh-ed25519' is not an age public key: it is not of the form name1data.");
    }
  }

  // ------------------------------------------------------------- passphrase

  @Test
  void aPassphraseRoundTripsWithTheWorkFactorSet() throws Exception {
    byte[] file;
    try (var h = harness(config("keyFrom", "passphrase", "passphrase", "words", "workFactor", 12))) {
      h.send(h.message("{}").withAttachment("a", "text/plain", utf8("secret things")));
      file = h.next("out").attachments().get("a.age").copyBytes();
      assertThat(new String(file, 0, 70, StandardCharsets.ISO_8859_1)).contains("-> scrypt ").contains(" 12\n");
    }
    try (var h = harness(config("operation", "decrypt", "keyFrom", "passphrase", "passphrase", "words"))) {
      h.send(h.message("{}").withAttachment("a.age", "application/octet-stream", file));
      assertThat(h.next("out").attachments().get("a").copyBytes()).isEqualTo(utf8("secret things"));
    }
  }

  @Test
  void aWorkFactorAboveLargestIsRefusedInWords() throws Exception {
    byte[] file = AgeTest.encrypt(utf8("x"), List.of(new Age.ScryptRecipient(utf8("correct horse battery staple"), 14, AgeTest.NO_COUNT)), false);
    try (var h = harness(config("operation", "decrypt", "keyFrom", "passphrase", "passphrase", "words", "largestWorkFactor", 13))) {
      h.send(h.message("{}").withAttachment("a.age", "application/octet-stream", file));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The passphrase's work factor is 2^14, above the limit of 2^13 set by Largest work factor: it was"
                  + " refused, as age does (scrypt would need 16 MiB of memory) (the attachment a.age).");
    }
  }

  // ------------------------------------------------------------- wrong content, in words

  @Test
  void dataForAnotherKeyIsSaidSo() throws Exception {
    byte[] file = AgeTest.encrypt(utf8("x"), List.of(new Age.X25519Recipient(Age.parsePublicKey(publicOf(Age.newSecretKey())))), false);
    try (var h = harness(config("operation", "decrypt"))) {
      h.send(h.message("{}").withAttachment("a.age", "application/octet-stream", file));
      assertThat(h.nextError().error().what())
          .isEqualTo("This was encrypted for another key: none of the keys or passphrases given opens it (the attachment a.age).");
    }
  }

  @Test
  void aChangedChunkIsSaidSo() throws Exception {
    byte[] file = AgeTest.encrypt(AgeTest.random(1000, 3), List.of(new Age.X25519Recipient(Age.parsePublicKey(PUBLIC))), false);
    file[file.length - 20] ^= 1;
    try (var h = harness(config("operation", "decrypt"))) {
      h.send(h.message("{}").withAttachment("a.age", "application/octet-stream", file));
      assertThat(h.nextError().error().what())
          .isEqualTo("The data was changed or cut short: chunk 1 fails its check (the attachment a.age).");
    }
  }

  @Test
  void dataThatIsNotAgeIsSaidSo() {
    try (var h = harness(config("operation", "decrypt"))) {
      h.send(h.message("{}").withAttachment("a.age", "application/pdf", utf8("%PDF-1.7")));
      assertThat(h.nextError().error().what())
          .isEqualTo("This is not age-encrypted data: it does not start as age data does (the attachment a.age).");
    }
  }

  @Test
  void aKeyPairWithNoKeyYetSaysToGenerateOne() {
    try (var h = harness(config("keyPair", "empty"))) {
      assertThat(h.awaitAlarm()).isNotNull();
      h.send(h.message("{}").withAttachment("a", "text/plain", utf8("x")));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The Age key pair 'empty' has no key yet: in Operate, right-click this node › Generate key, or"
                  + " import one in the service.");
    }
  }

  @Test
  void decryptedDataAskedForAsTextThatIsNotUtf8IsSaidSo() throws Exception {
    byte[] file = AgeTest.encrypt(new byte[] {(byte) 0xff}, List.of(new Age.X25519Recipient(Age.parsePublicKey(PUBLIC))), true);
    try (var h = harness(config("operation", "decrypt", "input", "text"))) {
      h.send(h.message("{}").withValueAt("payload", StreamFlows.JSON.getNodeFactory().stringNode(new String(file, StandardCharsets.US_ASCII))));
      assertThat(h.nextError().error().what())
          .isEqualTo("The decrypted data of the text at payload is not valid UTF-8 text: set Input to attachment to get it as it is.");
    }
  }

  @Test
  void noSecretIsEverInTheLogOrAnError() throws Exception {
    try (var h = harness(config("keyFrom", "passphrase", "passphrase", "words", "workFactor", 10))) {
      h.send(h.message("{}").withAttachment("a", "text/plain", utf8("x")));
      h.next("out");
      h.send(h.message("{}"));
      String all = String.join("\n", h.log()) + h.nextError().error().what();
      assertThat(all).doesNotContain("correct horse").doesNotContain(SECRET);
    }
  }

  // ------------------------------------------------------------- actions

  @Test
  void generateKeyKeepsANewKeyAndLogsItsPublicKeyOnly() throws Exception {
    try (var h = harness(config("keyPair", "empty"))) {
      h.action("generate-key");
      String kept = h.ownSecrets("empty").get(AgeKeyPair.NAME);
      assertThat(kept).startsWith("AGE-SECRET-KEY-1");
      String log = String.join("\n", h.log());
      assertThat(log).contains("Generated a key of Age key pair 'empty'. Its public key, for whoever encrypts for you: " + publicOf(kept));
      assertThat(log).doesNotContain(kept);
      // a second Generate is refused: Replace key makes a new one
      assertThatThrownBy(() -> h.action("generate-key")).hasMessageContaining("has a key already");
      h.action("replace-key");
      assertThat(h.ownSecrets("empty").get(AgeKeyPair.NAME)).isNotEqualTo(kept);
      h.action("show-public-key");
      assertThat(String.join("\n", h.log())).contains("The public key of Age key pair 'empty': " + publicOf(h.ownSecrets("empty").get(AgeKeyPair.NAME)));
    }
  }

  @Test
  void twoGenerateKeyClicksAtOnceMakeOneKeyAndLogIt() throws Exception {
    try (var h = harness(config("keyPair", "empty"))) {
      List<Throwable> refused = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
      Thread a = Thread.ofPlatform().start(() -> { try { h.action("generate-key"); } catch (Throwable t) { refused.add(t); } });
      Thread b = Thread.ofPlatform().start(() -> { try { h.action("generate-key"); } catch (Throwable t) { refused.add(t); } });
      a.join();
      b.join();
      assertThat(refused).hasSize(1);
      String kept = h.ownSecrets("empty").get(AgeKeyPair.NAME);
      assertThat(String.join("\n", h.log())).contains(publicOf(kept));
    }
  }

  @Test
  void generateKeyIsRefusedForAnImportedKey() {
    try (var h = harness(config("keyPair", "imported"))) {
      assertThatThrownBy(() -> h.action("generate-key")).hasMessageContaining("uses an imported key");
    }
  }

  // ------------------------------------------------------------- settings

  static Encrypt.Config cfg(Object... kv) {
    return StreamFlows.JSON.convertValue(config(kv), Encrypt.Config.class);
  }

  @Test
  void wrongSettingsAreProblemsInWords() {
    var node = new Encrypt();
    assertThat(node.validate(cfg(), null)).isEmpty();
    assertThat(node.validate(cfg("keyPair", ""), null)).extracting(p -> p.message())
        .contains("Choose an Age key pair, or give public keys in Recipients.");
    assertThat(node.validate(cfg("keyPair", "", "recipients", List.of(PUBLIC)), null)).isEmpty();
    assertThat(node.validate(cfg("recipients", List.of("age1nope")), null)).extracting(p -> p.field()).contains("recipients");
    assertThat(node.validate(cfg("keyFrom", "passphrase", "passphrase", "words", "recipients", List.of(PUBLIC)), null))
        .extracting(p -> p.field())
        .contains("recipients");
    assertThat(node.validate(cfg("keyFrom", "passphrase", "passphrase", "words", "workFactor", 21), null))
        .extracting(p -> p.message())
        .contains("The work factor is 10 to 20.");
    assertThat(node.validate(cfg("operation", "zip"), null)).extracting(p -> p.message()).contains("Choose encrypt or decrypt.");
  }

  /** A warning, never an error, when scrypt at the chosen factor needs more than the server gives. */
  @Test
  void aWorkFactorPastTheServersWorkingMemoryIsAWarning() {
    var node = new Encrypt();
    var server16 = CapacityWarningTest.server(16L << 20);
    var encrypt18 = node.validate(cfg("keyFrom", "passphrase", "passphrase", "words", "workFactor", 18), server16);
    assertThat(encrypt18).hasSize(1);
    assertThat(encrypt18.getFirst().severity().name()).isEqualTo("WARNING");
    assertThat(encrypt18.getFirst().field()).isEqualTo("workFactor");
    assertThat(encrypt18.getFirst().message()).startsWith("scrypt at 2^18 needs 256 MiB, more than the 16 MiB of working memory");
    assertThat(node.validate(cfg("keyFrom", "passphrase", "passphrase", "words", "workFactor", 13), server16)).isEmpty();
    var decrypt = node.validate(cfg("operation", "decrypt", "keyFrom", "passphrase", "passphrase", "words"), server16);
    assertThat(decrypt).extracting(p -> p.field()).containsExactly("largestWorkFactor");
    assertThat(node.validate(cfg("operation", "decrypt", "keyFrom", "passphrase", "passphrase", "words"), CapacityWarningTest.server(0))).isEmpty();
    assertThat(node.validate(cfg(), server16)).isEmpty();
  }

  @Test
  void theNodeTypeIsDescribedAndEveryFieldHasHelp() {
    try (Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(Encrypt.class, AgeKeyPair.class, SecretKey.class).build()) {
      engine.start();
      NodeTypeInfo t = engine.monitor().nodeTypes().stream().filter(x -> x.id().equals("encrypt")).findFirst().orElseThrow();
      assertThat(t.description()).contains("age-encryption.org/v1").contains("safe to simulate").contains("never ends it cleanly");
      assertThat(t.fields()).allSatisfy(f -> assertThat(f.help()).isNotBlank());
      assertThat(t.controlActions()).extracting(a -> a.name()).contains("generate-key", "replace-key", "show-public-key");
    }
  }

  @Test
  void simulatingWorksAsARealRunAndGeneratesNoKey() {
    var r =
        NodeTester.run(
            Encrypt.class,
            "{\"keyPair\":\"\",\"recipients\":[\"" + PUBLIC + "\"],\"input\":\"text\"}",
            "\"hi\"");
    assertThat(r.error()).isNull();
    assertThat(r.toString()).contains("BEGIN AGE ENCRYPTED FILE");
  }

  @Test
  void aSecretKeyServiceOfKindPemIsNotAPassphrase() {
    try (var h =
        NodeHarness.of(Encrypt.class)
            .service("pem", new SecretKey("pem", "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----"))
            .config(config("keyFrom", "passphrase", "passphrase", "pem"))
            .start()) {
      h.send(h.message("{}").withAttachment("a", "text/plain", utf8("x")));
      assertThat(h.nextError().error().what()).startsWith("This needs a shared secret, but the Secret key is of kind pem");
    }
  }
}
