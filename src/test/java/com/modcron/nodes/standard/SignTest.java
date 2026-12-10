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
import tools.jackson.databind.JsonNode;

/** The Sign node on messages, through the node harness. */
class SignTest {
  static final SigningKeys.Pair ED = SigningKeys.generate(SigningKeys.ED25519);
  static final SigningKeys.Pair RSA = SigningKeys.generate(SigningKeys.RSA);
  static final SigningKeys.Pair OTHER = SigningKeys.generate(SigningKeys.ED25519);

  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("signingKey", "ed");
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  /** Services: 'ed' (a generated Ed25519 key), 'rsa' (an imported RSA key), 'empty' (no key yet). */
  static NodeHarness harness(Map<String, Object> config) {
    return NodeHarness.of(Sign.class)
        .service("ed", new SigningKey("ed25519", null))
        .ownSecret("ed", SigningKey.NAME, SigningKeys.privatePem(ED.privateKey()))
        .service("rsa", new SigningKey("rsa", SigningKeys.privatePem(RSA.privateKey())))
        .service("empty", new SigningKey("ed25519", null))
        .service("empty-rsa", new SigningKey("rsa", null))
        .config(config)
        .start();
  }

  /** Signs {@code text} with the config and returns the message with the signature. */
  static Message signed(Map<String, Object> config, String text) {
    try (var h = harness(config)) {
      h.send(h.message("{\"text\":" + StreamFlows.JSON.getNodeFactory().stringNode(text) + "}"));
      return h.next("out");
    }
  }

  static JsonNode verdict(Map<String, Object> config, String text, String signature) {
    try (var h = harness(config)) {
      var f = StreamFlows.JSON.getNodeFactory();
      h.send(h.message("{\"text\":" + f.stringNode(text) + ",\"signature\":" + f.stringNode(signature) + "}"));
      return h.next("out").payload().get("verified");
    }
  }

  /**
   * A large text, beyond Latin-1 and with pairs of surrogates, is signed as its UTF-8 (fed a piece
   * at a time, or for Ed25519 raw made in an exact array): each signature checks against the UTF-8
   * bytes, and the node checks it back.
   */
  @Test
  void aLargeTextIsSignedAsItsUtf8InEveryFormat() throws Exception {
    String text = "caf\u00e9 \u20ac \uD83D\uDE00 \n".repeat(Sign.SMALL);
    byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
    for (String key : List.of("ed", "rsa"))
      for (String format : List.of("raw", "ssh")) {
        String sig = signed(config("signingKey", key, "format", format), text).payload().get("signature").asString();
        var pub = (key.equals("ed") ? ED : RSA).publicKey();
        Signatures.Verdict direct =
            format.equals("ssh") ? Signatures.verifySsh(pub, utf8, sig, "file") : Signatures.verifyRaw(pub, utf8, sig);
        assertThat(direct.valid()).as(key + " " + format).isTrue();
        assertThat(verdict(config("signingKey", key, "format", format, "operation", "verify"), text, sig).get("valid").asBoolean())
            .as(key + " " + format)
            .isTrue();
      }
  }

  @Test
  void anEd25519RawSignatureIsBase64Of64BytesAndChecks() {
    String sig = signed(config(), "pay 100 to Ann").payload().get("signature").asString();
    assertThat(java.util.Base64.getDecoder().decode(sig)).hasSize(64);
    JsonNode v = verdict(config("operation", "verify"), "pay 100 to Ann", sig);
    assertThat(v.get("valid").asBoolean()).isTrue();
    assertThat(v.get("reason").asString()).isEqualTo("the signature matches the data and the key");
  }

  @Test
  void aSignatureForOtherDataIsAVerdictNotAnError() {
    String sig = signed(config(), "pay 100 to Ann").payload().get("signature").asString();
    JsonNode v = verdict(config("operation", "verify"), "pay 900 to Ann", sig);
    assertThat(v.get("valid").asBoolean()).isFalse();
    assertThat(v.get("reason").asString()).isEqualTo("the signature does not match the data, or was made with another key");
  }

  @Test
  void rsaRawIsPssAndChecks() throws Exception {
    String sig = signed(config("signingKey", "rsa"), "hello").payload().get("signature").asString();
    var s = java.security.Signature.getInstance("RSASSA-PSS");
    s.setParameter(new java.security.spec.PSSParameterSpec("SHA-256", "MGF1", java.security.spec.MGF1ParameterSpec.SHA256, 32, 1));
    s.initVerify(RSA.publicKey());
    s.update("hello".getBytes(StandardCharsets.UTF_8));
    assertThat(s.verify(java.util.Base64.getDecoder().decode(sig))).isTrue();
    assertThat(verdict(config("operation", "verify", "signingKey", "rsa"), "hello", sig).get("valid").asBoolean()).isTrue();
  }

  @Test
  void sshSignaturesCheckAndSayWhyNot() {
    for (String key : List.of("ed", "rsa")) {
      String sig = signed(config("signingKey", key, "format", "ssh", "namespace", "invoices"), "data").payload().get("signature").asString();
      assertThat(sig).startsWith("-----BEGIN SSH SIGNATURE-----\n").endsWith("-----END SSH SIGNATURE-----\n");
      var ok = config("operation", "verify", "signingKey", key, "format", "ssh", "namespace", "invoices");
      assertThat(verdict(ok, "data", sig).get("valid").asBoolean()).as(key).isTrue();
      assertThat(verdict(ok, "other", sig).get("valid").asBoolean()).as(key).isFalse();
      JsonNode ns = verdict(config("operation", "verify", "signingKey", key, "format", "ssh", "namespace", "file"), "data", sig);
      assertThat(ns.get("valid").asBoolean()).isFalse();
      assertThat(ns.get("reason").asString()).isEqualTo("the signature is for the namespace 'invoices', not 'file'");
    }
  }

  @Test
  void anSshSignatureByAnotherKeySaysWhichKey() {
    String sig = signed(config("format", "ssh"), "data").payload().get("signature").asString();
    String other = SigningKeys.openSshPublic(OTHER.publicKey(), null);
    JsonNode v = verdict(config("operation", "verify", "format", "ssh", "signingKey", "", "publicKey", other), "data", sig);
    assertThat(v.get("valid").asBoolean()).isFalse();
    assertThat(v.get("reason").asString()).startsWith("the signature was made with another key (ssh-ed25519 AAAA");
  }

  @Test
  void thePublicKeyMayBeGivenAsAnOpenSshLineOrPemOrAtAPath() {
    String sig = signed(config(), "x").payload().get("signature").asString();
    String line = SigningKeys.openSshPublic(ED.publicKey(), "someone");
    String pem = SigningKeys.publicPem(ED.publicKey());
    assertThat(verdict(config("operation", "verify", "signingKey", "", "publicKey", line), "x", sig).get("valid").asBoolean()).isTrue();
    assertThat(verdict(config("operation", "verify", "signingKey", "", "publicKey", pem), "x", sig).get("valid").asBoolean()).isTrue();
    try (var h = harness(config("operation", "verify", "signingKey", "", "publicKey", "{{payload.key}}"))) {
      var f = StreamFlows.JSON.getNodeFactory();
      h.send(h.message("{\"text\":\"x\",\"signature\":" + f.stringNode(sig) + ",\"key\":" + f.stringNode(line) + "}"));
      assertThat(h.next("out").payload().get("verified").get("valid").asBoolean()).isTrue();
    }
  }

  @Test
  void anAttachmentIsSignedAsItsBytes() {
    byte[] data = SignSmallHeapMain.random(100_000);
    try (var h = harness(config("input", "attachment"))) {
      h.send(h.message("{}").withAttachment("a.bin", "application/octet-stream", data));
      String sig = h.next("out").payload().get("signature").asString();
      assertThat(Signatures.signRaw(ED, data)).isEqualTo(sig); // Ed25519 is deterministic
    }
  }

  // ------------------------------------------------------------- wrong content, in words

  @Test
  void aSignatureThatCannotBeReadIsAnErrorInWords() {
    try (var h = harness(config("operation", "verify"))) {
      h.send(h.message("{\"text\":\"x\",\"signature\":\"not base64!\"}"));
      assertThat(h.nextError().error().what())
          .isEqualTo("The signature is not base64. A raw signature is the base64 of its bytes; an SSH signature starts with -----BEGIN SSH SIGNATURE-----.");
    }
    try (var h = harness(config("operation", "verify"))) {
      h.send(h.message("{\"text\":\"x\",\"signature\":\"AAAA\"}"));
      assertThat(h.nextError().error().what()).isEqualTo("The signature is 3 bytes long; an Ed25519 signature is 64 bytes.");
    }
    try (var h = harness(config("operation", "verify"))) {
      h.send(h.message("{\"text\":\"x\"}"));
      assertThat(h.nextError().error().what()).isEqualTo("There is no signature at payload.signature.");
    }
  }

  @Test
  void aPublicKeyThatCannotBeReadIsAnErrorInWords() {
    try (var h = harness(config("operation", "verify", "signingKey", "", "publicKey", "{{payload.key}}"))) {
      h.send(h.message("{\"text\":\"x\",\"signature\":\"AAAA\",\"key\":\"age1qqqq\"}"));
      assertThat(h.nextError().error().what()).startsWith("The public key is not a public key: give an OpenSSH line");
    }
  }

  @Test
  void aSigningKeyWithNoKeyYetSaysToGenerateOne() {
    try (var h = harness(config("signingKey", "empty"))) {
      assertThat(h.awaitAlarm()).isNotNull();
      h.send(h.message("{\"text\":\"x\"}"));
      assertThat(h.nextError().error().what())
          .isEqualTo("The Signing key 'empty' has no key yet: in Operate, right-click this node › Generate key, or import one in the service.");
    }
  }

  static SigningKeys.Pair rsa1024() throws Exception {
    var g = java.security.KeyPairGenerator.getInstance("RSA");
    g.initialize(1024);
    var p = g.generateKeyPair();
    return new SigningKeys.Pair(SigningKeys.RSA, p.getPrivate(), p.getPublic());
  }

  @Test
  void anImportedRsaKeyUnder2048BitsIsRefusedInWords() throws Exception {
    try (var h =
        NodeHarness.of(Sign.class)
            .service("small", new SigningKey("rsa", SigningKeys.privatePem(rsa1024().privateKey())))
            .config(config("signingKey", "small"))
            .start()) {
      h.send(h.message("{\"text\":\"x\"}"));
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The imported key of Signing key 'small' is an RSA key of 1024 bits; at least 2048 are needed to sign"
                  + " or check with this service. Import a larger key, or use Ed25519; to check a signature made with"
                  + " a small key, give its public key in Public key.");
    }
  }

  @Test
  void checkingWithAnRsaKeyUnder2048BitsSaysSoInTheVerdict() throws Exception {
    SigningKeys.Pair small = rsa1024();
    String sig = Signatures.signRaw(small, "x".getBytes(StandardCharsets.UTF_8));
    JsonNode v = verdict(config("operation", "verify", "signingKey", "", "publicKey", SigningKeys.publicPem(small.publicKey())), "x", sig);
    assertThat(v.get("valid").asBoolean()).isTrue();
    assertThat(v.get("reason").asString())
        .isEqualTo("the signature matches the data and the key (but the key is RSA of only 1024 bits; at least 2048 are considered safe)");
  }

  // ------------------------------------------------------------- actions

  @Test
  void twoGenerateKeyClicksAtOnceMakeOneKeyAndLogIt() throws Exception {
    try (var h = harness(config("signingKey", "empty"))) {
      List<Throwable> refused = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
      Thread a = Thread.ofPlatform().start(() -> { try { h.action("generate-key"); } catch (Throwable t) { refused.add(t); } });
      Thread b = Thread.ofPlatform().start(() -> { try { h.action("generate-key"); } catch (Throwable t) { refused.add(t); } });
      a.join();
      b.join();
      assertThat(refused).hasSize(1);
      String kept = h.ownSecrets("empty").get(SigningKey.NAME);
      String logged = SigningKeys.openSshPublic(SigningKeys.readPrivate(kept, "k").publicKey(), "modcron-empty");
      assertThat(String.join("\n", h.log())).contains(logged);
    }
  }

  @Test
  void generateKeyMakesTheServicesKindOfKeyAndLogsOnlyItsPublicKey() throws Exception {
    for (String svc : List.of("empty", "empty-rsa")) {
      try (var h = harness(config("signingKey", svc))) {
        h.action("generate-key");
        String pem = h.ownSecrets(svc).get(SigningKey.NAME);
        SigningKeys.Pair p = SigningKeys.readPrivate(pem, "k");
        assertThat(p.algorithm()).isEqualTo(svc.equals("empty") ? "ed25519" : "rsa");
        String log = String.join("\n", h.log());
        assertThat(log)
            .contains(SigningKeys.openSshPublic(p.publicKey(), "modcron-" + svc))
            .contains(SigningKeys.publicPem(p.publicKey()).strip())
            .doesNotContain(pem.lines().skip(1).findFirst().orElseThrow());
        assertThatThrownBy(() -> h.action("generate-key")).hasMessageContaining("has a key already");
        h.action("replace-key");
        assertThat(h.ownSecrets(svc).get(SigningKey.NAME)).isNotEqualTo(pem);
      }
    }
  }

  @Test
  void generateKeyIsRefusedForAnImportedKey() {
    try (var h = harness(config("signingKey", "rsa"))) {
      assertThatThrownBy(() -> h.action("generate-key")).hasMessageContaining("uses an imported key");
    }
  }

  // ------------------------------------------------------------- settings

  static Sign.Config cfg(Object... kv) {
    return StreamFlows.JSON.convertValue(config(kv), Sign.Config.class);
  }

  @Test
  void wrongSettingsAreProblemsInWords() {
    var node = new Sign();
    assertThat(node.validate(cfg(), null)).isEmpty();
    assertThat(node.validate(cfg("signingKey", ""), null)).extracting(p -> p.message()).contains("Choose the Signing key whose private key signs.");
    assertThat(node.validate(cfg("operation", "verify", "signingKey", "", "publicKey", SigningKeys.openSshPublic(ED.publicKey(), null)), null)).isEmpty();
    assertThat(node.validate(cfg("operation", "verify", "publicKey", "ssh-ed25519 nope"), null)).extracting(p -> p.field()).contains("publicKey");
    assertThat(node.validate(cfg("resultPath", "attachments.x"), null)).extracting(p -> p.field()).contains("resultPath");
    assertThat(node.validate(cfg("format", "pgp"), null)).extracting(p -> p.message()).contains("Choose raw or ssh.");
  }

  @Test
  void theNodeTypeIsDescribedAndEveryFieldHasHelp() {
    try (Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(Sign.class, SigningKey.class).build()) {
      engine.start();
      NodeTypeInfo t = engine.monitor().nodeTypes().stream().filter(x -> x.id().equals("sign")).findFirst().orElseThrow();
      assertThat(t.description()).contains("rsa-sha2-512 (PKCS#1 v1.5), as ssh-keygen does; raw signatures use RSA-PSS").contains("safe to simulate");
      assertThat(t.fields()).allSatisfy(f -> assertThat(f.help()).isNotBlank());
      assertThat(t.controlActions()).extracting(a -> a.name()).contains("generate-key", "replace-key", "show-public-key");
    }
  }

  @Test
  void simulatingWorksAsARealRun() {
    String line = SigningKeys.openSshPublic(ED.publicKey(), null);
    String sig = Signatures.signRaw(ED, "x".getBytes());
    var r =
        NodeTester.run(
            Sign.class,
            "{\"operation\":\"verify\",\"publicKey\":\"" + line + "\"}",
            "{\"text\":\"x\",\"signature\":\"" + sig + "\"}");
    assertThat(r.error()).isNull();
    assertThat(r.toString()).contains("\"valid\":true");
  }
}
