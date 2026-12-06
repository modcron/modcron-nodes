// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.HashSupport.NOW;
import static com.modcron.nodes.standard.HashSupport.refusal;
import static com.modcron.nodes.standard.HashSupport.run;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The Secret key service: its kinds, its keys, and that its secret is never said anywhere. */
class SecretKeyTest {
  static final String SECRET = "do-not-leak-this-0123456789abcdef";

  @Test
  void theSecretIsNeverPrinted() {
    var k = new SecretKey("text", SECRET);
    assertThat(k.toString()).doesNotContain(SECRET).contains("hidden");
    assertThat(String.valueOf(k)).doesNotContain(SECRET);
    assertThat(("" + java.util.Optional.of(k))).doesNotContain(SECRET);
  }

  @Test
  void theSecretFieldIsOfKindSecret() throws Exception {
    var component =
        java.util.Arrays.stream(SecretKey.class.getRecordComponents())
            .filter(c -> c.getName().equals("secret"))
            .findFirst()
            .orElseThrow();
    assertThat(component.getAnnotation(com.modcron.node.Field.class).kind())
        .isEqualTo(com.modcron.node.FieldKind.SECRET);
  }

  @Test
  void sharedSecretKinds() throws Exception {
    assertThat(new SecretKey("text", "héllo").sharedSecret())
        .isEqualTo("héllo".getBytes(StandardCharsets.UTF_8));
    assertThat(new SecretKey(null, "abc").sharedSecret()).isEqualTo("abc".getBytes());
    byte[] bytes = {(byte) 0xfb, (byte) 0xff, 0, 1};
    for (String form :
        List.of(
            Base64.getEncoder().encodeToString(bytes),
            Base64.getUrlEncoder().encodeToString(bytes),
            Base64.getUrlEncoder().withoutPadding().encodeToString(bytes),
            Base64.getMimeEncoder().encodeToString(bytes))) {
      assertThat(new SecretKey("base64", form).sharedSecret()).as(form).isEqualTo(bytes);
    }
  }

  @Test
  void refusalsNeverContainTheSecret() throws Exception {
    // Wrong kinds, bad base64, bad PEM: every sentence is fixed words.
    List<SecretKey> keys =
        List.of(
            new SecretKey("base64", SECRET + "!!!"),
            new SecretKey("pem", SECRET),
            new SecretKey(
                "pem", "-----BEGIN PRIVATE KEY-----\n" + SECRET + "\n-----END PRIVATE KEY-----"),
            new SecretKey("pem", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----"),
            new SecretKey("other", SECRET));
    for (SecretKey key : keys) {
      for (String op : List.of("hmac", "jwt-sign", "jwt-verify")) {
        for (String alg : List.of("HS256", "RS256", "ES256")) {
          String why =
              refusal(
                  Map.of(
                      "operation",
                      op,
                      "jwtAlgorithm",
                      alg,
                      "property",
                      "payload.v",
                      "resultPath",
                      "payload.r"),
                  "{\"v\":{\"a\":1}}",
                  key,
                  NOW);
          assertThat(why).as(op + " " + alg).isNotBlank().doesNotContain(SECRET);
        }
      }
    }
  }

  @Test
  void aServiceWithoutASecretIsRefusedInWords() {
    assertThat(
            refusal(
                Map.of("operation", "hmac", "property", "payload.v"),
                "{\"v\":\"x\"}",
                new SecretKey("text", ""),
                NOW))
        .contains("holds no secret");
    assertThat(
            refusal(
                Map.of("operation", "hmac", "property", "payload.v"),
                "{\"v\":\"x\"}",
                new SecretKey("text", null),
                NOW))
        .contains("holds no secret");
    assertThat(
            refusal(
                Map.of("operation", "hmac", "property", "payload.v"),
                "{\"v\":\"x\"}",
                new SecretKey("base64", "not base64 !"),
                NOW))
        .contains("not valid base64");
  }

  @Test
  void aPemKeyIsNotASharedSecretAndTheOtherWayAround() throws Exception {
    var pemPrivate = HashSupport.pem(HashSupport.rfcRsaPrivate());
    assertThat(
            refusal(
                Map.of("operation", "hmac", "property", "payload.v"),
                "{\"v\":\"x\"}",
                pemPrivate,
                NOW))
        .contains("kind pem");
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "RS256", "property", "payload.v"),
                "{\"v\":{}}",
                HashSupport.text("secret"),
                NOW))
        .contains("needs a PEM private key");
    // A public key cannot sign, a private key cannot check.
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "RS256", "property", "payload.v"),
                "{\"v\":{}}",
                HashSupport.pem(HashSupport.rfcRsaPublic()),
                NOW))
        .contains("public key");
    assertThat(
            refusal(
                Map.of("operation", "jwt-verify", "jwtAlgorithm", "RS256", "property", "payload.v"),
                "{\"v\":\"" + JwtLimitTest.token("{\"alg\":\"RS256\"}", "{}", "HmacSHA256") + "\"}",
                pemPrivate,
                NOW))
        .contains("private key")
        .contains("PUBLIC KEY");
  }

  @Test
  void anRsaKeyCannotSignEs256AndTheOtherWayAround() throws Exception {
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "ES256", "property", "payload.v"),
                "{\"v\":{}}",
                HashSupport.pem(HashSupport.rfcRsaPrivate()),
                NOW))
        .contains("ES256 needs an EC key")
        .contains("holds a 2048-bit RSA key");
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "RS256", "property", "payload.v"),
                "{\"v\":{}}",
                HashSupport.pem(HashSupport.rfcEcPrivate()),
                NOW))
        .contains("RS256 needs an RSA key")
        .contains("holds an EC key");
  }

  @Test
  void anEcKeyOnAnotherCurveIsNamedAsSuch() throws Exception {
    var gen = KeyPairGenerator.getInstance("EC");
    gen.initialize(new java.security.spec.ECGenParameterSpec("secp384r1"));
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "ES256", "property", "payload.v"),
                "{\"v\":{}}",
                HashSupport.pem(gen.generateKeyPair().getPrivate()),
                NOW))
        .contains("holds an EC key on another curve than P-256");
  }

  // ---- PEM forms

  static String signAndCheck(SecretKey signKey, SecretKey checkKey) throws Exception {
    Message signed =
        run(
            Map.of(
                "operation",
                "jwt-sign",
                "jwtAlgorithm",
                "RS256",
                "property",
                "payload.c",
                "resultPath",
                "payload.t"),
            "{\"c\":{\"sub\":\"a\"}}",
            signKey,
            NOW);
    Message checked =
        run(
            Map.of(
                "operation",
                "jwt-verify",
                "jwtAlgorithm",
                "RS256",
                "property",
                "payload.t",
                "resultPath",
                "payload.r"),
            signed.payload().toString(),
            checkKey,
            NOW);
    return checked.payload().get("r").get("sub").asString();
  }

  @Test
  void pkcs1RsaKeysAreReadAndLineBreaksMayBeLost() throws Exception {
    var gen = KeyPairGenerator.getInstance("RSA");
    gen.initialize(2048);
    var pair = gen.generateKeyPair();
    byte[] pkcs8 = pair.getPrivate().getEncoded();
    // The PKCS#8 of a 2048-bit RSA key is a fixed 26-byte header and then the PKCS#1 key.
    assertThat(pkcs8[22]).isEqualTo((byte) 0x04);
    byte[] pkcs1 = java.util.Arrays.copyOfRange(pkcs8, 26, pkcs8.length);
    byte[] spki = pair.getPublic().getEncoded();
    byte[] pkcs1Public = java.util.Arrays.copyOfRange(spki, 24, spki.length);
    var publicPem = HashSupport.pem(pair.getPublic());

    var rsaPrivate = new SecretKey("pem", HashSupport.pem("RSA PRIVATE KEY", pkcs1));
    var rsaPublic = new SecretKey("pem", HashSupport.pem("RSA PUBLIC KEY", pkcs1Public));
    assertThat(signAndCheck(rsaPrivate, rsaPublic)).isEqualTo("a");
    assertThat(signAndCheck(rsaPrivate, publicPem)).isEqualTo("a");

    // Pasted into a one-line field: breaks written as \n, or spaces, or nothing.
    String pem = HashSupport.pem("PRIVATE KEY", pkcs8);
    for (String mangled :
        List.of(
            pem.strip().replace("\n", "\\n"),
            pem.strip().replace("\n", " "),
            pem.replace("\r\n", "\n"))) {
      assertThat(signAndCheck(new SecretKey("pem", mangled), publicPem)).isEqualTo("a");
    }
  }

  @Test
  void unsupportedPemFormsAreRefusedInWords() throws Exception {
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "ES256", "property", "payload.v"),
                "{\"v\":{}}",
                new SecretKey(
                    "pem", "-----BEGIN EC PRIVATE KEY-----\nAAAA\n-----END EC PRIVATE KEY-----"),
                NOW))
        .contains("SEC1")
        .contains("PKCS#8");
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "RS256", "property", "payload.v"),
                "{\"v\":{}}",
                new SecretKey(
                    "pem",
                    "-----BEGIN ENCRYPTED PRIVATE KEY-----\n"
                        + "AAAA\n"
                        + "-----END ENCRYPTED PRIVATE KEY-----"),
                NOW))
        .contains("encrypted");
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "RS256", "property", "payload.v"),
                "{\"v\":{}}",
                new SecretKey(
                    "pem",
                    "-----BEGIN RSA PRIVATE KEY-----\n"
                        + "Proc-Type: 4,ENCRYPTED\n"
                        + "DEK-Info: AES-128-CBC,00\n\n"
                        + "AAAA\n"
                        + "-----END RSA PRIVATE KEY-----"),
                NOW))
        .contains("encrypted");
  }

  // ---- in a real engine: nothing of the secret anywhere

  @Test
  void inAFlowTheSecretIsNowhereInTheMessageLogOrErrors() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(Hash.class)
            .config(
                Map.of(
                    "operation", "hmac",
                    "property", "payload.v",
                    "secretKey", "signing",
                    "resultPath", "payload.mac"))
            .service("signing", new SecretKey("text", SECRET))
            .startingAt(Instant.parse("2026-03-01T08:00:00Z"))
            .start()) {
      h.send("{\"v\":\"hello\"}");
      Message out = h.next("out");
      assertThat(out.payload().get("mac").asString()).hasSize(64);
      assertThat(out.toString()).doesNotContain(SECRET);
      assertThat(String.join("\n", h.log())).doesNotContain(SECRET);

      h.send("{\"x\":1}");
      Message err = h.nextError();
      assertThat(err.toString()).doesNotContain(SECRET);
      assertThat(String.join("\n", h.log())).doesNotContain(SECRET);
    }
  }

  @Test
  void aFlowWithoutTheServiceIsRefusedByTheDraftCheck() {
    assertThatThrownBy(() ->
            NodeHarness.of(Hash.class)
                .config(Map.of("operation", "hmac", "secretKey", "missing"))
                .start())
        .hasMessageContaining("No service named 'missing'");
  }

  @Test
  void aFlowThatNamesNoServiceIsToldInWords() {
    var problems =
        new Hash()
            .validate(
                com.modcron.node.Configs.build(Hash.Config.class, Map.of("operation", "jwt-sign")),
                null);
    assertThat(problems).hasSize(1);
    assertThat(problems.getFirst().field()).isEqualTo("secretKey");
    assertThat(problems.getFirst().message()).contains("Secret key service");
  }
}
