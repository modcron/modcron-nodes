// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.HashSupport.NOW;
import static com.modcron.nodes.standard.HashSupport.refusal;
import static com.modcron.nodes.standard.HashSupport.run;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Limit tests of jwt-verify: each is a small, plain token just past one limit, refused in words.
 * The limits: the token's algorithm is the node's; a token that says none is never accepted; a
 * token larger than Max token size is not read; exp and nbf with the leeway.
 */
class JwtLimitTest {
  static final String SECRET =
      "limit-test-shared-secret-0123456789-limit-test-shared-secret-0123456789";
  static final SecretKey KEY = HashSupport.text(SECRET);
  static final long NOW_S = NOW.getEpochSecond();

  static String b64(String s) {
    return java.util.Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(s.getBytes(StandardCharsets.UTF_8));
  }

  /** A token with this header and these claims, signed with HMAC by the named JDK algorithm. */
  static String token(String header, String claims, String jdkMac) throws Exception {
    String input = b64(header) + "." + b64(claims);
    byte[] sig =
        Jws.mac(
            jdkMac,
            SECRET.getBytes(StandardCharsets.UTF_8),
            input.getBytes(StandardCharsets.US_ASCII));
    return input + "." + java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(sig);
  }

  static String hs256(String claims) throws Exception {
    return token("{\"alg\":\"HS256\",\"typ\":\"JWT\"}", claims, "HmacSHA256");
  }

  static Map<String, Object> verifier(Object... more) {
    Map<String, Object> m =
        new HashMap<>(Map.of("operation", "jwt-verify", "property", "payload.t"));
    for (int i = 0; i < more.length; i += 2) {
      m.put((String) more[i], more[i + 1]);
    }
    return m;
  }

  static String json(String token) {
    return "{\"t\":\"" + token + "\"}";
  }

  static String why(Map<String, Object> config, String token) {
    String why = refusal(config, json(token), KEY, NOW);
    // Neither the secret nor the token is ever in a refusal.
    assertThat(why).doesNotContain(SECRET).doesNotContain(token);
    return why;
  }

  static void accepts(Map<String, Object> config, String token) throws Exception {
    assertThat(run(config, json(token), KEY, NOW).payload().isObject()).isTrue();
  }

  // ---- limit tests: the algorithm

  @Test
  void limitTestHeaderNamesAnotherAlgorithmThanTheNodes() throws Exception {
    String hs384 = token("{\"alg\":\"HS384\"}", "{\"sub\":\"a\"}", "HmacSHA384");
    assertThat(why(verifier(), hs384)).contains("HS384").contains("only HS256");
    // The same token is fine for a node set to HS384.
    accepts(verifier("jwtAlgorithm", "HS384"), hs384);
  }

  @Test
  void limitTestHeaderNamesAnotherAlgorithmEvenWithAGoodSignatureForIt() throws Exception {
    // A token with a good HS256 signature is refused by a node set to RS256.
    var pub = HashSupport.pem(HashSupport.rfcRsaPublic());
    String hs256Token = token("{\"alg\":\"HS256\"}", "{\"sub\":\"a\"}", "HmacSHA256");
    String why = refusal(verifier("jwtAlgorithm", "RS256"), json(hs256Token), pub, NOW);
    assertThat(why).contains("HS256").contains("only RS256");
  }

  @Test
  void limitTestHeaderSaysNone() throws Exception {
    for (String none : new String[] {"none", "None", "NONE", "nOnE"}) {
      String header = b64("{\"alg\":\"" + none + "\"}");
      String claims = b64("{\"sub\":\"admin\"}");
      assertThat(why(verifier(), header + "." + claims + "."))
          .as(none)
          .contains("unsigned")
          .contains("none");
      // With a signature part, too.
      String withSig = header + "." + claims + ".c2ln";
      assertThat(why(verifier(), withSig)).as(none + " with signature").contains("unsigned");
    }
  }

  @Test
  void limitTestHeaderSaysNoneEvenForANodeSetToAnotherAlgorithm() throws Exception {
    String t = b64("{\"alg\":\"none\"}") + "." + b64("{}") + ".";
    for (String alg : new String[] {"HS384", "HS512", "RS256", "ES256"}) {
      assertThat(refusal(verifier("jwtAlgorithm", alg), json(t), KEY, NOW)).contains("unsigned");
    }
  }

  @Test
  void limitTestHeaderNamesNoAlgorithm() throws Exception {
    String t = token("{\"typ\":\"JWT\"}", "{}", "HmacSHA256");
    assertThat(why(verifier(), t)).contains("names no algorithm");
  }

  @Test
  void limitTestHeaderHasCriticalExtensions() throws Exception {
    String t = token("{\"alg\":\"HS256\",\"crit\":[\"exp\"],\"exp\":1}", "{}", "HmacSHA256");
    assertThat(why(verifier(), t)).contains("crit");
  }

  // ---- limit tests: Max token size

  @Test
  void limitTestTokenOneByteOverMaxTokenSize() throws Exception {
    String t = hs256("{\"sub\":\"a\"}");
    int size = t.getBytes(StandardCharsets.UTF_8).length;
    accepts(verifier("maxTokenSize", size), t);
    assertThat(why(verifier("maxTokenSize", size - 1), t))
        .contains("larger than Max token size")
        .contains("(" + (size - 1) + " bytes)")
        .contains("not read");
  }

  @Test
  void limitTestTokenOverTheDefaultMaxTokenSizeIsRefusedBeforeItIsRead() throws Exception {
    // 8 KiB is the default. Not a token at all: it is refused for its size, not for its shape.
    String big = "x".repeat(8193);
    assertThat(why(verifier(), big)).contains("larger than Max token size (8192 bytes)");
    // A real token of exactly 8192 bytes is accepted; one more claim character is refused.
    int pad = 6000;
    String t = hs256("{\"pad\":\"" + "p".repeat(pad) + "\"}");
    while (t.length() < 8192) {
      t = hs256("{\"pad\":\"" + "p".repeat(++pad) + "\"}");
    }
    assertThat(t).hasSize(8192);
    accepts(verifier(), t);
    String bigger = hs256("{\"pad\":\"" + "p".repeat(pad + 1) + "\"}");
    assertThat(bigger.length()).isGreaterThan(8192);
    assertThat(why(verifier(), bigger)).contains("larger than Max token size");
  }

  // ---- limit tests: expired and not yet valid

  @Test
  void limitTestExpiredOneSecondPastTheLeeway() throws Exception {
    // Leeway 60 s: a token that expired 59 s ago is still good, one that expired 60 s ago is not.
    accepts(verifier(), hs256("{\"exp\":" + (NOW_S - 59) + "}"));
    assertThat(why(verifier(), hs256("{\"exp\":" + (NOW_S - 60) + "}")))
        .contains("expired")
        .contains("leeway 60 s")
        .contains(Instant.ofEpochSecond(NOW_S - 60).toString());
  }

  @Test
  void limitTestExpiredWithNoLeeway() throws Exception {
    accepts(verifier("leewaySeconds", 0), hs256("{\"exp\":" + (NOW_S + 1) + "}"));
    assertThat(why(verifier("leewaySeconds", 0), hs256("{\"exp\":" + NOW_S + "}")))
        .contains("expired");
  }

  @Test
  void limitTestNotYetValidOneSecondBeforeTheLeeway() throws Exception {
    accepts(verifier(), hs256("{\"nbf\":" + (NOW_S + 60) + "}"));
    assertThat(why(verifier(), hs256("{\"nbf\":" + (NOW_S + 61) + "}")))
        .contains("not valid yet")
        .contains(Instant.ofEpochSecond(NOW_S + 61).toString());
  }

  @Test
  void limitTestExpiryIsNotANumber() throws Exception {
    assertThat(why(verifier(), hs256("{\"exp\":\"tomorrow\"}")))
        .contains("exp")
        .contains("not a number");
    assertThat(why(verifier(), hs256("{\"nbf\":true}"))).contains("nbf").contains("not a number");
  }

  // ---- limit tests: issuer, audience, signature, shape

  @Test
  void limitTestIssuerAndAudienceAreChecked() throws Exception {
    String t = hs256("{\"iss\":\"a\",\"aud\":[\"x\",\"y\"]}");
    accepts(verifier("issuer", "a", "audience", "y"), t);
    assertThat(why(verifier("issuer", "b"), t)).contains("issuer");
    assertThat(why(verifier("audience", "z"), t)).contains("audience");
    assertThat(why(verifier("issuer", "a"), hs256("{}"))).contains("it has none");
    assertThat(why(verifier("audience", "x"), hs256("{\"aud\":\"x2\"}"))).contains("audience");
    accepts(verifier("audience", "x"), hs256("{\"aud\":\"x\"}"));
  }

  @Test
  void limitTestSignatureOffByOneByte() throws Exception {
    String t = hs256("{\"sub\":\"a\"}");
    int sig = t.lastIndexOf('.') + 1;
    // The first character of the signature (the last one carries unused bits).
    String flipped =
        t.substring(0, sig) + (t.charAt(sig) == 'A' ? 'B' : 'A') + t.substring(sig + 1);
    assertThat(why(verifier(), flipped)).contains("signature does not match");
    // Changed claims under the old signature.
    String[] p = t.split("\\.");
    String changed = p[0] + "." + b64("{\"sub\":\"admin\"}") + "." + p[2];
    assertThat(why(verifier(), changed)).contains("signature does not match");
    // Another key.
    assertThat(refusal(verifier(), json(t), HashSupport.text(SECRET + "x"), NOW))
        .contains("signature does not match");
  }

  @Test
  void limitTestClaimsAreNotReadBeforeTheSignatureIsGood() throws Exception {
    // Claims that are not JSON, under a wrong signature: the signature is what is reported.
    String t = b64("{\"alg\":\"HS256\"}") + "." + b64("not json") + ".AAAA";
    assertThat(why(verifier(), t)).contains("signature does not match");
  }

  @Test
  void limitTestTokenShape() throws Exception {
    assertThat(why(verifier(), "abc.def")).contains("three parts").contains("has 2");
    assertThat(why(verifier(), "a.b.c.d")).contains("three parts").contains("has 4");
    assertThat(why(verifier(), "a.b.c.d.e")).contains("encrypted");
    assertThat(why(verifier(), "ab+/.cd.ef")).contains("base64url");
    assertThat(why(verifier(), b64("[1]") + ".e30.AAAA")).contains("not a JSON object");
    assertThat(why(verifier(), b64("{\"alg\"") + ".e30.AAAA")).contains("header");
    String arrayClaims = token("{\"alg\":\"HS256\"}", "[1]", "HmacSHA256");
    assertThat(why(verifier(), arrayClaims)).contains("claims are not a JSON object");
    String t = hs256("{}");
    assertThat(why(verifier(), t.substring(0, t.lastIndexOf('.') + 1) + "A")).contains("signature");
  }

  @Test
  void limitTestInputIsNotText() {
    assertThat(refusal(verifier(), "{\"t\":42}", KEY, NOW)).contains("not text");
    assertThat(refusal(verifier(), "{}", KEY, NOW)).contains("no token");
  }

  @Test
  void limitTestAHeaderValueInARefusalIsShortAndClean() throws Exception {
    String long1 = "X".repeat(500) + "\n";
    String t = token("{\"alg\":\"" + long1.replace("\n", "\\n") + "\"}", "{}", "HmacSHA256");
    String why = why(verifier(), t);
    assertThat(why).doesNotContain(long1).doesNotContain("\n").hasSizeLessThan(300);
  }

  // ---- limit tests: the key

  @Test
  void limitTestSharedSecretOneByteUnderTheHashSize() throws Exception {
    String t = hs256("{}");
    var cfg = verifier();
    var just = HashSupport.text("x".repeat(32));
    var under = HashSupport.text("x".repeat(31));
    // 32 bytes is allowed for HS256 (the token is not theirs, so it fails on its signature).
    assertThat(refusal(cfg, json(t), just, NOW)).contains("signature does not match");
    assertThat(refusal(cfg, json(t), under, NOW))
        .contains("HS256 needs a secret of at least 32 bytes")
        .contains("has 31")
        .doesNotContain("xxxx");
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "HS512", "property", "payload.c"),
                "{\"c\":{}}",
                HashSupport.text("x".repeat(63)),
                NOW))
        .contains("HS512 needs a secret of at least 64 bytes");
  }

  @Test
  void limitTestPlainHmacKeepsShortSecrets() throws Exception {
    // RFC 4231 test case 2 uses a 4-byte key.
    var out =
        run(
            Map.of("operation", "hmac", "property", "payload.v"),
            "{\"v\":\"x\"}",
            HashSupport.text("Jefe"),
            NOW);
    assertThat(out.payload().asString()).hasSize(64);
  }

  @Test
  void limitTestRsaKeyOneStepUnder2048Bits() throws Exception {
    var gen = java.security.KeyPairGenerator.getInstance("RSA");
    gen.initialize(1024);
    var small = HashSupport.pem(gen.generateKeyPair().getPrivate());
    assertThat(
            refusal(
                Map.of("operation", "jwt-sign", "jwtAlgorithm", "RS256", "property", "payload.c"),
                "{\"c\":{}}",
                small,
                NOW))
        .contains("at least 2048 bits")
        .contains("holds a 1024-bit RSA key");
  }
}
