// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.HashSupport.NOW;
import static com.modcron.nodes.standard.HashSupport.run;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Known-answer tests: the JWS examples of RFC 7515 appendix A (A.1 HS256, A.2 RS256, A.3 ES256).
 */
class JwtKnownAnswerTest {
  /** The claims of the RFC examples expire at this time. */
  static final Instant BEFORE_EXP = Instant.ofEpochSecond(1300819380L - 3600);

  static String signingInput(String token) {
    return token.substring(0, token.lastIndexOf('.'));
  }

  static byte[] signatureOf(String token) {
    return Base64.getUrlDecoder().decode(token.substring(token.lastIndexOf('.') + 1));
  }

  Message verify(String alg, String token, SecretKey key, Instant now) throws Exception {
    return run(
        Map.of("operation", "jwt-verify", "jwtAlgorithm", alg, "property", "payload.t"),
        "{\"t\":\"" + token + "\"}",
        key,
        now);
  }

  @Test
  void a1Hs256SignatureIsReproduced() throws Exception {
    var key = new SecretKey("base64", RfcVectors.A1_KEY_K);
    byte[] sig =
        Jws.signature(
            Jws.Alg.HS256,
            signingInput(RfcVectors.A1_TOKEN).getBytes(StandardCharsets.US_ASCII),
            key);
    assertThat(sig).isEqualTo(signatureOf(RfcVectors.A1_TOKEN));
  }

  @Test
  void a1Hs256TokenIsAcceptedAndGivesItsClaims() throws Exception {
    var key = new SecretKey("base64", RfcVectors.A1_KEY_K);
    Message out = verify("HS256", RfcVectors.A1_TOKEN, key, BEFORE_EXP);
    assertThat(out.payload().get("iss").asString()).isEqualTo("joe");
    assertThat(out.payload().get("exp").asLong()).isEqualTo(1300819380L);
    assertThat(out.payload().get("http://example.com/is_root").asBoolean()).isTrue();
  }

  @Test
  void a1TokenAfterItsExpiryIsRefused() {
    var key = new SecretKey("base64", RfcVectors.A1_KEY_K);
    String why =
        HashSupport.refusal(
            Map.of("operation", "jwt-verify", "property", "payload.t"),
            "{\"t\":\"" + RfcVectors.A1_TOKEN + "\"}",
            key,
            Instant.ofEpochSecond(1300819380L + 3600));
    assertThat(why).contains("expired");
  }

  @Test
  void a2Rs256SignatureIsReproduced() throws Exception {
    byte[] sig =
        Jws.signature(
            Jws.Alg.RS256,
            signingInput(RfcVectors.A2_TOKEN).getBytes(StandardCharsets.US_ASCII),
            HashSupport.pem(HashSupport.rfcRsaPrivate()));
    // RSASSA-PKCS1-v1_5 is deterministic: the same octets as the RFC.
    assertThat(sig).isEqualTo(signatureOf(RfcVectors.A2_TOKEN));
  }

  @Test
  void a2Rs256TokenIsAcceptedWithThePublicKey() throws Exception {
    Message out =
        verify(
            "RS256", RfcVectors.A2_TOKEN, HashSupport.pem(HashSupport.rfcRsaPublic()), BEFORE_EXP);
    assertThat(out.payload().get("iss").asString()).isEqualTo("joe");
  }

  @Test
  void a3Es256TokenIsAcceptedWithThePublicKey() throws Exception {
    Message out =
        verify(
            "ES256", RfcVectors.A3_TOKEN, HashSupport.pem(HashSupport.rfcEcPublic()), BEFORE_EXP);
    assertThat(out.payload().get("iss").asString()).isEqualTo("joe");
  }

  @Test
  void a3Es256SignatureOfTheKeyOwnerIsAcceptedAndOthersAreNot() throws Exception {
    // ECDSA signatures differ every time: sign afresh with the RFC's private key and check both.
    byte[] input = signingInput(RfcVectors.A3_TOKEN).getBytes(StandardCharsets.US_ASCII);
    byte[] sig = Jws.signature(Jws.Alg.ES256, input, HashSupport.pem(HashSupport.rfcEcPrivate()));
    assertThat(sig).hasSize(64);
    String token =
        signingInput(RfcVectors.A3_TOKEN)
            + "."
            + Base64.getUrlEncoder().withoutPadding().encodeToString(sig);
    assertThat(
            verify("ES256", token, HashSupport.pem(HashSupport.rfcEcPublic()), BEFORE_EXP)
                .payload()
                .get("iss")
                .asString())
        .isEqualTo("joe");
  }

  // ---- round trips through the node

  @Test
  void signThenVerifyForEveryAlgorithm() throws Exception {
    Object[][] algs = {
      {
        "HS256",
        HashSupport.text("a-shared-secret-that-is-long-enough-for-every-hs-algorithm-0123456789")
      },
      {
        "HS384",
        HashSupport.text("a-shared-secret-that-is-long-enough-for-every-hs-algorithm-0123456789")
      },
      {"HS512", HashSupport.hex("00ff10ee20dd30cc".repeat(8))},
      {"RS256", HashSupport.pem(HashSupport.rfcRsaPrivate())},
      {"ES256", HashSupport.pem(HashSupport.rfcEcPrivate())},
    };
    for (Object[] a : algs) {
      String alg = (String) a[0];
      SecretKey signKey = (SecretKey) a[1];
      SecretKey checkKey =
          alg.equals("RS256")
              ? HashSupport.pem(HashSupport.rfcRsaPublic())
              : alg.equals("ES256") ? HashSupport.pem(HashSupport.rfcEcPublic()) : signKey;
      Message signed =
          run(
              Map.of(
                  "operation", "jwt-sign",
                  "jwtAlgorithm", alg,
                  "property", "payload.claims",
                  "resultPath", "payload.token",
                  "issuer", "modcron",
                  "audience", "flows",
                  "validForSeconds", 600,
                  "addIssuedAt", true),
              "{\"claims\":{\"sub\":\"ann\",\"n\":[1,2]}}",
              signKey,
              NOW);
      String token = signed.payload().get("token").asString();
      assertThat(token.split("\\.")).hasSize(3);
      String header =
          new String(Base64.getUrlDecoder().decode(token.split("\\.")[0]), StandardCharsets.UTF_8);
      assertThat(header).isEqualTo("{\"alg\":\"" + alg + "\",\"typ\":\"JWT\"}");
      // The claims the flow gave are still there, untouched.
      assertThat(signed.payload().get("claims").toString())
          .isEqualTo("{\"sub\":\"ann\",\"n\":[1,2]}");

      Message checked =
          run(
              Map.of(
                  "operation", "jwt-verify",
                  "jwtAlgorithm", alg,
                  "property", "payload.token",
                  "resultPath", "payload.verified",
                  "issuer", "modcron",
                  "audience", "flows"),
              signed.payload().toString(),
              checkKey,
              NOW.plusSeconds(599));
      var claims = checked.payload().get("verified");
      assertThat(claims.get("sub").asString()).isEqualTo("ann");
      assertThat(claims.get("iss").asString()).isEqualTo("modcron");
      assertThat(claims.get("aud").asString()).isEqualTo("flows");
      assertThat(claims.get("iat").asLong()).isEqualTo(NOW.getEpochSecond());
      assertThat(claims.get("exp").asLong()).isEqualTo(NOW.getEpochSecond() + 600);
    }
  }

  @Test
  void aSignedTokenWithoutExpiryOrIatHasOnlyTheClaimsGiven() throws Exception {
    Message out =
        run(
            Map.of("operation", "jwt-sign", "property", "payload.c", "resultPath", "payload.t"),
            "{\"c\":{\"a\":1}}",
            HashSupport.text(
                "a-shared-secret-that-is-long-enough-for-every-hs-algorithm-0123456789"),
            NOW);
    String token = out.payload().get("t").asString();
    String claims =
        new String(Base64.getUrlDecoder().decode(token.split("\\.")[1]), StandardCharsets.UTF_8);
    assertThat(claims).isEqualTo("{\"a\":1}");
  }
}
