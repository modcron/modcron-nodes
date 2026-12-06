// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Configs;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import java.math.BigInteger;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.spec.ECParameterSpec;
import java.security.spec.ECPoint;
import java.security.spec.ECPrivateKeySpec;
import java.security.spec.ECPublicKeySpec;
import java.security.spec.RSAPrivateCrtKeySpec;
import java.security.spec.RSAPublicKeySpec;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;

/** Running the Hash node on one message with a fake host, and building keys for it. */
final class HashSupport {
  private HashSupport() {}

  static final Instant NOW = Instant.parse("2026-03-01T08:00:00Z");

  static SecretKey text(String secret) {
    return new SecretKey("text", secret);
  }

  static SecretKey hex(String hex) {
    return new SecretKey(
        "base64", Base64.getEncoder().encodeToString(HexFormat.of().parseHex(hex)));
  }

  /** The message after the node, with the named Secret key service called {@code k}. */
  static Message run(Map<String, ?> config, String json, SecretKey key, Instant now)
      throws NodeError {
    return run(config, TestMessage.of(json), key, now);
  }

  static Message run(Map<String, ?> config, Message in, SecretKey key, Instant now)
      throws NodeError {
    var values = new java.util.LinkedHashMap<String, Object>(config);
    if (key != null) {
      values.put("secretKey", "k");
    }
    var host = new TestHost<>(Configs.build(Hash.Config.class, values));
    host.clock = java.time.Clock.fixed(now, java.time.ZoneOffset.UTC);
    if (key != null) {
      host.services.put("k", key);
    }
    var out = new Hash().onMessage(in, host);
    assertThat(out.emissions()).hasSize(1);
    return out.emissions().getFirst().message();
  }

  static Message run(Map<String, ?> config, String json) throws NodeError {
    return run(config, json, null, NOW);
  }

  /** What the node says when it refuses. */
  static String refusal(Map<String, ?> config, String json, SecretKey key, Instant now) {
    var thrown =
        assertThatThrownBy(() -> run(config, json, key, now)).isInstanceOf(NodeError.class);
    return thrown.actual().getMessage();
  }

  // ---- keys from the RFC 7515 JWKs

  static BigInteger big(String base64url) {
    return new BigInteger(1, Base64.getUrlDecoder().decode(base64url));
  }

  static PrivateKey rfcRsaPrivate() throws Exception {
    return KeyFactory.getInstance("RSA")
        .generatePrivate(
            new RSAPrivateCrtKeySpec(
                big(RfcVectors.A2_N),
                big(RfcVectors.A2_E),
                big(RfcVectors.A2_D),
                big(RfcVectors.A2_P),
                big(RfcVectors.A2_Q),
                big(RfcVectors.A2_DP),
                big(RfcVectors.A2_DQ),
                big(RfcVectors.A2_QI)));
  }

  static PublicKey rfcRsaPublic() throws Exception {
    return KeyFactory.getInstance("RSA")
        .generatePublic(new RSAPublicKeySpec(big(RfcVectors.A2_N), big(RfcVectors.A2_E)));
  }

  private static ECParameterSpec p256() throws Exception {
    var params = java.security.AlgorithmParameters.getInstance("EC");
    params.init(new java.security.spec.ECGenParameterSpec("secp256r1"));
    return params.getParameterSpec(ECParameterSpec.class);
  }

  static PrivateKey rfcEcPrivate() throws Exception {
    return KeyFactory.getInstance("EC")
        .generatePrivate(new ECPrivateKeySpec(big(RfcVectors.A3_D), p256()));
  }

  static PublicKey rfcEcPublic() throws Exception {
    return KeyFactory.getInstance("EC")
        .generatePublic(
            new ECPublicKeySpec(new ECPoint(big(RfcVectors.A3_X), big(RfcVectors.A3_Y)), p256()));
  }

  static String pem(String label, byte[] der) {
    return "-----BEGIN "
        + label
        + "-----\n"
        + Base64.getMimeEncoder(64, "\n".getBytes()).encodeToString(der)
        + "\n-----END "
        + label
        + "-----\n";
  }

  static SecretKey pem(PrivateKey k) {
    return new SecretKey("pem", pem("PRIVATE KEY", k.getEncoded()));
  }

  static SecretKey pem(PublicKey k) {
    return new SecretKey("pem", pem("PUBLIC KEY", k.getEncoded()));
  }
}
