// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.node.Configs;
import com.modcron.node.Message;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The Hash node in the real engine: defaults, the draft check, time, and the error output. */
class HashNodeTest {
  static List<Problem> validate(Map<String, ?> values) {
    return new Hash().validate(Configs.build(Hash.Config.class, values), null);
  }

  @Test
  void hashesWithItsDefaultsThroughTheEngine() {
    var r = NodeTester.run(Hash.class, "{}", "\"abc\"");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).hasSize(1);
    assertThat(r.outputs().getFirst().message().payload().asString())
        .isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  }

  /**
   * A large text is hashed as its bytes in the encoding, fed a piece at a time: the same digest and
   * HMAC as of the whole array, with UTF-16's byte order mark once; a character the encoding cannot
   * hold is refused in words.
   */
  @Test
  void aLargeTextIsHashedAsItsBytesInTheEncoding() throws Exception {
    String text = "caf\u00e9 \u20ac \uD83D\uDE00 \n".repeat(50_000);
    var f = StreamFlows.JSON.getNodeFactory();
    String message = f.objectNode().put("text", text).toString();
    for (String encoding : List.of("UTF-8", "UTF-16")) {
      byte[] bytes = text.getBytes(java.nio.charset.Charset.forName(encoding));
      var r = NodeTester.run(Hash.class, "{\"property\":\"payload.text\",\"encoding\":\"" + encoding + "\"}", message);
      assertThat(r.error()).isNull();
      assertThat(r.outputs().getFirst().message().payload().asString())
          .isEqualTo(java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes)));
    }
    try (NodeHarness h =
        NodeHarness.of(Hash.class)
            .config(Map.of("operation", "hmac", "property", "payload.text", "secretKey", "k"))
            .service("k", new SecretKey("text", "a-secret-for-this-test-of-32-bytes!"))
            .start()) {
      h.send(message);
      byte[] secret = "a-secret-for-this-test-of-32-bytes!".getBytes(java.nio.charset.StandardCharsets.UTF_8);
      assertThat(h.next("out").payload().asString())
          .isEqualTo(java.util.HexFormat.of().formatHex(Jws.mac("HmacSHA256", secret, text.getBytes(java.nio.charset.StandardCharsets.UTF_8))));
    }
    var r = NodeTester.run(Hash.class, "{\"property\":\"payload.text\",\"encoding\":\"ISO-8859-1\"}", message);
    assertThat(r.error()).isEqualTo("The text at payload.text cannot be written in ISO-8859-1");
  }

  @Test
  void aValueThatIsNotTextGoesToTheErrorOutputInWords() {
    var r = NodeTester.run(Hash.class, "{}", "{\"a\":1}");
    assertThat(r.error()).contains("is not text").contains("an object");
  }

  @Test
  void aTokenExpiresWhileTheFlowRuns() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(Hash.class)
            .config(
                Map.of(
                    "operation", "jwt-sign",
                    "property", "payload.claims",
                    "resultPath", "payload.token",
                    "secretKey", "signing",
                    "validForSeconds", 120))
            .service("signing", new SecretKey("text", "a-secret-for-this-test-of-32-bytes!"))
            .startingAt(Instant.parse("2026-03-01T08:00:00Z"))
            .start()) {
      h.send("{\"claims\":{\"sub\":\"ann\"}}");
      Message signed = h.next("out");
      String token = Path.parse("payload.token").read(signed).asString();
      assertThat(token).isNotBlank();

      try (NodeHarness v =
          NodeHarness.of(Hash.class)
              .config(
                  Map.of(
                      "operation", "jwt-verify",
                      "property", "payload.token",
                      "resultPath", "payload.claims",
                      "secretKey", "signing"))
              .service("signing", new SecretKey("text", "a-secret-for-this-test-of-32-bytes!"))
              .startingAt(Instant.parse("2026-03-01T08:00:30Z"))
              .start()) {
        v.send(signed);
        Message ok = v.next("out");
        assertThat(ok.payload().get("claims").get("sub").asString()).isEqualTo("ann");

        // 120 s of validity and 60 s of leeway: still good at +179 s from the signing, not at +180.
        v.advance(Duration.ofSeconds(149));
        v.send(signed);
        assertThat(v.next("out").payload().get("claims").get("sub").asString()).isEqualTo("ann");
        v.advance(Duration.ofSeconds(1));
        v.send(signed);
        Message late = v.nextError();
        assertThat(Path.parse("error.what").read(late).asString()).contains("expired");
        // The message leaves unchanged: it still has the token.
        assertThat(Path.parse("payload.token").read(late).asString()).isEqualTo(token);
      }
    }
  }

  @Test
  void theDraftCheckSaysWhatIsWrong() {
    assertThat(validate(Map.of("operation", "hash"))).isEmpty();
    assertThat(validate(Map.of("operation", "hmac", "secretKey", "k"))).isEmpty();
    assertThat(validate(Map.of("operation", "jwt-verify", "secretKey", "k"))).isEmpty();

    assertThat(fields(validate(Map.of("operation", "hmac")))).containsExactly("secretKey");
    assertThat(
            fields(
                validate(Map.of("operation", "jwt-sign", "validForSeconds", 0, "secretKey", "k"))))
        .containsExactly("validForSeconds");
    assertThat(
            fields(
                validate(Map.of("operation", "jwt-verify", "leewaySeconds", -1, "secretKey", "k"))))
        .containsExactly("leewaySeconds");
    assertThat(
            fields(
                validate(Map.of("operation", "jwt-verify", "maxTokenSize", 0, "secretKey", "k"))))
        .containsExactly("maxTokenSize");
    assertThat(
            fields(
                validate(
                    Map.of(
                        "operation", "jwt-verify", "maxTokenSize", 1_048_577, "secretKey", "k"))))
        .containsExactly("maxTokenSize");
    assertThat(fields(validate(Map.of("operation", "hash", "resultPath", "history.x"))))
        .containsExactly("resultPath");
    assertThat(fields(validate(Map.of("operation", "hash", "property", "payload..x"))))
        .containsExactly("property");
    assertThat(
            fields(
                validate(
                    Map.of("operation", "hmac", "secretKey", "k", "compareWith", "payload..x"))))
        .containsExactly("compareWith");
    assertThat(fields(validate(Map.of("operation", "hash", "hashAlgorithm", "SHA-3"))))
        .containsExactly("hashAlgorithm");
    assertThat(
            fields(
                validate(
                    Map.of("operation", "jwt-sign", "jwtAlgorithm", "none", "secretKey", "k"))))
        .containsExactly("jwtAlgorithm");
  }

  static List<String> fields(List<Problem> problems) {
    return problems.stream().map(Problem::field).toList();
  }

  @Test
  void aTokenAlgorithmOfNoneCannotBeChosen() {
    assertThat(Jws.NAMES).containsExactly("HS256", "HS384", "HS512", "RS256", "ES256");
  }
}
