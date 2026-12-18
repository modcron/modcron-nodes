// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * A script never reads a secret (Node API 0.19, path root secrets): {@code secrets} is a taken
 * name that throws in words, and {@code message.valueAt} refuses any path whose root is {@code
 * secrets}, before it is read. A secret goes in a node's fields instead.
 */
class JsFunctionSecretsTest {
  /** As the node says them (JsFunction.NO_SECRETS), written out so a build without them reads as a failure. */
  static final String NO_SECRETS = "A script cannot read secrets: use them in a node's fields.";

  static final String WORDS = "Error: " + NO_SECRETS;

  static JsonNode once(String code) throws Exception {
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", code))
            .secret("token", "s3cr3t-value")
            .start()) {
      h.send("{}");
      JsonNode p = h.next("out").payload();
      assertThat(String.join("\n", h.log())).doesNotContain("s3cr3t-value");
      return p;
    }
  }

  @Test
  void everyWayToASecretIsRefusedInWords() throws Exception {
    JsonNode p =
        once(
            "var r = {}; var t = function(n, f){ try { r[n] = 'gave ' + f(); }"
                + " catch (e) { r[n] = e.name + ': ' + e.message; } };"
                + " t('dot', function(){ return message.valueAt('secrets.token'); });"
                + " t('brackets', function(){ return message.valueAt('secrets[\"token\"]'); });"
                + " t('spaced', function(){ return message.valueAt('  secrets.token'); });"
                + " t('global', function(){ return secrets.token; });"
                + " t('typeof', function(){ return typeof secrets; });"
                + " t('assign', function(){ secrets = {}; return 'set'; });"
                + " t('vars', function(){ return message.valueAt('vars.x'); });"
                + " message.payload = r; return message;");
    for (String n : new String[] {"dot", "brackets", "global", "assign"})
      assertThat(p.path(n).asString()).as(n).isEqualTo(WORDS);
    // a path that is not valid keeps its own words; other roots are read as before
    assertThat(p.path("spaced").asString()).doesNotContain("s3cr3t-value");
    assertThat(p.path("vars").asString()).isEqualTo("gave null");
    // the global itself may be looked at (typeof, a walk over the globals): only its names throw
    assertThat(p.path("typeof").asString()).isEqualTo("gave object");
  }

  /** With an engine that fills secrets, the refusal comes before the read: the value never reaches the script. */
  @Test
  void aSecretTheEngineWouldFillIsStillRefused() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(
                Map.of(
                    "code",
                    "var v; try { v = message.valueAt('secrets.token'); } catch (e) { v = e.message; }"
                        + " message.payload = { v: v }; return message;"))
            .secret("token", "s3cr3t-value")
            .start()) {
      h.send("{}");
      var out = h.next("out");
      assertThat(out.payload().path("v").asString()).isEqualTo(NO_SECRETS);
      assertThat(SecretSweep.whereShown(h, "s3cr3t-value", out)).isEmpty();
    }
  }

  @Test
  void theNameIsTakenSoTheCheckSaysNothingOfIt() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class).config(Map.of("code", "secrets = 1; return message;")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains(NO_SECRETS);
    }
  }
}
