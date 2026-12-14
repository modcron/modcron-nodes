// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.Field;
import java.util.Arrays;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** What a new JS Function starts with, and that a saved one is left alone. */
class JsFunctionStartingScriptTest {

  static Field codeField() {
    return Arrays.stream(JsFunction.Config.class.getRecordComponents())
        .filter(c -> c.getName().equals("code"))
        .findFirst()
        .orElseThrow()
        .getAnnotation(Field.class);
  }

  static String startingScript() {
    return Json.MAPPER.readTree(codeField().newNodeValue()).asString();
  }

  @Test
  void aNewNodeStartsWithAShortScriptWithComments() {
    String script = startingScript();
    assertThat(script.stripTrailing().lines().count()).isLessThanOrEqualTo(12);
    assertThat(script).contains("// ").contains("message.payload").contains("return message;");
    assertThat(script).doesNotContain("function");
  }

  @Test
  void theExamplesInTheCommentsReallyWork() throws Exception {
    String script = startingScript();
    assertThat(script).contains("// message.payload = { ...payload, checked: true };");
    assertThat(script).contains("// message.tags.push('js');");
    String live = script.replace("// message.payload", "message.payload").replace("// message.tags", "message.tags");
    var config = new JsFunction.Config(live, null, null, JsTestLimits.GENEROUS_MILLIS);
    var out = new JsFunction().onMessage(TestMessage.of("{\"n\":1}"), new TestHost<>(config));
    var m = out.emissions().getFirst().message();
    assertThat(m.payload().get("n").asInt()).isEqualTo(1);
    assertThat(m.payload().get("checked").asBoolean()).isTrue();
    assertThat(m.tags()).contains("js");
  }

  @Test
  void nothingFollowsTheReturn() {
    String script = startingScript().stripTrailing();
    assertThat(script.lines().reduce((a, b) -> b).orElseThrow()).startsWith("return ");
  }

  @Test
  void theStartingScriptRunsAndSendsTheMessageOnUnchanged() throws Exception {
    var node = new JsFunction();
    var config = new JsFunction.Config(startingScript(), null, null, JsTestLimits.GENEROUS_MILLIS);
    var out = node.onMessage(TestMessage.of("{\"n\":21,\"t\":\"x\"}"), new TestHost<>(config));
    assertThat(out.emissions()).hasSize(1);
    assertThat(out.emissions().getFirst().output()).isEqualTo("out");
    var m = out.emissions().getFirst().message();
    assertThat(m.payload().get("n").asInt()).isEqualTo(21);
    assertThat(m.payload().get("t").asString()).isEqualTo("x");
    assertThat(m.tags()).isEmpty();
  }

  @Test
  void theStartingScriptAlsoRunsOnATextPayload() throws Exception {
    var config = new JsFunction.Config(startingScript(), null, null, JsTestLimits.GENEROUS_MILLIS);
    var out = new JsFunction().onMessage(TestMessage.of("\"hello\""), new TestHost<>(config));
    assertThat(out.emissions().getFirst().message().payload().asString()).isEqualTo("hello");
  }

  @Test
  void aSavedNodeKeepsItsCode() {
    assertThat(Configs.build(JsFunction.Config.class, Map.of("code", "return message;")).code())
        .isEqualTo("return message;");
    String mine = "message.tags.push('mine');\nreturn message;";
    assertThat(Configs.build(JsFunction.Config.class, Map.of("code", mine)).code()).isEqualTo(mine);
  }

  @Test
  void aSavedNodeWithoutCodeStillGetsTheOldDefault() {
    assertThat(codeField().defaultValue()).isEqualTo("\"return message;\"");
    assertThat(Configs.build(JsFunction.Config.class, Map.of()).code()).isEqualTo("return message;");
  }
}
