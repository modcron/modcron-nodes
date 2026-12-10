// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class TransformTest {
  final Transform node = new Transform();

  Message run(String op, String source, String target, String json) throws Exception {
    var host = new TestHost<>(new Transform.Config(op, source, target, null, null));
    var o = node.onMessage(TestMessage.of(json), host);
    assertThat(o.emissions()).hasSize(1);
    return o.emissions().getFirst().message();
  }

  String text(String op, String in) throws Exception {
    return run(op, "payload.v", null, "{\"v\":" + TestMessage.JSON.writeValueAsString(in) + "}")
        .payload()
        .get("v")
        .asString();
  }

  @Test
  void encodesAndDecodesText() throws Exception {
    assertThat(text("base64-encode", "héllo?>")).isEqualTo("aMOpbGxvPz4=");
    assertThat(text("base64-decode", "aMOpbGxvPz4=")).isEqualTo("héllo?>");
    assertThat(text("base64url-encode", "héllo?>")).isEqualTo("aMOpbGxvPz4");
    assertThat(text("base64url-decode", "aMOpbGxvPz4")).isEqualTo("héllo?>");
    assertThat(text("hex-encode", "Hi!")).isEqualTo("486921");
    assertThat(text("hex-decode", "48 69 21")).isEqualTo("Hi!");
    assertThat(text("url-encode", "a b&c=é")).isEqualTo("a%20b%26c%3D%C3%A9");
    assertThat(text("url-decode", "a%20b+c%C3%A9")).isEqualTo("a b cé");
    assertThat(text("uppercase", "abc é")).isEqualTo("ABC É");
    assertThat(text("lowercase", "ABC")).isEqualTo("abc");
    assertThat(text("trim", "  x \n")).isEqualTo("x");
  }

  @Test
  void jsonTextToValueAndBack() throws Exception {
    Message parsed =
        run("json-parse", "payload.raw", "payload.value", "{\"raw\":\"{\\\"a\\\":[1,2]}\"}");
    assertThat(parsed.payload().get("value").get("a").get(1).asInt()).isEqualTo(2);
    assertThat(parsed.payload().get("raw").isString()).isTrue();

    Message back =
        run("json-stringify", "payload.value", "payload.raw", parsed.payload().toString());
    assertThat(back.payload().get("raw").asString()).isEqualTo("{\"a\":[1,2]}");
  }

  /** Written once to count and once into an array of that length: the same text as in one go. */
  @Test
  void jsonStringifyOfTextOutsideAsciiIsTheSameTextAsJacksonWrites() throws Exception {
    String json =
        "{\"v\":{\"a\":[\"h\u00e9llo\",\"\u20ac 5\",\"\uD83D\uDE00\",1.5,null,true],\"b\":\"\"}}";
    Message in = TestMessage.of(json);
    Message out = run("json-stringify", "payload.v", "payload.s", json);
    assertThat(out.payload().get("s").asString())
        .isEqualTo(Json.MAPPER.writeValueAsString(in.payload().get("v")))
        .contains("\u20ac 5", "\uD83D\uDE00");
  }

  @Test
  void writesToAnotherPathAndKeepsTheSource() throws Exception {
    Message out = run("base64-encode", "payload.v", "payload.encoded", "{\"v\":\"a\"}");
    assertThat(out.payload().toString()).isEqualTo("{\"v\":\"a\",\"encoded\":\"YQ==\"}");
  }

  @Test
  void theWholePayloadIsTheDefaultSource() throws Exception {
    var host = new TestHost<>(new Transform.Config("uppercase", null, null, null, null));
    var o = node.onMessage(TestMessage.of("\"abc\""), host);
    assertThat(o.emissions().getFirst().message().payload().asString()).isEqualTo("ABC");
  }

  @Test
  void textToAttachmentAndBack() throws Exception {
    var to = new Transform.Config("text-to-attachment", "payload.t", null, "note", null);
    Message m =
        node.onMessage(TestMessage.of("{\"t\":\"héllo\"}"), new TestHost<>(to))
            .emissions()
            .getFirst()
            .message();
    var a = m.attachments().get("note");
    assertThat(a.contentType()).isEqualTo("text/plain; charset=utf-8");
    assertThat(new String(a.copyBytes(), StandardCharsets.UTF_8)).isEqualTo("héllo");

    var from = new Transform.Config("attachment-to-text", null, "payload.back", "note", null);
    Message back = node.onMessage(m, new TestHost<>(from)).emissions().getFirst().message();
    assertThat(back.payload().get("back").asString()).isEqualTo("héllo");
    assertThat(back.payload().get("t").asString()).isEqualTo("héllo");
  }

  @Test
  void base64ToAttachmentKeepsBinaryAndBack() throws Exception {
    var to =
        new Transform.Config(
            "base64-to-attachment", "payload", null, "bin", "application/octet-stream");
    Message m =
        node.onMessage(TestMessage.of("\"/wCA\""), new TestHost<>(to))
            .emissions()
            .getFirst()
            .message();
    assertThat(m.attachments().get("bin").copyBytes()).containsExactly(-1, 0, -128);
    assertThat(m.attachments().get("bin").contentType()).isEqualTo("application/octet-stream");

    var from = new Transform.Config("attachment-to-base64", null, null, "bin", null);
    Message back = node.onMessage(m, new TestHost<>(from)).emissions().getFirst().message();
    assertThat(back.payload().asString()).isEqualTo("/wCA");

    // Binary that is not UTF-8 cannot be read as text.
    var asText = new Transform.Config("attachment-to-text", null, null, "bin", null);
    assertThatThrownBy(() -> node.onMessage(m, new TestHost<>(asText)))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("not UTF-8");
  }

  /** The counted UTF-8 length is what getBytes writes, lone surrogates too. */
  @Test
  void theCountedUtf8LengthIsWhatGetBytesWrites() {
    for (String s :
        new String[] {
          "", "abc", "h\u00e9llo", "\u20ac 5", "\uD83D\uDE00!", "a\uD83Db", "\uDE00", "x\uD83D"
        }) {
      byte[] expected = s.getBytes(StandardCharsets.UTF_8);
      assertThat(Transform.utf8Length(s)).as(s).isEqualTo(expected.length);
    }
  }

  @Test
  void base64AroundTextOutsideLatin1AndWithWhitespace() throws Exception {
    String s = "\u20ac caf\u00e9 \uD83D\uDE00\n";
    String encoded = text("base64-encode", s);
    assertThat(encoded)
        .isEqualTo(java.util.Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8)));
    assertThat(text("base64url-encode", s))
        .isEqualTo(
            java.util.Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(s.getBytes(StandardCharsets.UTF_8)));
    String spaced = encoded.substring(0, 5) + " \n\t" + encoded.substring(5) + "\r\n";
    assertThat(text("base64-decode", spaced)).isEqualTo(s);
    assertThat(text("base64url-decode", text("base64url-encode", s))).isEqualTo(s);
    assertThat(text("base64-encode", "")).isEmpty();
    assertThatThrownBy(() -> text("base64-decode", "YQ==YQ=="))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("after the base64 padding");
    assertThatThrownBy(() -> text("base64-decode", "YQ=")).isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> text("base64-decode", "Y")).isInstanceOf(NodeError.class);
    assertThat(text("base64-decode", "YWJ")).isEqualTo("ab");
    assertThatThrownBy(() -> text("base64-decode", "aGk\u20ac="))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("base64-decode")
        .hasMessageContaining("20ac");
  }

  @Test
  void badInputGoesToTheErrorOutput() {
    assertThatThrownBy(() -> text("base64-decode", "!!!"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("base64-decode");
    assertThatThrownBy(() -> text("hex-decode", "abc")).isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> text("url-decode", "%zz")).isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> text("json-parse", "{nope")).isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> text("base64-decode", "/wCA")).hasMessageContaining("not UTF-8");
    assertThatThrownBy(() -> run("trim", "payload.missing", null, "{}"))
        .hasMessageContaining("no value");
    assertThatThrownBy(() -> run("trim", "payload.n", null, "{\"n\":3}"))
        .hasMessageContaining("not text");
    assertThatThrownBy(() ->
            node.onMessage(
                TestMessage.of("{}"),
                new TestHost<>(
                    new Transform.Config("attachment-to-text", null, null, "nope", null))))
        .hasMessageContaining("no attachment named nope");
  }

  @Test
  void validates() {
    var draft = TestHost.draft(false, false, java.util.Set.of());
    assertThat(node.validate(new Transform.Config("trim", null, null, null, null), draft))
        .isEmpty();
    assertThat(node.validate(new Transform.Config(null, null, null, null, null), draft)).hasSize(1);
    assertThat(node.validate(new Transform.Config("nope", null, null, null, null), draft))
        .hasSize(1);
    assertThat(
            node.validate(
                new Transform.Config("text-to-attachment", null, null, null, null), draft))
        .hasSize(1);
    assertThat(
            node.validate(
                new Transform.Config("trim", "bad path", "history[-1]", null, null), draft))
        .hasSize(2);
    assertThat(
            node.validate(
                new Transform.Config("trim", "history[-1].payload", null, null, null), draft))
        .hasSize(1);
  }

  @Test
  void throughTheEngineAndSafeToSimulate() {
    SimulationResult r =
        NodeTester.run(
            Transform.class,
            "{\"operation\":\"base64-encode\",\"sourcePath\":\"payload.v\",\"targetPath\":\"payload.e\"}",
            "{\"v\":\"hi\"}");
    assertThat(r.error()).isNull();
    assertThat(r.toString()).contains("aGk=");
    assertThat(Transform.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe())
        .isTrue();
  }
}
