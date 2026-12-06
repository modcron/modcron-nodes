// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Runs the LLM node against a fake provider in this JVM. No real API is called. */
class LlmTest {
  static final JsonMapper J = JsonMapper.builder().build();

  /** One request the fake provider saw. */
  record Seen(String path, String auth, String apiKey, String version, JsonNode body) {}

  HttpServer server;
  String base;
  final List<Seen> seen = new CopyOnWriteArrayList<>();

  /** The answers to give in turn: status and body (and an optional Retry-After). */
  final List<Object[]> script = new ArrayList<>();

  final AtomicInteger calls = new AtomicInteger();
  final Llm node = new Llm(10);

  @BeforeEach
  void start() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        ex -> {
          String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
          seen.add(
              new Seen(
                  ex.getRequestURI().getPath(),
                  ex.getRequestHeaders().getFirst("Authorization"),
                  ex.getRequestHeaders().getFirst("x-api-key"),
                  ex.getRequestHeaders().getFirst("anthropic-version"),
                  J.readTree(body)));
          int n = calls.getAndIncrement();
          Object[] step = script.get(Math.min(n, script.size() - 1));
          if (step.length > 2 && step[2].equals("slow")) {
            try {
              Thread.sleep(3000);
            } catch (InterruptedException ignored) {
            }
          }
          byte[] out = ((String) step[1]).getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          if (step.length > 2 && step[2].equals("retry-after")) {
            ex.getResponseHeaders().add("Retry-After", "0");
          }
          ex.sendResponseHeaders((Integer) step[0], out.length);
          ex.getResponseBody().write(out);
          ex.close();
        });
    server.start();
    base = "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  static String openAiAnswer(String content, String finish) {
    return "{\"model\":\"gpt-test-1\",\"choices\":[{\"message\":{\"role\":\"assistant\",\"content\":"
        + J.writeValueAsString(content)
        + "},\"finish_reason\":\""
        + finish
        + "\"}],\"usage\":{\"prompt_tokens\":11,\"completion_tokens\":5,\"total_tokens\":16}}";
  }

  static String claudeAnswer(String content, String stop) {
    return "{\"model\":\"claude-test-1\",\"content\":[{\"type\":\"text\",\"text\":"
        + J.writeValueAsString(content)
        + "}],\"stop_reason\":\""
        + stop
        + "\",\"usage\":{\"input_tokens\":7,\"output_tokens\":3}}";
  }

  Llm.Config config(String style, String user) {
    return cfg(
        style,
        base,
        "key",
        "the-model",
        null,
        user,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        5,
        2);
  }

  final java.util.Map<String, Record> services = new java.util.LinkedHashMap<>();

  /** Registers an endpoint service (a key of null means none) and makes a config using it. */
  Llm.Config cfg(
      String style,
      String baseUrl,
      String key,
      String model,
      String system,
      String user,
      String messagesPath,
      Double temperature,
      Integer maxTokens,
      Boolean json,
      JsonNode schema,
      String resultPath,
      Boolean keepRaw,
      Integer timeout,
      Integer retries) {
    return cfg(
        style,
        baseUrl,
        key,
        model,
        system,
        user,
        messagesPath,
        temperature,
        maxTokens,
        json,
        schema,
        resultPath,
        keepRaw,
        timeout,
        retries,
        null);
  }

  Llm.Config cfg(
      String style,
      String baseUrl,
      String key,
      String model,
      String system,
      String user,
      String messagesPath,
      Double temperature,
      Integer maxTokens,
      Boolean json,
      JsonNode schema,
      String resultPath,
      Boolean keepRaw,
      Integer timeout,
      Integer retries,
      String tokenField) {
    String name = "ep" + services.size();
    services.put(name, new LlmEndpoint(style, baseUrl, key == null ? null : "sk-test"));
    return new Llm.Config(
        name,
        model,
        system,
        user,
        messagesPath,
        temperature,
        maxTokens,
        json,
        schema,
        resultPath,
        keepRaw,
        timeout,
        retries,
        tokenField);
  }

  TestHost<Llm.Config> host(Llm.Config c) {
    var h = new TestHost<>(c);
    h.services.putAll(services);
    return h;
  }

  JsonNode reply(Llm.Config c, String payload) throws Exception {
    var out = node.onMessage(TestMessage.of(payload), host(c));
    assertThat(out.emissions()).hasSize(1);
    return out.emissions().getFirst().message().payload();
  }

  @Test
  void openAiStyleSendsPromptsAndReadsTheReply() throws Exception {
    script.add(new Object[] {200, openAiAnswer("Hello Ada", "stop")});
    var c =
        cfg(
            "openai",
            base + "/",
            "key",
            "{{payload.model}}",
            "Be brief.",
            "Greet {{payload.name}}",
            null,
            0.5,
            100,
            null,
            null,
            null,
            null,
            5,
            2);
    var p = reply(c, "{\"name\":\"Ada\",\"model\":\"m-1\"}");
    var r = p.get("reply");
    assertThat(r.get("content").asString()).isEqualTo("Hello Ada");
    assertThat(r.get("model").asString()).isEqualTo("gpt-test-1");
    assertThat(r.get("stopReason").asString()).isEqualTo("stop");
    assertThat(r.get("usage").get("inputTokens").asInt()).isEqualTo(11);
    assertThat(r.get("usage").get("totalTokens").asInt()).isEqualTo(16);
    assertThat(r.has("raw")).isFalse();
    assertThat(p.get("name").asString()).isEqualTo("Ada");

    var s = seen.getFirst();
    assertThat(s.path()).isEqualTo("/v1/chat/completions");
    assertThat(s.auth()).isEqualTo("Bearer sk-test");
    assertThat(s.body().get("model").asString()).isEqualTo("m-1");
    assertThat(s.body().get("messages").get(0).get("role").asString()).isEqualTo("system");
    assertThat(s.body().get("messages").get(1).get("content").asString()).isEqualTo("Greet Ada");
    assertThat(s.body().get("temperature").asDouble()).isEqualTo(0.5);
    assertThat(s.body().get("max_tokens").asInt()).isEqualTo(100);
    assertThat(s.body().has("response_format")).isFalse();
  }

  @Test
  void claudeStyleUsesItsOwnPathHeadersAndShape() throws Exception {
    script.add(new Object[] {200, claudeAnswer("Hi there", "end_turn")});
    var c =
        cfg(
            "claude",
            base,
            "key",
            "claude-x",
            "Be kind.",
            "Say hi",
            "payload.history",
            null,
            null,
            null,
            null,
            "payload.out",
            true,
            5,
            2);
    var p =
        reply(
            c,
            "{\"history\":[{\"role\":\"system\",\"content\":\"Extra rule.\"},"
                + "{\"role\":\"user\",\"content\":\"Earlier\"},"
                + "{\"role\":\"assistant\",\"content\":\"Earlier answer\"}]}");
    var r = p.get("out");
    assertThat(r.get("content").asString()).isEqualTo("Hi there");
    assertThat(r.get("stopReason").asString()).isEqualTo("end_turn");
    assertThat(r.get("usage").get("totalTokens").asInt()).isEqualTo(10);
    assertThat(r.get("raw").get("model").asString()).isEqualTo("claude-test-1");

    var s = seen.getFirst();
    assertThat(s.path()).isEqualTo("/v1/messages");
    assertThat(s.apiKey()).isEqualTo("sk-test");
    assertThat(s.version()).isEqualTo("2023-06-01");
    assertThat(s.auth()).isNull();
    assertThat(s.body().get("max_tokens").asInt()).isEqualTo(1024);
    assertThat(s.body().get("system").asString()).isEqualTo("Be kind.\n\nExtra rule.");
    var messages = s.body().get("messages");
    assertThat(messages).hasSize(3);
    assertThat(messages.get(0).get("content").asString()).isEqualTo("Earlier");
    assertThat(messages.get(2).get("role").asString()).isEqualTo("user");
    assertThat(messages.get(2).get("content").asString()).isEqualTo("Say hi");
  }

  @Test
  void jsonOutputWithASchemaOnTheOpenAiStyle() throws Exception {
    script.add(new Object[] {200, openAiAnswer("{\"city\":\"Oslo\"}", "stop")});
    var schema =
        J.readTree("{\"type\":\"object\",\"properties\":{\"city\":{\"type\":\"string\"}}}");
    var c =
        cfg(
            "openai", base, null, "m", null, "Where?", null, null, null, true, schema, null, null,
            5, 0);
    var p = reply(c, "{}");
    assertThat(p.get("reply").get("content").get("city").asString()).isEqualTo("Oslo");
    var format = seen.getFirst().body().get("response_format");
    assertThat(format.get("type").asString()).isEqualTo("json_schema");
    assertThat(format.get("json_schema").get("schema").get("type").asString()).isEqualTo("object");
    assertThat(seen.getFirst().auth()).isNull();
  }

  @Test
  void jsonOutputWithoutASchemaUsesJsonMode() throws Exception {
    script.add(new Object[] {200, openAiAnswer("[1,2]", "stop")});
    var c =
        cfg(
            "openai", base, null, "m", null, "List", null, null, null, true, null, null, null, 5,
            0);
    assertThat(reply(c, "{}").get("reply").get("content").get(1).asInt()).isEqualTo(2);
    assertThat(seen.getFirst().body().get("response_format").get("type").asString())
        .isEqualTo("json_object");
  }

  @Test
  void claudeJsonOutputWithAnObjectSchemaForcesATool() throws Exception {
    script.add(
        new Object[] {
          200,
          "{\"model\":\"c\",\"content\":[{\"type\":\"tool_use\",\"id\":\"t1\",\"name\":\"reply\","
              + "\"input\":{\"ok\":true}}],\"stop_reason\":\"tool_use\","
              + "\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}"
        });
    var schema = J.readTree("{\"type\":\"object\",\"properties\":{\"ok\":{\"type\":\"boolean\"}}}");
    var c =
        cfg(
            "claude", base, "key", "m", "Sys", "Go", null, null, null, true, schema, null, null, 5,
            0);
    assertThat(reply(c, "{}").get("reply").get("content").get("ok").asBoolean()).isTrue();
    var body = seen.getFirst().body();
    assertThat(body.get("tools").get(0).get("name").asString()).isEqualTo("reply");
    assertThat(body.get("tools").get(0).get("input_schema").get("type").asString())
        .isEqualTo("object");
    assertThat(body.get("tool_choice").get("type").asString()).isEqualTo("tool");
    assertThat(body.get("tool_choice").get("name").asString()).isEqualTo("reply");
  }

  @Test
  void claudeJsonOutputWithoutAnObjectSchemaUsesTheInstructionAndToleratesAFence()
      throws Exception {
    script.add(new Object[] {200, claudeAnswer("```json\n[1,2]\n```", "end_turn")});
    var c =
        cfg(
            "claude", base, "key", "m", "Sys", "Go", null, null, null, true, null, null, null, 5,
            0);
    assertThat(reply(c, "{}").get("reply").get("content").get(1).asInt()).isEqualTo(2);
    var body = seen.getFirst().body();
    assertThat(body.has("tools")).isFalse();
    assertThat(body.get("system").asString()).startsWith("Sys").contains("JSON");
  }

  @Test
  void theTokenLimitFieldCanBeSwitched() throws Exception {
    script.add(new Object[] {200, openAiAnswer("x", "stop")});
    var c =
        cfg(
            "openai",
            base,
            null,
            "m",
            null,
            "Go",
            null,
            null,
            77,
            null,
            null,
            null,
            null,
            5,
            0,
            "max_completion_tokens");
    reply(c, "{}");
    var body = seen.getFirst().body();
    assertThat(body.get("max_completion_tokens").asInt()).isEqualTo(77);
    assertThat(body.has("max_tokens")).isFalse();
  }

  @Test
  void aBadJsonReplyIsAnError() {
    script.add(new Object[] {200, openAiAnswer("not json at all", "stop")});
    var c =
        cfg("openai", base, null, "m", null, "Go", null, null, null, true, null, null, null, 5, 0);
    assertThatThrownBy(() -> reply(c, "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("not valid JSON");
  }

  static String nested(int levels) {
    return "[".repeat(levels) + "]".repeat(levels);
  }

  @Test
  void aJsonReplyNestedTwoHundredLevelsIsAcceptedAndOneMoreIsRefused() throws Exception {
    script.add(new Object[] {200, openAiAnswer(nested(200), "stop")});
    var c =
        cfg("openai", base, null, "m", null, "Go", null, null, null, true, null, null, null, 5, 0);
    assertThat(reply(c, "{}").get("reply").get("content").isArray()).isTrue();
    script.clear();
    calls.set(0);
    script.add(new Object[] {200, openAiAnswer(nested(201), "stop")});
    assertThatThrownBy(() -> reply(c, "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("nested deeper than 200 levels");
  }

  @Test
  void aProviderAnswerNestedMoreThanTwoHundredLevelsIsAnError() {
    script.add(new Object[] {200, nested(201)});
    var c =
        cfg("openai", base, null, "m", null, "Go", null, null, null, null, null, null, null, 5, 0);
    assertThatThrownBy(() -> reply(c, "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("nested deeper than 200 levels");
  }

  @Test
  void aTruncatedReplyIsAnErrorOnlyWhenJsonWasRequired() throws Exception {
    script.add(new Object[] {200, openAiAnswer("{\"a\":", "length")});
    var json =
        cfg("openai", base, null, "m", null, "Go", null, null, null, true, null, null, null, 5, 0);
    assertThatThrownBy(() -> reply(json, "{}")).hasMessageContaining("cut off");
    var text = config("openai", "Go");
    var r = reply(text, "{}").get("reply");
    assertThat(r.get("content").asString()).isEqualTo("{\"a\":");
    assertThat(r.get("stopReason").asString()).isEqualTo("length");
  }

  @Test
  void aRefusalIsAnError() {
    script.add(
        new Object[] {
          200,
          "{\"choices\":[{\"message\":{\"content\":null,\"refusal\":\"I cannot help with that\"},"
              + "\"finish_reason\":\"stop\"}]}"
        });
    assertThatThrownBy(() -> reply(config("openai", "Go"), "{}"))
        .hasMessageContaining("refused")
        .hasMessageContaining("I cannot help with that");
    script.clear();
    calls.set(0);
    script.add(new Object[] {200, claudeAnswer("", "refusal")});
    assertThatThrownBy(() -> reply(config("claude", "Go"), "{}")).hasMessageContaining("refused");
  }

  @Test
  void retriesOn429AndFiveHundredsWithTheProvidersMessageAtTheEnd() throws Exception {
    script.add(new Object[] {429, "{\"error\":{\"message\":\"slow down\"}}"});
    script.add(new Object[] {503, "overloaded", "retry-after"});
    script.add(new Object[] {200, openAiAnswer("finally", "stop")});
    assertThat(reply(config("openai", "Go"), "{}").get("reply").get("content").asString())
        .isEqualTo("finally");
    assertThat(calls.get()).isEqualTo(3);

    script.clear();
    calls.set(0);
    script.add(new Object[] {500, "{\"error\":{\"message\":\"internal trouble\"}}"});
    assertThatThrownBy(() -> reply(config("openai", "Go"), "{}"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("500")
        .hasMessageContaining("internal trouble")
        .hasMessageContaining("after 2 retries");
    assertThat(calls.get()).isEqualTo(3);
  }

  @Test
  void otherErrorStatusesAreNotRetried() {
    script.add(new Object[] {401, "{\"error\":{\"type\":\"x\",\"message\":\"Invalid API key\"}}"});
    assertThatThrownBy(() -> reply(config("claude", "Go"), "{}"))
        .hasMessageContaining("401")
        .hasMessageContaining("Invalid API key");
    assertThat(calls.get()).isEqualTo(1);
  }

  @Test
  void transportFailuresAndTheTimeLimitAreErrors() {
    var closed =
        cfg(
            "openai",
            "http://127.0.0.1:1",
            null,
            "m",
            null,
            "Go",
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            2,
            0);
    assertThatThrownBy(() -> reply(closed, "{}")).hasMessageContaining("The call failed");

    script.add(new Object[] {200, openAiAnswer("late", "stop"), "slow"});
    var slow =
        cfg("openai", base, null, "m", null, "Go", null, null, null, null, null, null, null, 1, 0);
    assertThatThrownBy(() -> reply(slow, "{}")).hasMessageContaining("longer than 1 seconds");
  }

  @Test
  void problemsWithTheConfigOrMessageAreErrors() {
    var gone =
        new Llm.Config(
            "nowhere", "m", null, "Go", null, null, null, null, null, null, null, 5, 0, null);
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(gone)))
        .hasMessageContaining("no service named nowhere");
    var unset =
        new Llm.Config("", "m", null, "Go", null, null, null, null, null, null, null, 5, 0, null);
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(unset)))
        .hasMessageContaining("now takes its endpoint from a service");
    var noKey =
        cfg("claude", base, null, "m", null, "Go", null, null, null, null, null, null, null, 5, 0);
    assertThatThrownBy(() -> reply(noKey, "{}")).hasMessageContaining("needs an API key");
    var nothing =
        cfg(
            "openai",
            base,
            null,
            "m",
            "Only a system prompt",
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            5,
            0);
    assertThatThrownBy(() -> reply(nothing, "{}")).hasMessageContaining("nothing to ask");
    var badList =
        cfg(
            "openai",
            base,
            null,
            "m",
            null,
            null,
            "payload.m",
            null,
            null,
            null,
            null,
            null,
            null,
            5,
            0);
    assertThatThrownBy(() -> reply(badList, "{\"m\":[{\"role\":\"bot\",\"content\":\"x\"}]}"))
        .hasMessageContaining("role 'bot'");
    assertThatThrownBy(() -> reply(badList, "{}")).hasMessageContaining("no list of messages");
    assertThat(seen).isEmpty();
  }

  @Test
  void validates() {
    var draft = TestHost.draft(false, false, Set.of("key"));
    assertThat(node.validate(config("openai", "Go"), draft)).isEmpty();
    var bad =
        new Llm.Config(
            "",
            "",
            null,
            null,
            "bad path",
            3.0,
            0,
            false,
            J.readTree("[]"),
            "tags",
            null,
            0,
            11,
            null);
    assertThat(node.validate(bad, draft)).hasSizeGreaterThanOrEqualTo(8);
    assertThat(node.validate(bad, draft))
        .anyMatch(p -> p.message().contains("now takes its endpoint from a service"));
    assertThat(Llm.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe()).isFalse();
  }

  @Test
  void fieldsHaveHelpAndTheEndpointDefaultsAreTheProvidersOwn() {
    for (var rc : Llm.Config.class.getRecordComponents()) {
      var f = rc.getAnnotation(com.modcron.node.Field.class);
      assertThat(f.help()).as(rc.getName()).isNotBlank();
    }
    assertThat(new LlmEndpoint("openai", null, null).url())
        .isEqualTo("https://api.openai.com/v1/chat/completions");
    assertThat(new LlmEndpoint("claude", "", null).url())
        .isEqualTo("https://api.anthropic.com/v1/messages");
    assertThat(new LlmEndpoint(null, "http://litellm:4000/", null).url())
        .isEqualTo("http://litellm:4000/v1/chat/completions");
  }
}
