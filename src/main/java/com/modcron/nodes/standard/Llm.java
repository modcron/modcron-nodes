// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "llm",
    name = "LLM",
    category = "output",
    icon = "sparkles",
    simulateSafe = false,
    description =
        "Makes one call to a chat model and puts the reply into the message. Two API styles:"
            + " 'openai' (/v1/chat/completions: OpenAI, LiteLLM and most local servers) and"
            + " 'claude' (Anthropic's /v1/messages). The system and user prompts may use {{path}};"
            + " for a conversation, 'Messages path' names a list of {role, content} entries to send"
            + " before the user prompt. The result is written to the result path as an object:"
            + " content (the reply text, or the parsed JSON when JSON output is on), model,"
            + " stopReason, usage (inputTokens, outputTokens, totalTokens) and, if asked, raw (the"
            + " provider's whole answer). A call that fails with 429 or a 5xx status is repeated"
            + " after 1, 2, 4 ... seconds (at most 30), up to the retry count, and the provider's"
            + " Retry-After is respected. Repeating is safe because a completion only computes: it"
            + " changes nothing outside Modcron and costs only tokens. These go to the error output"
            + " with the message unchanged and the provider's own message in the error: a network"
            + " failure or the time limit; a status outside 200 to 299 after the retries; an answer"
            + " that is not understood; a refusal by the model; and, when JSON output is on, a"
            + " reply cut off by the token limit or one that is not valid JSON. JSON output: the"
            + " openai style uses the server's JSON mode (or the schema); the claude style, given a"
            + " schema of type object, forces a tool whose input is the schema (written from"
            + " Anthropic's tool use documentation, tested only against a fake server), otherwise"
            + " it asks in the system prompt. Streaming and tool calls are not supported yet. The"
            + " call really happens, and may cost money, even when simulated, so this node is not"
            + " safe to simulate.")
public class Llm implements ProcessNode<Llm.Config> {

  public record Config(
      @Field(
              label = "Endpoint",
              kind = FieldKind.SERVICE,
              serviceType = "llm-endpoint",
              help =
                  "The LLM endpoint service to use: the API style, address and key, kept once and"
                      + " shared.")
          String endpoint,
      @Field(
              label = "Model",
              kind = FieldKind.TEXT,
              required = true,
              templates = true,
              help = "The model name as the provider knows it. May use {{path}}.")
          String model,
      @Field(
              label = "System prompt",
              kind = FieldKind.MULTILINE,
              templates = true,
              help = "Instructions for the model. May use {{path}}. Leave empty for none.")
          String systemPrompt,
      @Field(
              label = "User prompt",
              kind = FieldKind.MULTILINE,
              templates = true,
              help =
                  "What to ask. May use {{path}}, for example Summarise: {{payload.text}}. Sent as"
                      + " the last user message.")
          String userPrompt,
      @Field(
              label = "Messages path",
              kind = FieldKind.PATH,
              help =
                  "Optional. A path to a list of {role, content} entries (role user, assistant or"
                      + " system) for a conversation. They are sent before the user prompt. With"
                      + " the claude style, system entries are moved into the system prompt.")
          String messagesPath,
      @Field(
              label = "Temperature",
              kind = FieldKind.NUMBER,
              help = "Randomness, 0 to 2 (the claude style: 0 to 1). Leave empty for the default.")
          Double temperature,
      @Field(
              label = "Max tokens",
              kind = FieldKind.NUMBER,
              help =
                  "The most tokens the reply may have. Leave empty for the provider's default"
                      + " (the claude style needs one, and uses 1024).")
          Integer maxTokens,
      @Field(
              label = "JSON output",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Ask for a JSON reply and parse it into 'content'. A reply that is not JSON goes"
                      + " to the error output. With a JSON Schema the model is told to follow it.")
          Boolean jsonOutput,
      @Field(
              label = "JSON schema",
              kind = FieldKind.JSON,
              showWhen = "jsonOutput=true",
              help =
                  "Optional. A JSON Schema the reply must follow. The openai style sends it as a"
                      + " structured-output schema; the claude style puts it in the instructions."
                      + " The reply is not checked against it here.")
          JsonNode jsonSchema,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.reply\"",
              help =
                  "Where the result object (content, model, stopReason, usage) is written. Must be"
                      + " under payload.")
          String resultPath,
      @Field(
              label = "Keep the raw answer",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = "Also write the provider's whole answer, as 'raw' in the result.")
          Boolean keepRaw,
      @Field(
              label = "Time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "60",
              help = "How long to wait for each call, including reading the answer.")
          Integer timeoutSeconds,
      @Field(
              label = "Retries",
              kind = FieldKind.NUMBER,
              defaultValue = "2",
              help =
                  "How many times to repeat a call that got 429 or a 5xx status (overloaded), 0 to"
                      + " 10. A repeat is safe: it only costs tokens.")
          Integer retries,
      @Field(
              label = "Token limit field",
              kind = FieldKind.SELECT,
              options = {"max_tokens", "max_completion_tokens"},
              defaultValue = "\"max_tokens\"",
              help =
                  "Only for the openai style: the name of the field that carries 'Max tokens'."
                      + " max_tokens is taken by LiteLLM and most local servers. Switch to"
                      + " max_completion_tokens for OpenAI's newer (reasoning) models, which"
                      + " refuse max_tokens.")
          String tokenField) {}

  /** One turn of the conversation. */
  record Turn(String role, String content) {}

  /** What to ask, whatever the API style. */
  record Call(
      String model,
      String system,
      List<Turn> turns,
      Double temperature,
      Integer maxTokens,
      boolean json,
      JsonNode schema,
      String tokenField) {}

  /** What came back, whatever the API style. */
  record Reply(
      String text,
      String refusal,
      String model,
      String stopReason,
      boolean cutOff,
      Long inputTokens,
      Long outputTokens,
      JsonNode structured) {}

  /** One API style. A streaming or tool-calling variant would add methods here. */
  interface Style {
    ObjectNode request(Call call);

    Reply parse(JsonNode answer) throws NodeError;
  }

  static final JsonMapper JSON = Json.MAPPER;
  private static final JsonNodeFactory F = JsonNodeFactory.instance;
  static final int MAX_ANSWER_BYTES = 10 * 1024 * 1024;

  /** Lives while a node is started (or a call runs): see {@link HttpRequestNode}. */
  private static final Shared<HttpClient> CLIENTS =
      new Shared<>(
          () ->
              VirtualHttp.build(
                  HttpClient.newBuilder()
                      .followRedirects(HttpClient.Redirect.NORMAL)
                      .connectTimeout(Duration.ofSeconds(10))),
          HttpClient::shutdownNow);

  private final Shared.Hold<HttpClient> hold = new Shared.Hold<>(CLIENTS);

  @Override
  public void start(NodeHost<Config> host) {
    hold.take();
  }

  @Override
  public void stop(NodeHost<Config> host) {
    hold.drop();
  }

  private final long backoffBaseMillis;

  public Llm() {
    this(1000);
  }

  /** For tests: a shorter first wait between retries. */
  Llm(long backoffBaseMillis) {
    this.backoffBaseMillis = backoffBaseMillis;
  }

  // ---------------------------------------------------------------- the two styles

  static Style styleOf(LlmEndpoint e) {
    return e.isClaude() ? new ClaudeStyle() : new OpenAiStyle();
  }

  static final class OpenAiStyle implements Style {
    public ObjectNode request(Call c) {
      ObjectNode o = F.objectNode();
      o.put("model", c.model());
      ArrayNode messages = o.putArray("messages");
      if (c.system() != null && !c.system().isEmpty()) {
        messages.addObject().put("role", "system").put("content", c.system());
      }
      for (Turn t : c.turns()) {
        messages.addObject().put("role", t.role()).put("content", t.content());
      }
      if (c.temperature() != null) {
        o.put("temperature", c.temperature());
      }
      if (c.maxTokens() != null) {
        o.put(
            "max_completion_tokens".equals(c.tokenField()) ? "max_completion_tokens" : "max_tokens",
            c.maxTokens());
      }
      if (c.json()) {
        ObjectNode format = o.putObject("response_format");
        if (c.schema() != null && c.schema().isObject()) {
          format.put("type", "json_schema");
          ObjectNode js = format.putObject("json_schema");
          js.put("name", "reply");
          js.set("schema", c.schema());
        } else {
          format.put("type", "json_object");
        }
      }
      return o;
    }

    public Reply parse(JsonNode a) throws NodeError {
      JsonNode choice = a.path("choices").path(0);
      if (choice.isMissingNode()) {
        throw new NodeError("The answer has no choices");
      }
      JsonNode message = choice.path("message");
      String finish = text(choice.path("finish_reason"));
      JsonNode content = message.path("content");
      String refusal = text(message.path("refusal"));
      if (refusal == null && "content_filter".equals(finish)) {
        refusal = "The reply was stopped by the provider's content filter";
      }
      JsonNode usage = a.path("usage");
      return new Reply(
          content.isString() ? content.asString() : null,
          refusal,
          text(a.path("model")),
          finish,
          "length".equals(finish),
          usage.path("prompt_tokens").isNumber() ? usage.path("prompt_tokens").asLong() : null,
          usage.path("completion_tokens").isNumber()
              ? usage.path("completion_tokens").asLong()
              : null,
          null);
    }
  }

  static final class ClaudeStyle implements Style {
    public ObjectNode request(Call c) {
      ObjectNode o = F.objectNode();
      o.put("model", c.model());
      o.put("max_tokens", c.maxTokens() == null ? 1024 : c.maxTokens());
      StringBuilder system = new StringBuilder(c.system() == null ? "" : c.system());
      if (c.json()) {
        if (system.length() > 0) {
          system.append("\n\n");
        }
        system.append(
            "Reply with a single JSON value and nothing else: no explanation, no code fence.");
        if (c.schema() != null && c.schema().isObject()) {
          system.append(" It must follow this JSON Schema: ").append(c.schema().toString());
        }
      }
      ArrayNode messages = F.arrayNode();
      for (Turn t : c.turns()) {
        if (t.role().equals("system")) {
          if (system.length() > 0) {
            system.append("\n\n");
          }
          system.append(t.content());
        } else {
          messages.addObject().put("role", t.role()).put("content", t.content());
        }
      }
      if (system.length() > 0) {
        o.put("system", system.toString());
      }
      o.set("messages", messages);
      if (c.temperature() != null) {
        o.put("temperature", c.temperature());
      }
      if (c.json() && forcedTool(c)) {
        // The long-standing way to get schema-shaped JSON: one tool whose input is the schema,
        // and a tool_choice that forces the model to call it.
        ObjectNode tool = o.putArray("tools").addObject();
        tool.put("name", "reply");
        tool.put("description", "Give the reply as structured data.");
        tool.set("input_schema", c.schema());
        o.putObject("tool_choice").put("type", "tool").put("name", "reply");
      }
      return o;
    }

    /** A schema can be forced through a tool only if it describes an object, as tools require. */
    static boolean forcedTool(Call c) {
      return c.schema() != null
          && c.schema().isObject()
          && "object".equals(c.schema().path("type").asString(""));
    }

    public Reply parse(JsonNode a) throws NodeError {
      JsonNode content = a.path("content");
      if (!content.isArray()) {
        throw new NodeError("The answer has no content");
      }
      StringBuilder text = new StringBuilder();
      JsonNode structured = null;
      for (JsonNode block : content) {
        if ("text".equals(text(block.path("type")))) {
          text.append(block.path("text").asString(""));
        } else if ("tool_use".equals(text(block.path("type")))
            && "reply".equals(text(block.path("name")))) {
          structured = block.path("input");
        }
      }
      String stop = text(a.path("stop_reason"));
      String refusal = "refusal".equals(stop) ? "The model refused to answer" : null;
      JsonNode usage = a.path("usage");
      Long in = usage.path("input_tokens").isNumber() ? usage.path("input_tokens").asLong() : null;
      Long out =
          usage.path("output_tokens").isNumber() ? usage.path("output_tokens").asLong() : null;
      return new Reply(
          text.toString(),
          refusal,
          text(a.path("model")),
          stop,
          "max_tokens".equals(stop),
          in,
          out,
          structured);
    }
  }

  private static String text(JsonNode n) {
    return n == null || !n.isString() ? null : n.asString();
  }

  // ---------------------------------------------------------------- the call

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    LlmEndpoint endpoint = LlmEndpoint.of(host, c.endpoint());
    Call call = buildCall(c, in);
    Style style = styleOf(endpoint);
    ObjectNode body = style.request(call);

    int timeout = c.timeoutSeconds() == null ? 60 : Math.max(1, c.timeoutSeconds());
    int retries = c.retries() == null ? 2 : Math.max(0, Math.min(10, c.retries()));
    JsonNode answer = send(endpoint, body, timeout, retries, host);

    Reply reply = style.parse(answer);
    if (reply.refusal() != null) {
      throw new NodeError("The model refused: " + reply.refusal());
    }
    boolean json = Boolean.TRUE.equals(c.jsonOutput());
    if (reply.text() == null && reply.structured() == null) {
      throw new NodeError("The answer holds no text");
    }
    JsonNode content = F.stringNode(reply.text() == null ? "" : reply.text());
    if (json && reply.structured() != null && !reply.cutOff()) {
      content = reply.structured();
    } else if (json) {
      if (reply.cutOff()) {
        throw new NodeError(
            "The reply was cut off by the token limit ("
                + reply.stopReason()
                + "), so it is not complete JSON");
      }
      try {
        content = JSON.readTree(stripFence(reply.text()));
      } catch (RuntimeException e) {
        if (Json.isTooDeep(e)) {
          throw new NodeError("The reply is " + Json.TOO_DEEP_TEXT, e);
        }
        throw new NodeError("The reply is not valid JSON: " + e.getMessage(), e);
      }
    }
    ObjectNode result = F.objectNode();
    result.set("content", content);
    result.put("model", reply.model());
    result.put("stopReason", reply.stopReason());
    ObjectNode usage = result.putObject("usage");
    if (reply.inputTokens() != null) {
      usage.put("inputTokens", reply.inputTokens());
    }
    if (reply.outputTokens() != null) {
      usage.put("outputTokens", reply.outputTokens());
    }
    if (reply.inputTokens() != null && reply.outputTokens() != null) {
      usage.put("totalTokens", reply.inputTokens() + reply.outputTokens());
    }
    if (Boolean.TRUE.equals(c.keepRaw())) {
      result.set("raw", answer);
    }
    String path = blank(c.resultPath()) ? "payload.reply" : c.resultPath();
    try {
      return Outputs.to("out", Path.parse(path).write(in, result));
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the reply: " + e.getMessage(), e);
    }
  }

  static Call buildCall(Config c, Message in) throws NodeError {
    try {
      String model = Path.render(c.model() == null ? "" : c.model(), in).strip();
      if (model.isEmpty()) {
        throw new NodeError("There is no model");
      }
      String system = blank(c.systemPrompt()) ? null : Path.render(c.systemPrompt(), in);
      List<Turn> turns = new ArrayList<>();
      if (!blank(c.messagesPath())) {
        JsonNode list = Path.parse(c.messagesPath()).read(in);
        if (list == null || !list.isArray()) {
          throw new NodeError("There is no list of messages at " + c.messagesPath());
        }
        for (JsonNode m : list) {
          String role = m.path("role").asString("");
          if (!List.of("user", "assistant", "system").contains(role)) {
            throw new NodeError(
                "A message has the role '" + role + "': use user, assistant or system");
          }
          JsonNode content = m.path("content");
          turns.add(new Turn(role, content.isString() ? content.asString() : content.toString()));
        }
      }
      if (!blank(c.userPrompt())) {
        turns.add(new Turn("user", Path.render(c.userPrompt(), in)));
      }
      if (turns.stream().noneMatch(t -> !t.role().equals("system"))) {
        throw new NodeError("There is nothing to ask: set a user prompt or a list of messages");
      }
      return new Call(
          model,
          system,
          turns,
          c.temperature(),
          c.maxTokens(),
          Boolean.TRUE.equals(c.jsonOutput()),
          c.jsonSchema(),
          c.tokenField());
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad prompt: " + e.getMessage(), e);
    }
  }

  private JsonNode send(
      LlmEndpoint endpoint, ObjectNode body, int timeout, int retries, NodeHost<Config> host)
      throws NodeError {
    HttpClient client = CLIENTS.acquire();
    try {
      return send(client, endpoint, body, timeout, retries, host);
    } finally {
      CLIENTS.release();
    }
  }

  private JsonNode send(
      HttpClient client,
      LlmEndpoint endpoint,
      ObjectNode body,
      int timeout,
      int retries,
      NodeHost<Config> host)
      throws NodeError {
    String bytes = body.toString();
    for (int attempt = 0; ; attempt++) {
      HttpResponse<java.io.InputStream> response;
      String text;
      try {
        HttpRequest.Builder b =
            HttpRequest.newBuilder(URI.create(endpoint.url()))
                .timeout(Duration.ofSeconds(timeout))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(bytes));
        endpoint.headers().forEach(b::header);
        response = client.send(b.build(), HttpResponse.BodyHandlers.ofInputStream());
        try (java.io.InputStream stream = response.body()) {
          byte[] data = stream.readNBytes(MAX_ANSWER_BYTES + 1);
          if (data.length > MAX_ANSWER_BYTES) {
            throw new NodeError("The answer is larger than 10 MB");
          }
          text = new String(data, StandardCharsets.UTF_8);
        }
      } catch (IllegalArgumentException e) {
        throw new NodeError("Invalid address " + endpoint.url() + ": " + e.getMessage(), e);
      } catch (java.net.http.HttpTimeoutException e) {
        throw new NodeError("The call took longer than " + timeout + " seconds", e);
      } catch (IOException e) {
        throw new NodeError("The call failed: " + e.getMessage(), e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new NodeError("The call was interrupted", e);
      }
      int status = response.statusCode();
      if (status >= 200 && status < 300) {
        try {
          return JSON.readTree(text);
        } catch (RuntimeException e) {
          if (Json.isTooDeep(e)) {
            throw new NodeError("The answer is " + Json.TOO_DEEP_TEXT, e);
          }
          throw new NodeError("The answer is not JSON: " + snippet(text), e);
        }
      }
      boolean retryable = status == 429 || status >= 500;
      if (!retryable || attempt >= retries) {
        throw new NodeError(
            "The provider answered "
                + status
                + ": "
                + providerMessage(text)
                + (attempt > 0 ? " (after " + attempt + " retries)" : ""));
      }
      long wait = Math.min(30_000, backoffBaseMillis << Math.min(attempt, 10));
      String retryAfter = response.headers().firstValue("retry-after").orElse(null);
      if (retryAfter != null && retryAfter.strip().matches("\\d+")) {
        wait = Math.min(30_000, Long.parseLong(retryAfter.strip()) * 1000);
      }
      host.log().warn("The provider answered " + status + "; trying again in " + wait + " ms");
      // host.sleep, never Thread.sleep: a reset, deploy or stop ends it (WaitCancelled propagates)
      // and it does not count towards the time limit per message
      host.sleep(Duration.ofMillis(wait));
    }
  }

  /** The provider's own error message, or the start of what it sent. */
  static String providerMessage(String body) {
    try {
      JsonNode n = JSON.readTree(body);
      JsonNode err = n.path("error");
      if (err.isObject() && err.path("message").isString()) {
        return err.path("message").asString();
      }
      if (err.isString()) {
        return err.asString();
      }
    } catch (RuntimeException e) {
      // Not JSON: show the text.
    }
    return snippet(body);
  }

  private static String snippet(String s) {
    String t = s.strip().replaceAll("\\s+", " ");
    return t.length() > 300 ? t.substring(0, 300) + "..." : t;
  }

  /** Models sometimes wrap JSON in a code fence even when told not to. */
  static String stripFence(String s) {
    String t = s.strip();
    if (t.startsWith("```")) {
      int nl = t.indexOf('\n');
      int end = t.lastIndexOf("```");
      if (nl > 0 && end > nl) {
        return t.substring(nl + 1, end).strip();
      }
    }
    return t;
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.endpoint() == null || c.endpoint().isBlank()) {
      problems.add(Problem.error("endpoint", LlmEndpoint.MOVED));
    }
    if (blank(c.model())) {
      problems.add(Problem.error("model", "A model is required."));
    }
    Paths.checkTemplate("model", c.model(), problems);
    Paths.checkTemplate("systemPrompt", c.systemPrompt(), problems);
    Paths.checkTemplate("userPrompt", c.userPrompt(), problems);
    if (blank(c.userPrompt()) && blank(c.messagesPath())) {
      problems.add(Problem.error("userPrompt", "Set a user prompt or a messages path."));
    }
    if (!blank(c.messagesPath())) {
      Paths.checkPath("messagesPath", c.messagesPath(), problems);
    }
    if (c.temperature() != null
        && (c.temperature().isNaN() || c.temperature() < 0 || c.temperature() > 2)) {
      problems.add(Problem.error("temperature", "Temperature is 0 to 2."));
    }
    if (c.maxTokens() != null && c.maxTokens() < 1) {
      problems.add(Problem.error("maxTokens", "Max tokens is at least 1."));
    }
    if (c.jsonSchema() != null && !c.jsonSchema().isNull()) {
      if (!c.jsonSchema().isObject()) {
        problems.add(Problem.error("jsonSchema", "A JSON Schema is an object."));
      } else if (!Boolean.TRUE.equals(c.jsonOutput())) {
        problems.add(
            Problem.warning("jsonSchema", "The schema is only used when JSON output is on."));
      }
    }
    if (c.timeoutSeconds() != null && c.timeoutSeconds() < 1) {
      problems.add(Problem.error("timeoutSeconds", "The time limit is at least 1 second."));
    }
    if (c.retries() != null && (c.retries() < 0 || c.retries() > 10)) {
      problems.add(Problem.error("retries", "Retries are 0 to 10."));
    }
    if (!blank(c.resultPath())) {
      if (!Path.isValid(c.resultPath())) {
        problems.add(Problem.error("resultPath", "Not a valid path."));
      } else if (!Path.parse(c.resultPath()).root().equals("payload")) {
        problems.add(Problem.error("resultPath", "The result can only be written under payload."));
      }
    }
    return problems;
  }
}
