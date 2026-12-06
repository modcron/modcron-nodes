// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.ServiceType;
import java.util.Map;

/**
 * The service type {@code llm-endpoint}: where an LLM call goes and how it signs in. The LLM node
 * picks one.
 */
@ServiceType(
    id = "llm-endpoint",
    name = "LLM endpoint",
    icon = "sparkles",
    description =
        "A chat model's API: OpenAI style (also LiteLLM and local servers) or Claude style, its"
            + " address and its key.")
public record LlmEndpoint(
    @Field(
            label = "API style",
            kind = FieldKind.SELECT,
            options = {"openai", "claude"},
            defaultValue = "\"openai\"",
            help =
                "openai: POST /v1/chat/completions, with a Bearer key. Also LiteLLM and local"
                    + " servers. claude: POST /v1/messages with an x-api-key, Anthropic's own"
                    + " style.")
        String style,
    @Field(
            label = "Base URL",
            kind = FieldKind.TEXT,
            help =
                "The server's address without the /v1 part, for example http://localhost:4000."
                    + " Leave empty for the provider's own: https://api.openai.com or"
                    + " https://api.anthropic.com.")
        String baseUrl,
    @Field(
            label = "API key",
            kind = FieldKind.SECRET,
            help =
                "The API key. It is kept in the secrets store, never in the configuration. Needed"
                    + " for the claude style. For the openai style leave it empty if the server"
                    + " wants no key.")
        String apiKey) {
  static final String OPENAI = "openai";
  static final String CLAUDE = "claude";
  static final String ANTHROPIC_VERSION = "2023-06-01";

  static final String MOVED =
      "This node now takes its endpoint from a service: add an LLM endpoint service and choose it"
          + " here.";

  String styleOrDefault() {
    return style == null || style.isBlank() ? OPENAI : style;
  }

  boolean isClaude() {
    return CLAUDE.equals(styleOrDefault());
  }

  /** The base URL without a trailing slash, or the provider's own when none is set. */
  String root() {
    if (baseUrl != null && !baseUrl.isBlank()) {
      String b = baseUrl.strip();
      return b.endsWith("/") ? b.substring(0, b.length() - 1) : b;
    }
    return isClaude() ? "https://api.anthropic.com" : "https://api.openai.com";
  }

  /** The full address of the chat call. */
  String url() {
    return root() + (isClaude() ? "/v1/messages" : "/v1/chat/completions");
  }

  /** The headers that sign in (the key may be empty for local servers). */
  Map<String, String> headers() {
    if (isClaude()) {
      return Map.of(
          "x-api-key", apiKey == null ? "" : apiKey, "anthropic-version", ANTHROPIC_VERSION);
    }
    return apiKey == null || apiKey.isEmpty()
        ? Map.of()
        : Map.of("Authorization", "Bearer " + apiKey);
  }

  /** The service a node names, checked: the Claude style needs a key. */
  static LlmEndpoint of(NodeHost<?> host, String name) throws NodeError {
    if (name == null || name.isBlank()) {
      throw new NodeError(MOVED);
    }
    LlmEndpoint e = host.service(name.strip(), LlmEndpoint.class);
    if (e == null) {
      throw new NodeError("The service " + name + " has no settings");
    }
    if (e.isClaude() && (e.apiKey() == null || e.apiKey().isBlank())) {
      throw new NodeError("The Claude style needs an API key in the service " + name);
    }
    return e;
  }
}
