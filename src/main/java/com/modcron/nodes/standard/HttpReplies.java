// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.HttpReply;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/**
 * How a message becomes the HTTP answer to a request, for HTTP In's reply connector: its status,
 * headers and body as configured (by default status 200 and the whole payload as the body). A
 * Content-Type is added when none is set.
 */
final class HttpReplies {
  /** The body used when none is configured: the whole payload. */
  static final String DEFAULT_BODY = "{{payload}}";

  private HttpReplies() {}

  /**
   * The lowest status of a final answer. A 1xx status is informational: sent as the only answer (a
   * bare "HTTP/1.1 101", say) it can let a request smuggle past a proxy.
   */
  static final int MIN_STATUS = 200;

  static final int MAX_STATUS = 599;

  static boolean isFinalStatus(int status) {
    return status >= MIN_STATUS && status <= MAX_STATUS;
  }

  /** An answer and the number of body bytes in it (reading them back would copy the body). */
  record Built(HttpReply reply, long bytes) {}

  /**
   * The status a template gives for a message (default 200).
   *
   * @throws NodeError if it is not a whole number from 200 to 599
   */
  static int statusFrom(String template, Message in) throws NodeError {
    if (template == null || template.isBlank()) {
      return 200;
    }
    String text;
    try {
      text = Path.render(template, in);
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage(), e);
    }
    Integer status = parseStatus(text);
    if (status == null || !HttpReplies.isFinalStatus(status)) {
      String shown = text.strip().isEmpty() ? "empty" : text.strip();
      if (shown.length() > 100) {
        shown = shown.substring(0, 100) + "…";
      }
      throw new NodeError("The answer status is " + shown + ", not a number from 200 to 599");
    }
    return status;
  }

  /** A whole number in the text, or null. */
  static Integer parseStatus(String text) {
    try {
      return Integer.parseInt(text.strip());
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /** The answer for a message with the defaults: 200, the payload as the body. */
  static Built fromPayload(Message in) throws NodeError {
    return build(in, 200, null, DEFAULT_BODY);
  }

  /**
   * The answer: the status as given, headers and body rendered from the message ({@code {{path}}}
   * in values and body).
   *
   * @throws NodeError if a path in a header or the body is invalid
   */
  static Built build(Message in, int status, Map<String, String> headerTemplates, String body)
      throws NodeError {
    String template = body == null ? DEFAULT_BODY : body;
    String text;
    Map<String, String> headers = new LinkedHashMap<>();
    try {
      text = DEFAULT_BODY.equals(template) ? payloadText(in) : Path.render(template, in);
      if (headerTemplates != null) {
        headerTemplates.forEach((k, v) -> headers.put(k, Path.render(v, in)));
      }
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage(), e);
    }
    boolean hasType = headers.keySet().stream().anyMatch(k -> k.equalsIgnoreCase("content-type"));
    if (!hasType && !text.isEmpty()) {
      headers.put(
          "Content-Type", looksLikeJson(text) ? "application/json" : "text/plain; charset=utf-8");
    }
    byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
    return new Built(new HttpReply(status, headers, bytes), bytes.length);
  }

  /** What {@code {{payload}}} renders: a string as it is, other values as JSON, none as nothing. */
  private static String payloadText(Message in) {
    JsonNode v = in.payload();
    if (v == null || v.isNull()) {
      return "";
    }
    return v.isString() ? v.asString() : v.toString();
  }

  /** Whether the text, ignoring white space at the start, begins like a JSON object or array. */
  private static boolean looksLikeJson(String text) {
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (!Character.isWhitespace(c)) {
        return c == '{' || c == '[';
      }
    }
    return false;
  }
}
