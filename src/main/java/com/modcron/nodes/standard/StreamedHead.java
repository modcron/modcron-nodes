// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import com.modcron.node.StreamInfo;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;

/**
 * The status and headers of an answer streamed by HTTP Stream In, read from the stream's origin
 * message: hop-by-hop headers dropped, repeated headers kept, and a Content-Length only when it is
 * the length the stream says it carries.
 *
 * @param status 200 to 599
 * @param headers names in lower case, each with its values in order
 * @param length the body's length when known (then sent as Content-Length), else -1 (chunked)
 */
record StreamedHead(int status, Map<String, List<String>> headers, long length) {

  /** Headers that belong to one connection and are never passed on. */
  static final Set<String> HOP_BY_HOP =
      Set.of("connection", "keep-alive", "transfer-encoding", "te", "trailer", "upgrade");

  private static final Pattern ONE_PLACEHOLDER = Pattern.compile("^\\s*\\{\\{([^{}]+)}}\\s*$");

  /** Whether a header is one that is never passed on. */
  static boolean hopByHop(String name) {
    String n = name.toLowerCase(Locale.ROOT);
    return HOP_BY_HOP.contains(n) || n.startsWith("proxy-");
  }

  /**
   * The head for a stream.
   *
   * @throws NodeError when the status is not a number from 200 to 599, or the headers are not an
   *     object
   */
  static StreamedHead of(
      Message origin, String statusTemplate, String headersTemplate, StreamInfo info)
      throws NodeError {
    int status = HttpReplies.statusFrom(statusTemplate, origin);
    Map<String, List<String>> headers = new LinkedHashMap<>();
    JsonNode given = headersOf(origin, headersTemplate);
    if (given != null) {
      for (Map.Entry<String, JsonNode> h : given.properties()) {
        String name = h.getKey().strip().toLowerCase(Locale.ROOT);
        if (name.isEmpty() || hopByHop(name)) {
          continue;
        }
        List<String> values = new ArrayList<>();
        JsonNode v = h.getValue();
        if (v == null || v.isNull()) {
          continue;
        } else if (v.isArray()) {
          for (JsonNode one : v) {
            if (one != null && !one.isNull()) values.add(one.isString() ? one.asString() : one.toString());
          }
        } else {
          values.add(v.isString() ? v.asString() : v.toString());
        }
        if (!values.isEmpty()) {
          headers.computeIfAbsent(name, k -> new ArrayList<>()).addAll(values);
        }
      }
    }
    long known = info == null ? -1 : info.length();
    List<String> said = headers.remove("content-length");
    long length = -1;
    if (known >= 0 && (said == null || said.size() == 1 && said.getFirst().strip().equals(Long.toString(known)))) {
      length = known; // the stream's own length, written as Content-Length; otherwise chunked
    }
    if (!headers.containsKey("content-type") && info != null && info.contentType() != null) {
      headers.put("content-type", List.of(info.contentType()));
    }
    return new StreamedHead(status, headers, length);
  }

  /**
   * The headers object a template names: {@code {{payload.headers}}} reads the object at that path;
   * any other text is rendered and read as a JSON object. Empty means none.
   */
  private static JsonNode headersOf(Message origin, String template) throws NodeError {
    if (template == null || template.isBlank()) {
      return null;
    }
    JsonNode value;
    try {
      Matcher m = ONE_PLACEHOLDER.matcher(template);
      if (m.matches()) {
        value = Path.parse(m.group(1).strip()).read(origin);
      } else {
        String text = Path.render(template, origin);
        value = text.isBlank() ? null : Json.MAPPER.readTree(text);
      }
    } catch (IllegalArgumentException e) {
      throw new NodeError("The answer headers cannot be read: " + e.getMessage(), e);
    } catch (RuntimeException e) {
      throw new NodeError("The answer headers are not a JSON object", e);
    }
    if (value == null || value.isNull() || value.isMissingNode()) {
      return null;
    }
    if (!value.isObject()) {
      throw new NodeError("The answer headers are not an object of names and values");
    }
    return value;
  }
}
