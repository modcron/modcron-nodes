// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;

/**
 * What HTTP Request takes from the message when it is asked to: the end of the URL's path, the
 * query and the headers, as HTTP In and HTTP Stream In put them in the payload (a proxy sends on
 * what it was sent).
 */
final class FromMessage {
  private FromMessage() {}

  /** Headers this node never sends on, besides the hop-by-hop ones (see {@link StreamedHead}). */
  private static final Set<String> NOT_SENT =
      Set.of("host", "content-length", "expect", "accept-encoding");

  /** The most of a value quoted in a refusal. */
  private static final int QUOTED = 40;

  static String clip(String text) {
    String t = text.strip();
    return t.length() <= QUOTED ? t : t.substring(0, QUOTED) + "…";
  }

  private static JsonNode read(Message in, String path) throws NodeError {
    try {
      return Path.parse(path.strip()).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot read " + path.strip() + ": " + Why.of(e), e);
    }
  }

  private static boolean none(JsonNode v) {
    return v == null || v.isNull() || v.isMissingNode();
  }

  /** Whether a header is one this node does not send on. */
  static boolean notSent(String lowerName) {
    return StreamedHead.hopByHop(lowerName) || NOT_SENT.contains(lowerName);
  }

  /**
   * The headers at the path, by lower-case name with their values in order: nothing when the path
   * is empty or nothing is there. Text, numbers and booleans are one value; a list is several
   * (Set-Cookie is one). Names that are not sent on are left out.
   *
   * @throws NodeError when what is there is not an object of names and values
   */
  static Map<String, List<String>> headers(Message in, String path) throws NodeError {
    Map<String, List<String>> out = new LinkedHashMap<>();
    if (path == null || path.isBlank()) {
      return out;
    }
    JsonNode given = read(in, path);
    if (none(given)) {
      return out;
    }
    if (!given.isObject()) {
      throw new NodeError(
          "The headers at " + path.strip() + " are not an object of names and values.");
    }
    for (Map.Entry<String, JsonNode> h : given.properties()) {
      String name = h.getKey().strip().toLowerCase(Locale.ROOT);
      if (name.isEmpty() || notSent(name)) {
        continue;
      }
      List<String> values = new ArrayList<>();
      JsonNode v = h.getValue();
      if (v.isArray()) {
        for (JsonNode one : v) {
          add(values, one, name, path);
        }
      } else {
        add(values, v, name, path);
      }
      if (!values.isEmpty()) {
        out.computeIfAbsent(name, k -> new ArrayList<>()).addAll(values);
      }
    }
    return out;
  }

  private static void add(List<String> values, JsonNode v, String name, String path)
      throws NodeError {
    if (none(v)) {
      return;
    }
    if (v.isObject() || v.isArray()) {
      throw new NodeError("The header '" + name + "' at " + path.strip() + " is not text.");
    }
    values.add(v.isString() ? v.asString() : v.toString());
  }

  /**
   * The URL with the message's path added to the end of its path and the message's query added to
   * its query. Either path may be empty (nothing is added).
   *
   * @throws NodeError when the path is not text with no . or .. part, or the query is not an
   *     object of names and values
   */
  static String url(String url, Message in, String pathFrom, String queryFrom) throws NodeError {
    String tail = "";
    int cut = url.indexOf('#');
    if (cut >= 0) {
      tail = url.substring(cut);
      url = url.substring(0, cut);
    }
    String query = "";
    cut = url.indexOf('?');
    if (cut >= 0) {
      query = url.substring(cut + 1);
      url = url.substring(0, cut);
    }
    if (pathFrom != null && !pathFrom.isBlank()) {
      JsonNode p = read(in, pathFrom);
      if (!none(p)) {
        if (!p.isString()) {
          throw new NodeError("The path at " + pathFrom.strip() + " is not text.");
        }
        url = joinPath(url, p.asString(), pathFrom.strip());
      }
    }
    if (queryFrom != null && !queryFrom.isBlank()) {
      JsonNode q = read(in, queryFrom);
      if (!none(q)) {
        if (!q.isObject()) {
          throw new NodeError(
              "The query at " + queryFrom.strip() + " is not an object of names and values.");
        }
        StringBuilder sb = new StringBuilder(query);
        for (Map.Entry<String, JsonNode> e : q.properties()) {
          JsonNode v = e.getValue();
          if (v.isArray()) {
            for (JsonNode one : v) {
              appendPair(sb, e.getKey(), one, queryFrom);
            }
          } else {
            appendPair(sb, e.getKey(), v, queryFrom);
          }
        }
        query = sb.toString();
      }
    }
    return url + (query.isEmpty() ? "" : "?" + query) + tail;
  }

  private static void appendPair(StringBuilder sb, String name, JsonNode v, String path)
      throws NodeError {
    if (none(v)) {
      return;
    }
    if (v.isObject() || v.isArray()) {
      throw new NodeError("The query value '" + clip(name) + "' at " + path.strip() + " is not text.");
    }
    if (sb.length() > 0) {
      sb.append('&');
    }
    sb.append(encode(name)).append('=').append(encode(v.isString() ? v.asString() : v.toString()));
  }

  private static String joinPath(String url, String path, String where) throws NodeError {
    String[] parts = path.split("/", -1);
    StringBuilder sb = new StringBuilder(url.endsWith("/") ? url.substring(0, url.length() - 1) : url);
    for (int i = 0; i < parts.length; i++) {
      String part = parts[i];
      String plain = part.replace("%2E", ".").replace("%2e", ".");
      if (plain.equals(".") || plain.equals("..")) {
        throw new NodeError(
            "The path at " + where + " has a '" + part + "' part, which is refused: it could"
                + " leave the URL's path.");
      }
      String upper = part.toUpperCase(Locale.ROOT);
      if (upper.contains("%2F") || upper.contains("%5C")) {
        throw new NodeError(
            "The path at " + where + " has an encoded slash or backslash (%2F or %5C), which is"
                + " refused: a server may read it as a step out of the URL's path.");
      }
      if (i == 0 && part.isEmpty()) {
        continue; // the leading /
      }
      sb.append('/').append(encodePathPart(part));
    }
    if (parts.length == 1 && parts[0].isEmpty()) {
      return url; // an empty path adds nothing
    }
    return sb.toString();
  }

  /**
   * A part of a path that is already percent-encoded, as sent: what is there is kept ({@code %20}
   * stays {@code %20}, never {@code %2520}); only what a path may not hold (a space, a non-ASCII
   * character, ? and #, a % not followed by two hex digits) is encoded.
   */
  static String encodePathPart(String part) {
    StringBuilder sb = new StringBuilder();
    byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
    for (int i = 0; i < bytes.length; i++) {
      int c = bytes[i] & 0xff;
      boolean hex2 =
          c == '%'
              && i + 2 < bytes.length
              && Character.digit(bytes[i + 1], 16) >= 0
              && Character.digit(bytes[i + 2], 16) >= 0;
      if (hex2 || (c < 0x80 && "-._~!$&'()*+,;=:@%".indexOf(c) >= 0 && c != '%')
          || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
        sb.append((char) c);
      } else {
        sb.append('%').append("0123456789ABCDEF".charAt(c >> 4)).append("0123456789ABCDEF".charAt(c & 15));
      }
    }
    return sb.toString();
  }

  /** Percent-encodes all but letters, digits and - . _ ~ (a space is %20). */
  static String encode(String text) {
    StringBuilder sb = new StringBuilder();
    for (byte b : text.getBytes(StandardCharsets.UTF_8)) {
      int c = b & 0xff;
      if ((c >= 'a' && c <= 'z')
          || (c >= 'A' && c <= 'Z')
          || (c >= '0' && c <= '9')
          || c == '-'
          || c == '.'
          || c == '_'
          || c == '~') {
        sb.append((char) c);
      } else {
        sb.append('%').append("0123456789ABCDEF".charAt(c >> 4)).append("0123456789ABCDEF".charAt(c & 15));
      }
    }
    return sb.toString();
  }
}
