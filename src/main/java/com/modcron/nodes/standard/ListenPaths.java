// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import java.util.List;
import tools.jackson.databind.JsonNode;

/**
 * The paths HTTP In and HTTP Stream In listen on: exact paths and wildcard paths ({@code /api/*}),
 * how they are written and when two of them clash.
 *
 * <p>The listener picks the exact path first, else the longest wildcard prefix; a request with an
 * empty, {@code .} or {@code ..} segment is refused (400), and so is an encoded slash ({@code %2F}).
 */
final class ListenPaths {
  private ListenPaths() {}

  /** The end that makes a path a wildcard path. */
  static final String WILDCARD = "/*";

  /** How matching works, in the words of the Path setting's help. */
  static final String MATCHING_HELP =
      " A path ending in /* is a wildcard: /api/* receives /api and every path under it"
          + " (/api/orders/7), and the message's payload.pathRest holds the rest after the"
          + " prefix, with its leading slash and its encoding as sent (/orders/7; empty for"
          + " /api itself; a trailing slash is kept). A proxy sends it on with HTTP Request's"
          + " Path from the message set to payload.pathRest (not in the URL template, where"
          + " {{...}} would encode / as %2F). An exact path on another node wins over a"
          + " wildcard, and a longer prefix wins over a shorter one (/api/orders/* over /api/*)."
          + " A request whose path has an empty, '.' or '..' segment (/api//x, /api/../x, also with"
          + " ;params such as ..;, and more than one trailing slash) or an"
          + " encoded slash (%2F) is refused with 400, never normalised, so it never leaves its"
          + " prefix. payload.url is the whole URL as the request reached the listener: the"
          + " scheme is the listener's own and the host is the request's Host header: behind a"
          + " reverse proxy that is the proxy's request to the server, as X-Forwarded-* headers"
          + " are not applied (they are in payload.headers).";

  /** A path as the listener compares them: a leading slash, no trailing slash ("/" and "/*" kept). */
  static String key(String path) {
    String p = path == null ? "/" : path.strip();
    if (!p.startsWith("/")) p = "/" + p;
    while (p.length() > 1 && p.endsWith("/")) p = p.substring(0, p.length() - 1);
    return p;
  }

  /** The words for a path that is written wrong, or null. */
  static String problem(String path) {
    String p = path.strip();
    if (p.contains(" ") || p.contains("?")) {
      return "A path has no spaces or query string.";
    }
    String k = key(p);
    String head = k.endsWith(WILDCARD) ? k.substring(0, k.length() - WILDCARD.length()) : k;
    if (head.contains("*")) {
      return "A * may only end the path, as /*: /api/* receives /api and every path under it.";
    }
    String[] segments = head.split("/", -1);
    for (int i = 1; i < segments.length; i++) { // [0] is before the leading slash
      String segment = segments[i];
      if (segment.equals("..") || segment.equals(".") || (segment.isEmpty() && !head.equals("/"))) {
        return "A path has no empty, '.' or '..' segment (no //): the listener refuses requests"
            + " with one.";
      }
    }
    return null;
  }

  /**
   * The words for the path and method another HTTP In or HTTP Stream In node holds on the same
   * listener, or null. The same wildcard path is a clash too; an exact path and a wildcard path, or
   * two wildcards with different prefixes, are not: the listener picks between them.
   *
   * @param mine this node's method, its default already applied
   */
  static String clash(String listener, String path, String mine, DraftView draft) {
    String myListener = HttpIn.listenerOf(listener);
    String myKey = key(path);
    for (String type : List.of("http-in", "http-stream-in")) {
      for (JsonNode other : draft.otherConfigs(type)) {
        JsonNode l = other.get("listener");
        if (!myListener.equals(HttpIn.listenerOf(l == null || l.isNull() ? null : l.asString()))) {
          continue;
        }
        JsonNode p = other.get("path");
        if (p == null || !p.isString() || !key(p.asString()).equals(myKey)) {
          continue;
        }
        JsonNode m = other.get("method");
        String given = m == null || m.isNull() ? null : m.asString();
        String theirs =
            type.equals("http-in")
                ? (given == null || given.isBlank() ? "POST" : given.strip().toUpperCase())
                : HttpStreamIn.methodOf(given);
        if (mine.equals(theirs) || mine.equals("ANY") || theirs.equals("ANY")) {
          return "The path "
              + myKey
              + " is already used by another "
              + (type.equals("http-in") ? "HTTP In" : "HTTP Stream In")
              + " node for "
              + (mine.equals(theirs) ? mine : mine + " and " + theirs)
              + ". A path and method belong to one node, of HTTP In or HTTP Stream In.";
        }
      }
    }
    return null;
  }
}
