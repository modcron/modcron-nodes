// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The secrets a node's fields fill in for one message, so that its own words can show {@code
 * ‹secret name›} wherever a value would stand: for words that come from elsewhere (a library's
 * refusal quoting the address, a failure naming the host) and are not rendered with {@link
 * Path#renderShown}. Each value is replaced as it is and in the encoded forms a URL gives it.
 * Values are looked up only when a field names a secret; with none, nothing is done.
 */
final class ShownSecrets {
  static final ShownSecrets NONE = new ShownSecrets(Map.of());

  /** Value to its readable form; the longest first, so a value inside another is not cut. */
  private final Map<String, String> forms;

  private ShownSecrets(Map<String, String> forms) {
    this.forms = forms;
  }

  /**
   * The secrets the templates and paths name, with the values this message's node may use. A
   * secret that is not there is left out (its read fails in its own words, which name no value).
   */
  static ShownSecrets of(Message in, Collection<String> templates, Collection<String> paths) {
    List<String> names = new ArrayList<>();
    for (String t : templates) {
      if (t == null || t.indexOf('{') < 0) continue;
      for (String p : Path.templatePaths(t)) addName(p, names);
    }
    for (String p : paths) if (p != null && !p.isBlank()) addName(p.strip(), names);
    if (names.isEmpty()) return NONE;
    Map<String, String> forms = new LinkedHashMap<>();
    for (String name : names) {
      String value = in.secretValue(name);
      if (value == null || value.isEmpty()) continue;
      String shown = Path.shownSecret(name);
      forms.putIfAbsent(value, shown);
      String encoded = componentEncoded(value);
      if (!encoded.equals(value)) forms.putIfAbsent(encoded, shown);
      String plus = encoded.replace("%20", "+");
      if (!plus.equals(encoded)) forms.putIfAbsent(plus, shown);
    }
    if (forms.isEmpty()) return NONE;
    Map<String, String> ordered = new LinkedHashMap<>();
    forms.entrySet().stream()
        .sorted((a, b) -> b.getKey().length() - a.getKey().length())
        .forEach(e -> ordered.put(e.getKey(), e.getValue()));
    return new ShownSecrets(ordered);
  }

  private static void addName(String path, List<String> names) {
    try {
      Path p = Path.parse(path);
      if (p.isSecret() && !names.contains(p.secretName())) names.add(p.secretName());
    } catch (IllegalArgumentException e) {
      // not a path: its own words say so where it is read
    }
  }

  /** The value as {@link Path#renderUrl} encodes a secret in the path or query. */
  private static String componentEncoded(String value) {
    StringBuilder sb = new StringBuilder();
    for (byte b : value.getBytes(java.nio.charset.StandardCharsets.UTF_8)) {
      int c = b & 0xff;
      if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || "-._~".indexOf(c) >= 0)
        sb.append((char) c);
      else sb.append('%').append(Character.toUpperCase(Character.forDigit(c >> 4, 16)))
          .append(Character.toUpperCase(Character.forDigit(c & 0xf, 16)));
    }
    return sb.toString();
  }

  /**
   * The cause to keep under the node's own words: the failure itself, or none once a secret is
   * filled in, as a library's words in it (an address, a header) may hold the value.
   */
  Throwable cause(Throwable e) {
    return forms.isEmpty() ? e : null;
  }

  /** Whether any secret is filled in. */
  boolean any() {
    return !forms.isEmpty();
  }

  /** The words with every filled-in value replaced by its readable form. */
  String words(String text) {
    if (text == null || forms.isEmpty()) return text;
    String t = text;
    for (Map.Entry<String, String> e : forms.entrySet()) t = t.replace(e.getKey(), e.getValue());
    return t;
  }
}
