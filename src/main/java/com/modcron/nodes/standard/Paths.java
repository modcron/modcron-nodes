// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Path;
import com.modcron.node.Problem;
import java.util.List;
import tools.jackson.databind.JsonNode;

/** Small helpers shared by the standard nodes. */
final class Paths {
  private Paths() {}

  /** Adds an error for the field if the text is not a valid path. */
  static void checkPath(String field, String text, List<Problem> problems) {
    if (text == null || text.isBlank()) {
      problems.add(Problem.error(field, "A path is required."));
      return;
    }
    try {
      Path.parse(text);
    } catch (IllegalArgumentException e) {
      problems.add(Problem.error(field, e.getMessage()));
    }
  }

  /** Adds an error for the field if the text holds an invalid {{path}}. */
  static void checkTemplate(String field, String template, List<Problem> problems) {
    for (String p : Path.templatePaths(template)) {
      try {
        Path.parse(p);
      } catch (IllegalArgumentException e) {
        problems.add(Problem.error(field, "Invalid path in {{" + p + "}}: " + e.getMessage()));
      }
    }
  }

  /** Whether the template names a secret ({{secrets.name}}). */
  static boolean namesSecret(String template) {
    if (template == null || template.indexOf('{') < 0) return false;
    for (String p : Path.templatePaths(template)) {
      try {
        if (Path.parse(p).isSecret()) return true;
      } catch (IllegalArgumentException e) {
        // not a path: said where it is read
      }
    }
    return false;
  }

  /**
   * The rendered text as a node's words show it: {@code rendered} itself, or, where the template
   * names a secret, the same rendering with {@code ‹secret name›} in place of each value.
   */
  static String shown(String template, com.modcron.node.Message message, String rendered) {
    if (!namesSecret(template)) return rendered;
    String s = Path.renderShown(template, message);
    return rendered != null && rendered.equals(rendered.strip()) ? s.strip() : s;
  }

  /** Renders {{path}} templates inside the strings of a JSON value (deeply). */
  static JsonNode renderStrings(JsonNode value, com.modcron.node.Message message) {
    if (value == null) {
      return null;
    }
    if (value.isString()) {
      String s = value.asString();
      if (s.indexOf('{') < 0) {
        return value;
      }
      return tools.jackson.databind.node.JsonNodeFactory.instance.stringNode(
          Path.render(s, message));
    }
    return value;
  }
}
