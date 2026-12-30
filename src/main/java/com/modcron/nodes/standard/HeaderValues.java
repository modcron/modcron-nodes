// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.Path;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A header value from its template. A value filled in inside a quoted parameter ({@code
 * filename="{{payload.name}}"}) has its quotes and backslashes escaped (RFC 9110, quoted-pair), so it
 * cannot end the quoted part. Elsewhere a value goes in as it is.
 */
final class HeaderValues {
  private HeaderValues() {}

  /** An escaped opening (literal text), or a placeholder of two or three braces. */
  private static final Pattern PART =
      Pattern.compile("(\\\\\\{\\{)|\\{\\{\\{.*?}}}|\\{\\{.*?}}", Pattern.DOTALL);

  /**
   * @throws IllegalArgumentException as {@link Path#render} does, for a template it refuses
   */
  static String render(String template, Message in) {
    String whole = Path.render(template, in); // refuses a wrong template in its own words
    if (template.indexOf('"') < 0) return whole;
    StringBuilder out = new StringBuilder();
    Matcher m = PART.matcher(template);
    boolean quoted = false;
    int from = 0;
    while (m.find()) {
      if (m.group(1) != null) continue; // stays part of the literal text
      String literal = template.substring(from, m.start());
      quoted = quotedAfter(literal, quoted);
      out.append(Path.render(literal, in));
      String value = Path.render(m.group(), in);
      out.append(quoted ? value.replace("\\", "\\\\").replace("\"", "\\\"") : value);
      from = m.end();
    }
    return out.append(Path.render(template.substring(from), in)).toString();
  }

  /** Whether the template is inside a quoted parameter after this literal text. */
  private static boolean quotedAfter(String literal, boolean quoted) {
    for (int i = 0; i < literal.length(); i++) {
      char c = literal.charAt(i);
      if (quoted && c == '\\') i++;
      else if (c == '"') quoted = !quoted && i > 0 && literal.charAt(i - 1) == '=';
    }
    return quoted;
  }
}
