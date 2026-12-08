// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The text a match is replaced with, read once against its pattern: literal text, and references
 * to groups ({@code $1}, {@code ${name}}, {@code $0} for the whole match), with {@code \} making
 * the next character literal. The same rules as Java's {@code Matcher.appendReplacement}, but read
 * at deploy, so that a reference to a group the pattern does not have is a draft error, and with
 * the length known before it is appended, so that a reference to a large group cannot build more
 * than the node's limit in one step.
 */
final class RegexReplacement {
  /** A piece: literal text, or (when {@code group >= 0}) the text of a group. */
  private record Part(String literal, int group) {}

  private final List<Part> parts;

  private RegexReplacement(List<Part> parts) {
    this.parts = parts;
  }

  /** What went wrong reading a replacement, in words. */
  static final class Bad extends Exception {
    Bad(String words) {
      super(words, null, false, false);
    }
  }

  static RegexReplacement parse(String text, Pattern pattern) throws Bad {
    List<Part> parts = new ArrayList<>();
    StringBuilder literal = new StringBuilder();
    int groups = pattern.matcher("").groupCount();
    int i = 0;
    while (i < text.length()) {
      char c = text.charAt(i++);
      if (c == '\\') {
        if (i >= text.length())
          throw new Bad(
              "The replacement ends with a backslash: write \\\\ for a backslash, or \\$ for a dollar sign.");
        literal.append(text.charAt(i++));
      } else if (c == '$') {
        if (i >= text.length())
          throw new Bad(
              "The replacement ends with $: write \\$ for a dollar sign, or $1 or ${name} for a group.");
        int group;
        if (text.charAt(i) == '{') {
          int close = text.indexOf('}', i);
          if (close < 0)
            throw new Bad("The replacement has '${' without a closing '}' (a group name goes between them).");
          String name = text.substring(i + 1, close);
          Integer number = pattern.namedGroups().get(name);
          if (number == null)
            throw new Bad(
                "The replacement names the group '"
                    + name
                    + "', which the pattern does not have"
                    + namesOf(pattern)
                    + ".");
          group = number;
          i = close + 1;
        } else if (text.charAt(i) >= '0' && text.charAt(i) <= '9') {
          group = text.charAt(i++) - '0';
          if (group > groups)
            throw new Bad(
                "The replacement refers to group $"
                    + group
                    + ", but the pattern has "
                    + (groups == 0 ? "no groups" : groups == 1 ? "1 group" : groups + " groups")
                    + " ($0 is the whole match).");
          // more digits are part of the number while it is still a group of the pattern
          while (i < text.length() && text.charAt(i) >= '0' && text.charAt(i) <= '9') {
            int more = group * 10 + (text.charAt(i) - '0');
            if (more > groups) break;
            group = more;
            i++;
          }
        } else {
          throw new Bad(
              "The replacement has a $ that is not followed by a group number or {name}: write \\$ for a dollar sign.");
        }
        if (!literal.isEmpty()) {
          parts.add(new Part(literal.toString(), -1));
          literal.setLength(0);
        }
        parts.add(new Part(null, group));
      } else {
        literal.append(c);
      }
    }
    if (!literal.isEmpty()) parts.add(new Part(literal.toString(), -1));
    return new RegexReplacement(parts);
  }

  private static String namesOf(Pattern p) {
    if (p.namedGroups().isEmpty()) return " (it has no named groups)";
    return " (its named groups are " + String.join(", ", new java.util.TreeSet<>(p.namedGroups().keySet())) + ")";
  }

  /** How many characters this adds for the match {@code m} has just found. */
  long lengthFor(Matcher m) {
    long n = 0;
    for (Part p : parts) {
      if (p.group < 0) n += p.literal.length();
      else if (m.start(p.group) >= 0) n += m.end(p.group) - m.start(p.group);
    }
    return n;
  }

  /** Appends the replacement for the match {@code m} has just found; a group that took no part adds nothing. */
  void appendTo(StringBuilder out, Matcher m, String text) {
    for (Part p : parts) {
      if (p.group < 0) out.append(p.literal);
      else if (m.start(p.group) >= 0) out.append(text, m.start(p.group), m.end(p.group));
    }
  }
}
