// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/**
 * The size of a value's JSON text, found by walking the value without writing the text: its
 * characters (escapes counted), whether every one of them is Latin-1 (so Java and the script engine
 * keep the text at one byte a character, otherwise two), and how many values it is made of.
 */
record JsonSize(long chars, boolean latin1, long values) {

  /** Characters a Java string holds at two bytes each start here. */
  private static final char ABOVE_LATIN1 = '\u0100';

  /** Bytes a character of the text takes in a Java string: 1 for Latin-1, otherwise 2. */
  long bytesPerChar() {
    return latin1 ? 1 : 2;
  }

  static JsonSize of(JsonNode root) {
    long chars = 0;
    long values = 0;
    boolean latin1 = true;
    Deque<JsonNode> todo = new ArrayDeque<>();
    if (root != null) todo.push(root);
    else chars = 4; // null
    while (!todo.isEmpty()) {
      JsonNode v = todo.pop();
      values++;
      if (v.isString()) {
        String s = v.asString();
        chars += quoted(s);
        latin1 &= isLatin1(s);
      } else if (v.isObject()) {
        chars += 2 + Math.max(0, v.size() - 1); // braces and commas
        for (Map.Entry<String, JsonNode> e : v.properties()) {
          chars += quoted(e.getKey()) + 1; // the name and its colon
          latin1 &= isLatin1(e.getKey());
          todo.push(e.getValue());
        }
      } else if (v.isArray()) {
        chars += 2 + Math.max(0, v.size() - 1);
        for (JsonNode x : v) todo.push(x);
      } else {
        chars += v.toString().length(); // a number, true, false or null
      }
    }
    return new JsonSize(chars, latin1, values);
  }

  /**
   * The length of a text in JSON as Jackson writes it: quotes, two characters for {@code \" \\ \b
   * \f \n \r \t}, six for another control character.
   */
  private static long quoted(String s) {
    long n = 2 + s.length();
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c == '"' || c == '\\' || c == '\b' || c == '\f' || c == '\n' || c == '\r' || c == '\t') n += 1;
      else if (c < 0x20) n += 5;
    }
    return n;
  }

  private static boolean isLatin1(String s) {
    for (int i = 0; i < s.length(); i++) if (s.charAt(i) >= ABOVE_LATIN1) return false;
    return true;
  }
}
