// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Finds the names a JS Function script assigns without declaring them ({@code total = 0;} with no
 * {@code let}, {@code const} or {@code var}), for the draft check's warning: in a sloppy script that
 * sets a global, which a JS Function refuses. A scan of the script's tokens, never a run of it.
 *
 * <p>It leans towards silence: every name that appears where a declaration, a parameter, a catch
 * binding, a function or class name or a destructuring pattern can bind one counts as declared,
 * anywhere in the script. So it misses some (a name declared in one function and assigned in
 * another) and should name none that is declared. The run time says the same words for any it
 * misses.
 */
final class UndeclaredAssignments {
  private UndeclaredAssignments() {}

  private enum Kind {
    NAME,
    PUNCT,
    OTHER // a string, a number, a regular expression or a template
  }

  private record Token(Kind kind, String text, boolean newlineBefore) {}

  private static final Set<String> KEYWORDS =
      Set.of(
          "break", "case", "catch", "class", "const", "continue", "debugger", "default", "delete",
          "do", "else", "export", "extends", "false", "finally", "for", "function", "if",
          "import", "in", "instanceof", "let", "new", "null", "return", "super", "switch", "this",
          "throw", "true", "try", "typeof", "var", "void", "while", "with", "yield", "await",
          "async", "of", "static", "get", "set");

  /** The names a script reaches the global object by. */
  private static final Set<String> GLOBAL_OBJECT = Set.of("globalThis", "window", "self");

  private static final Set<String> ASSIGNMENTS =
      Set.of(
          "=", "+=", "-=", "*=", "/=", "%=", "**=", "<<=", ">>=", ">>>=", "&=", "|=", "^=", "&&=",
          "||=", "??=");

  /** Longest first, so the scan takes the longest punctuator that fits. */
  private static final String[] PUNCTUATORS = {
    ">>>=", "...", "===", "!==", "**=", "<<=", ">>=", ">>>", "&&=", "||=", "??=", "=>", "==",
    "!=", "<=", ">=", "&&", "||", "??", "?.", "++", "--", "+=", "-=", "*=", "/=", "%=", "&=",
    "|=", "^=", "**", "<<", ">>"
  };

  /**
   * The names, in the order they are first assigned, that the script assigns and never declares,
   * leaving out {@code message}, {@code context} and {@code log} (the function's own parameters).
   * Empty when the script cannot be scanned (an unclosed string or comment: the parse reports it).
   */
  static List<String> in(String code) {
    return in(code, Set.of());
  }

  /**
   * As {@link #in(String)}, and also a new name set on the global object ({@code globalThis.total =
   * 0}, {@code window.} or {@code self.} likewise): one that is not among {@code builtIns}, the
   * names the global object has.
   */
  static List<String> in(String code, Set<String> builtIns) {
    List<Token> tokens;
    try {
      tokens = tokens(code);
    } catch (IllegalArgumentException e) {
      return List.of();
    }
    Set<String> declared = declared(tokens);
    declared.addAll(Set.of("message", "context", "log", "arguments", "undefined", "NaN", "Infinity"));
    Set<String> found = new LinkedHashSet<>();
    for (int i = 0; i < tokens.size(); i++) {
      Token t = tokens.get(i);
      if (t.kind() != Kind.NAME || KEYWORDS.contains(t.text()) || declared.contains(t.text())) {
        continue;
      }
      Token before = i > 0 ? tokens.get(i - 1) : null;
      if (before != null && (is(before, ".") || is(before, "?."))) {
        // a property, unless it is a new name set on the global object (globalThis.total = 0)
        Token owner = i > 1 ? tokens.get(i - 2) : null;
        Token ownerBefore = i > 2 ? tokens.get(i - 3) : null;
        boolean onGlobal =
            is(before, ".")
                && owner != null
                && owner.kind() == Kind.NAME
                && GLOBAL_OBJECT.contains(owner.text())
                && !declared.contains(owner.text())
                && (ownerBefore == null
                    || !(is(ownerBefore, ".") || is(ownerBefore, "?.")));
        if (!onGlobal || builtIns.contains(t.text())) {
          continue;
        }
      }
      Token after = i + 1 < tokens.size() ? tokens.get(i + 1) : null;
      boolean assigned = after != null && after.kind() == Kind.PUNCT
          && ASSIGNMENTS.contains(after.text());
      boolean stepped =
          (after != null && (is(after, "++") || is(after, "--")) && !after.newlineBefore())
              || (before != null && (is(before, "++") || is(before, "--")));
      if (!assigned && !stepped) {
        continue;
      }
      if (assigned && is(after, "=") && before != null && (is(before, "{") || is(before, ","))
          && insideBraces(tokens, i)) {
        continue; // a default in a destructuring pattern or shorthand: {a = 1}
      }
      found.add(t.text());
    }
    return List.copyOf(found);
  }

  /**
   * The built-in properties the script assigns, as written ({@code Array.prototype.last}, {@code
   * Math.random}, {@code JSON.secret}): a chain of names after a dot, rooted at one of {@code
   * globals} that the script does not declare itself, followed by an assignment, {@code ++} or
   * {@code --}. In a frozen realm such a write is ignored (an error in strict mode). Empty when the
   * script cannot be scanned.
   */
  static List<String> builtInWrites(String code, Set<String> globals) {
    List<Token> tokens;
    try {
      tokens = tokens(code);
    } catch (IllegalArgumentException e) {
      return List.of();
    }
    Set<String> declared = declared(tokens);
    Set<String> found = new LinkedHashSet<>();
    for (int i = 0; i < tokens.size(); i++) {
      Token t = tokens.get(i);
      if (t.kind() != Kind.NAME || !globals.contains(t.text()) || declared.contains(t.text())) {
        continue;
      }
      Token before = i > 0 ? tokens.get(i - 1) : null;
      if (before != null && (is(before, ".") || is(before, "?."))) {
        continue; // a property of something else
      }
      if (GLOBAL_OBJECT.contains(t.text())
          && i + 2 < tokens.size() && is(tokens.get(i + 1), ".")
          && tokens.get(i + 2).kind() == Kind.NAME
          && !globals.contains(tokens.get(i + 2).text())) {
        continue; // a new global, not a built-in: in() names it
      }
      StringBuilder path = new StringBuilder(t.text());
      int j = i + 1;
      while (j + 1 < tokens.size() && is(tokens.get(j), ".")
          && tokens.get(j + 1).kind() == Kind.NAME) {
        path.append('.').append(tokens.get(j + 1).text());
        j += 2;
      }
      if (j == i + 1 || j >= tokens.size()) {
        continue; // the global itself, or nothing after the chain
      }
      Token after = tokens.get(j);
      boolean write =
          (after.kind() == Kind.PUNCT && ASSIGNMENTS.contains(after.text()))
              || ((is(after, "++") || is(after, "--")) && !after.newlineBefore())
              || (before != null && (is(before, "++") || is(before, "--")));
      if (write) {
        found.add(path.toString());
      }
    }
    return List.copyOf(found);
  }

  /**
   * The store names the script gives {@code store(...)} as a plain string literal ({@code
   * store('orders')}, {@code store("server/rates")}), each once, in order, by the same scan. A call
   * on something else ({@code cache.store('x')}), a name built at run time or a literal with an
   * escape is left out. Empty when the script cannot be scanned, or binds a {@code store} of its
   * own anywhere (a function, a variable or a parameter of that name).
   */
  static List<String> storeLiterals(String code) {
    return callLiterals(code, "store");
  }

  /**
   * The names given as a plain literal to a call of the global {@code function} ({@code
   * flowLog('signups')}), in order and once each; none when the code declares a name of its own
   * for it.
   */
  static List<String> callLiterals(String code, String function) {
    List<Token> tokens;
    try {
      tokens = tokens(code);
    } catch (IllegalArgumentException e) {
      return List.of();
    }
    if (declared(tokens).contains(function)) return List.of();
    Set<String> found = new LinkedHashSet<>();
    for (int i = 0; i + 3 < tokens.size(); i++) {
      Token t = tokens.get(i);
      Token lit = tokens.get(i + 2);
      if (t.kind() == Kind.NAME
          && t.text().equals(function)
          && (i == 0 || !(is(tokens.get(i - 1), ".") || is(tokens.get(i - 1), "?.")))
          && is(tokens.get(i + 1), "(")
          && lit.kind() == Kind.OTHER
          && lit.text().length() >= 2
          && (lit.text().charAt(0) == '\'' || lit.text().charAt(0) == '"')
          && lit.text().indexOf('\\') < 0
          && is(tokens.get(i + 3), ")")) {
        found.add(lit.text().substring(1, lit.text().length() - 1));
      }
    }
    return new ArrayList<>(found);
  }

  private static boolean is(Token t, String text) {
    return t.kind() == Kind.PUNCT && t.text().equals(text);
  }

  /** Whether the nearest unclosed bracket before i is a brace that opens an object or pattern. */
  private static boolean insideBraces(List<Token> tokens, int i) {
    int depth = 0;
    for (int j = i - 1; j >= 0; j--) {
      Token t = tokens.get(j);
      if (is(t, ")") || is(t, "]") || is(t, "}")) {
        depth++;
      } else if (is(t, "(") || is(t, "[") || is(t, "{")) {
        if (depth == 0) {
          if (!is(t, "{")) {
            return false;
          }
          Token b = j > 0 ? tokens.get(j - 1) : null;
          // A block opens after ), =>, a keyword such as else or do, ; or another brace; an object
          // or a pattern after =, (, a comma, :, [ or return.
          return b != null
              && (is(b, "=") || is(b, "(") || is(b, ",") || is(b, ":") || is(b, "[")
                  || (b.kind() == Kind.NAME && b.text().equals("return")));
        }
        depth--;
      }
    }
    return false;
  }

  /** Every name the script could be binding somewhere (see the class comment). */
  private static Set<String> declared(List<Token> tokens) {
    Set<String> names = new HashSet<>();
    for (int i = 0; i < tokens.size(); i++) {
      Token t = tokens.get(i);
      if (t.kind() == Kind.NAME) {
        switch (t.text()) {
          case "var", "let", "const" -> declarations(tokens, i + 1, names);
          case "function", "class" -> {
            if (i + 1 < tokens.size() && tokens.get(i + 1).kind() == Kind.NAME) {
              names.add(tokens.get(i + 1).text());
            }
          }
          case "catch" -> {
            if (i + 1 < tokens.size() && is(tokens.get(i + 1), "(")) {
              namesIn(tokens, i + 1, names);
            }
          }
          default -> {}
        }
        // a single arrow parameter: x => ...
        if (i + 1 < tokens.size() && is(tokens.get(i + 1), "=>")) {
          names.add(t.text());
        }
      } else if (is(t, "(")) {
        int close = closing(tokens, i);
        // parameters: (a, b) => ..., function f(a, b) {...}, method(a, b) {...}
        boolean arrow = close + 1 < tokens.size() && is(tokens.get(close + 1), "=>");
        boolean body =
            close + 1 < tokens.size()
                && is(tokens.get(close + 1), "{")
                && i > 0
                && (tokens.get(i - 1).kind() == Kind.NAME
                    && !Set.of("if", "while", "for", "switch", "catch", "with")
                        .contains(tokens.get(i - 1).text()));
        if (arrow || body) {
          namesIn(tokens, i, names);
        }
      }
    }
    return names;
  }

  /**
   * The names a var, let or const binds, from the token after the keyword: a name, or every name in
   * a pattern, then the same after each comma at the declaration's own depth; an initializer is
   * skipped. Ends at a semicolon, a new line not followed by a comma, or a closing bracket.
   */
  private static void declarations(List<Token> tokens, int from, Set<String> names) {
    int i = from;
    while (i < tokens.size()) {
      Token t = tokens.get(i);
      if (t.kind() == Kind.NAME) {
        names.add(t.text());
        i++;
      } else if (is(t, "{") || is(t, "[")) {
        namesIn(tokens, i, names);
        i = closing(tokens, i) + 1;
      } else {
        return;
      }
      // skip an initializer, or "of"/"in" in a for head, up to a comma at this depth
      int depth = 0;
      while (i < tokens.size()) {
        Token u = tokens.get(i);
        if (depth == 0 && (is(u, ";") || is(u, ")") || is(u, "]") || is(u, "}"))) {
          return;
        }
        if (depth == 0 && is(u, ",")) {
          i++;
          break;
        }
        if (depth == 0 && u.newlineBefore() && i > from + 1 && !is(u, ",")
            && !continues(tokens.get(i - 1))) {
          return;
        }
        if (is(u, "(") || is(u, "[") || is(u, "{")) {
          depth++;
        } else if (is(u, ")") || is(u, "]") || is(u, "}")) {
          depth--;
        }
        i++;
      }
    }
  }

  /** Whether a line ending in this token must go on (an operator, an opening bracket, a comma). */
  private static boolean continues(Token t) {
    return t.kind() == Kind.PUNCT && !is(t, ")") && !is(t, "]") && !is(t, "}");
  }

  /** Adds every name between the bracket at {@code open} and its closing one. */
  private static void namesIn(List<Token> tokens, int open, Set<String> names) {
    int close = closing(tokens, open);
    for (int j = open + 1; j < close; j++) {
      Token t = tokens.get(j);
      if (t.kind() == Kind.NAME && !KEYWORDS.contains(t.text())) {
        names.add(t.text());
      }
    }
  }

  /** The index of the bracket that closes the one at {@code open}, or the last token. */
  private static int closing(List<Token> tokens, int open) {
    int depth = 0;
    for (int j = open; j < tokens.size(); j++) {
      Token t = tokens.get(j);
      if (is(t, "(") || is(t, "[") || is(t, "{")) {
        depth++;
      } else if (is(t, ")") || is(t, "]") || is(t, "}")) {
        if (--depth == 0) {
          return j;
        }
      }
    }
    return tokens.size() - 1;
  }

  /**
   * The script's tokens: names, punctuators, and the rest as one token each (strings, numbers,
   * regular expressions, templates, whose ${...} parts are scanned as code). Comments are skipped.
   *
   * @throws IllegalArgumentException if a string, comment or template is not closed
   */
  private static List<Token> tokens(String s) {
    List<Token> out = new ArrayList<>();
    scan(s, 0, s.length(), out, false);
    return out;
  }

  /** Scans s[from, to); in a template part, ends at the } that closes it and returns its index. */
  private static int scan(String s, int from, int to, List<Token> out, boolean templatePart) {
    int i = from;
    boolean newline = false;
    int braces = 0;
    while (i < to) {
      char c = s.charAt(i);
      if (c == '\n' || c == '\r' || c == '\u2028' || c == '\u2029') {
        newline = true;
        i++;
      } else if (Character.isWhitespace(c) || c == '\uFEFF' || c == '\u00A0') {
        i++;
      } else if (c == '/' && i + 1 < to && s.charAt(i + 1) == '/') {
        while (i < to && s.charAt(i) != '\n' && s.charAt(i) != '\r') {
          i++;
        }
      } else if (c == '/' && i + 1 < to && s.charAt(i + 1) == '*') {
        int end = s.indexOf("*/", i + 2);
        if (end < 0 || end >= to) {
          throw new IllegalArgumentException("comment");
        }
        if (s.substring(i, end).indexOf('\n') >= 0) {
          newline = true;
        }
        i = end + 2;
      } else if (c == '\'' || c == '"') {
        int start = i;
        i = quoted(s, i, to, c);
        out.add(new Token(Kind.OTHER, s.substring(start, i), newline)); // the literal, quotes too
        newline = false;
      } else if (c == '`') {
        i = template(s, i, to, out);
        out.add(new Token(Kind.OTHER, "t", newline));
        newline = false;
      } else if (Character.isJavaIdentifierStart(c) || c == '\\') {
        int start = i;
        while (i < to && (Character.isJavaIdentifierPart(s.charAt(i)) || s.charAt(i) == '\\')) {
          i++;
        }
        out.add(new Token(Kind.NAME, s.substring(start, i), newline));
        newline = false;
      } else if (Character.isDigit(c) || (c == '.' && i + 1 < to && Character.isDigit(s.charAt(i + 1)))) {
        while (i < to && (Character.isLetterOrDigit(s.charAt(i)) || s.charAt(i) == '.'
            || s.charAt(i) == '_' || ((s.charAt(i) == '+' || s.charAt(i) == '-')
                && (s.charAt(i - 1) == 'e' || s.charAt(i - 1) == 'E')))) {
          i++;
        }
        out.add(new Token(Kind.OTHER, "n", newline));
        newline = false;
      } else if (c == '/' && regexAllowed(out)) {
        i = regex(s, i, to);
        out.add(new Token(Kind.OTHER, "r", newline));
        newline = false;
      } else {
        if (templatePart) {
          if (c == '{') {
            braces++;
          } else if (c == '}') {
            if (braces == 0) {
              return i;
            }
            braces--;
          }
        }
        String p = String.valueOf(c);
        for (String candidate : PUNCTUATORS) {
          if (s.startsWith(candidate, i) && i + candidate.length() <= to) {
            p = candidate;
            break;
          }
        }
        // ?. before a digit is ? and .5
        if (p.equals("?.") && i + 2 < to && Character.isDigit(s.charAt(i + 2))) {
          p = "?";
        }
        out.add(new Token(Kind.PUNCT, p, newline));
        newline = false;
        i += p.length();
      }
    }
    if (templatePart) {
      throw new IllegalArgumentException("template");
    }
    return i;
  }

  private static int quoted(String s, int i, int to, char quote) {
    int j = i + 1;
    while (j < to) {
      char c = s.charAt(j);
      if (c == '\\') {
        j += 2;
      } else if (c == quote) {
        return j + 1;
      } else if (c == '\n') {
        throw new IllegalArgumentException("string");
      } else {
        j++;
      }
    }
    throw new IllegalArgumentException("string");
  }

  /** Skips a template, scanning each ${...} as code into out; returns the index after it. */
  private static int template(String s, int i, int to, List<Token> out) {
    int j = i + 1;
    while (j < to) {
      char c = s.charAt(j);
      if (c == '\\') {
        j += 2;
      } else if (c == '`') {
        return j + 1;
      } else if (c == '$' && j + 1 < to && s.charAt(j + 1) == '{') {
        out.add(new Token(Kind.PUNCT, "(", false));
        j = scan(s, j + 2, to, out, true) + 1;
        out.add(new Token(Kind.PUNCT, ")", false));
      } else {
        j++;
      }
    }
    throw new IllegalArgumentException("template");
  }

  private static int regex(String s, int i, int to) {
    int j = i + 1;
    boolean inClass = false;
    while (j < to) {
      char c = s.charAt(j);
      if (c == '\\') {
        j += 2;
        continue;
      }
      if (c == '\n') {
        throw new IllegalArgumentException("regex");
      }
      if (c == '[') {
        inClass = true;
      } else if (c == ']') {
        inClass = false;
      } else if (c == '/' && !inClass) {
        j++;
        while (j < to && Character.isLetter(s.charAt(j))) {
          j++;
        }
        return j;
      }
      j++;
    }
    throw new IllegalArgumentException("regex");
  }

  /** Whether a / here starts a regular expression rather than a division. */
  private static boolean regexAllowed(List<Token> out) {
    if (out.isEmpty()) {
      return true;
    }
    Token last = out.getLast();
    return switch (last.kind()) {
      case OTHER -> false;
      case NAME ->
          Set.of("return", "typeof", "instanceof", "in", "of", "new", "delete", "void", "throw",
                  "case", "do", "else", "yield", "await")
              .contains(last.text());
      case PUNCT -> !is(last, ")") && !is(last, "]") && !is(last, "}");
    };
  }
}
