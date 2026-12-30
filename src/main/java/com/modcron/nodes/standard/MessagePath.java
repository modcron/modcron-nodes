// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Refuses a value from the message that leads a file setting out of the folder it names: whoever
 * sends the message may choose a name there, not another place. What the flow's author typed in the
 * setting is never refused.
 */
final class MessagePath {
  private MessagePath() {}

  /** Roots whose values the server's operator sets, not the message. */
  private static final Set<String> SET_BY_THE_OPERATOR = Set.of("vars", "secrets");

  /**
   * A run of the filled-in text.
   *
   * @param placeholder the {{path}} the message filled in, or null for text the message has no say in
   */
  private record Piece(String text, String placeholder) {}

  /**
   * Refuses a ".." part of the filled-in path unless both dots stand in the author's text, and,
   * unless a folder may be named, a value that leaves the end of the path empty: files:out/{{x}}
   * would then name out itself.
   *
   * <p>A value such as //host/a or C:/a after other text is taken: a file area reads it as plain
   * parts inside the folder.
   *
   * @param template a template that {@link Path#render} takes
   * @param folder whether the setting may name a folder, where an empty value means the one before it
   */
  static void check(String field, String template, Message in, boolean folder) throws NodeError {
    List<Piece> pieces = pieces(template, in);
    StringBuilder all = new StringBuilder();
    for (Piece p : pieces) all.append(p.text());
    String text = all.toString();
    if (text.isBlank()) throw new NodeError(field + " is empty once the message is filled in.");
    refuseClimbing(field, text, pieces);
    if (!folder) refuseEmptyEnd(field, text, pieces);
  }

  /** Past the first colon, when it stands before any slash; else 0. */
  private static int afterArea(String text) {
    for (int i = 0; i < text.length(); i++) {
      if (text.charAt(i) == ':') return i + 1;
      if (separator(text.charAt(i))) return 0;
    }
    return 0;
  }

  /**
   * White space around the whole path does not hide a "..". After an area's colon it does: a file
   * area reads " .." as the name of a folder.
   */
  private static void refuseClimbing(String field, String text, List<Piece> pieces)
      throws NodeError {
    int first = text.length() - text.stripLeading().length();
    int end = text.stripTrailing().length();
    int start = first;
    for (int i = start; i <= end; i++) {
      // an area's colon ends a part too: in files:../x that is "..", not "files:.."
      boolean area = i < end && start == first && text.charAt(i) == ':';
      if (i < end && !area && !separator(text.charAt(i))) continue;
      if (i - start == 2 && text.startsWith("..", start)) {
        int last = pieceAt(start + 1, pieces);
        for (int p = pieceAt(start, pieces); p <= last; p++)
          if (pieces.get(p).placeholder() != null)
            throw new NodeError(
                field
                    + " is refused: the value of "
                    + pieces.get(p).placeholder()
                    + " in the message brings a \"..\" into the path, so the message could choose a"
                    + " place outside the one the setting names.");
      }
      start = i + 1;
    }
  }

  /** A name of white space only is a name: a file may be called so. */
  private static void refuseEmptyEnd(String field, String text, List<Piece> pieces)
      throws NodeError {
    int start = afterArea(text);
    int named = start - 1; // where the last part that is a name ends
    for (int i = start; i <= text.length(); i++) {
      if (i < text.length() && !separator(text.charAt(i))) continue;
      String part = text.substring(start, i);
      if (!part.isEmpty() && !part.equals(".")) named = i;
      start = i + 1;
    }
    int at = 0;
    for (Piece p : pieces) {
      if (p.placeholder() != null && at > named)
        throw new NodeError(
            field
                + " is refused: the value of "
                + p.placeholder()
                + " in the message leaves the end of the path empty, so the path would name the"
                + " folder before it, not a file in that folder.");
      at += p.text().length();
    }
  }

  /** A backslash too: file areas read it as a slash. */
  private static boolean separator(char c) {
    return c == '/' || c == '\\';
  }

  /** The index of the piece that holds the character at this place of the whole text. */
  private static int pieceAt(int place, List<Piece> pieces) {
    int end = 0;
    for (int p = 0; p < pieces.size(); p++) {
      end += pieces.get(p).text().length();
      if (place < end) return p;
    }
    throw new IllegalStateException("No character " + place);
  }

  /** Splits a template as {@link Path#render} reads it; each placeholder is rendered by it alone. */
  private static List<Piece> pieces(String template, Message in) {
    List<Piece> pieces = new ArrayList<>();
    StringBuilder typed = new StringBuilder();
    int i = 0;
    while (i < template.length()) {
      if (template.startsWith("\\{{", i)) {
        typed.append("{{");
        i += 3;
      } else if (template.startsWith("{{", i)) {
        String close = template.startsWith("{{{", i) ? "}}}" : "}}";
        int end = template.indexOf(close, i + close.length());
        // unclosed: the rest, which Path.render refuses in its own words
        String slot = template.substring(i, end < 0 ? template.length() : end + close.length());
        String value = Path.render(slot, in);
        String root = Path.parse(Path.templatePaths(slot).getFirst()).root();
        pieces.add(new Piece(typed.toString(), null));
        typed.setLength(0);
        pieces.add(new Piece(value, SET_BY_THE_OPERATOR.contains(root) ? null : slot));
        i += slot.length();
      } else {
        typed.append(template.charAt(i++));
      }
    }
    pieces.add(new Piece(typed.toString(), null));
    return pieces;
  }
}
