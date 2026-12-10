// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryEstimate;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.exc.StreamConstraintsException;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.json.JsonMapper;

/**
 * The one JSON mapper of this plugin. Every JSON a node parses from outside input goes through it,
 * so nothing nested deeper than {@link #MAX_NESTING_DEPTH} levels gets in (a payload
 * just under Jackson's own limit of 500 broke the message log's writer).
 */
final class Json {
  private Json() {}

  /** The deepest nesting an outside JSON may have. Core's Server API refuses the same. */
  static final int MAX_NESTING_DEPTH = 200;

  /** What a sender is told when its JSON is too deep. */
  static final String TOO_DEEP_TEXT = "nested deeper than " + MAX_NESTING_DEPTH + " levels";

  /**
   * What a value parsed from JSON text takes, per character of the text. {@link
   * MemoryEstimate#jsonText} says 12; a list of small records such as {@code {"i":1,"v":"ab"}}
   * measured 13.7 after a collection (4 MiB of text, Serial, compressed pointers), so a node that
   * parses such lists in bulk reserves the larger figure.
   */
  static final int TREE_FACTOR = 14;

  /** The value and the engine's two copies of it as the message moves on (see treeEstimate). */
  static final int COPIES = 3;

  /**
   * What parsing this many characters of JSON into a message takes: the value (the larger of the
   * two figures) and the engine's two copies of its lists and objects as the message moves on,
   * which the node's reservation is held until. Measured: 3 MiB of small records held three sets of
   * objects (one set of the texts and numbers inside them) at the peak, about 36 times the text in
   * all.
   */
  static long treeEstimate(long chars) {
    return COPIES * Math.max(MemoryEstimate.jsonText(chars), TREE_FACTOR * chars + 64);
  }

  static final JsonMapper MAPPER =
      JsonMapper.builder(
              JsonFactory.builder()
                  .streamReadConstraints(
                      StreamReadConstraints.builder().maxNestingDepth(MAX_NESTING_DEPTH).build())
                  .build())
          .build();

  /** Whether the failure of a parse is the nesting limit (and not, say, a syntax error). */
  static boolean isTooDeep(Throwable e) {
    return e instanceof StreamConstraintsException
        && e.getMessage() != null
        && e.getMessage().contains("nesting depth");
  }

  /** Thrown where a caller must tell a sender, not guess: the JSON is nested too deep. */
  static final class TooDeepException extends RuntimeException {
    TooDeepException(Throwable cause) {
      super(TOO_DEEP_TEXT, cause);
    }
  }
}
