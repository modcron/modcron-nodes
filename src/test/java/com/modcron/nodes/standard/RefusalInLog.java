// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.List;

/**
 * The words a node refused in, read from its log when the error output had no room for the
 * refused message. The engine's line for a node's error was "Error: " and the words; it is now the
 * words alone. The line "Unhandled error: " and the words says the same in both, so a line with
 * the old prefix is read first and that one second.
 */
final class RefusalInLog {
  private RefusalInLog() {}

  /** The refusal's words, or null if the log holds none. */
  static String of(List<String> log) {
    for (String l : log) {
      if (l.startsWith("Error: ")) return l.substring("Error: ".length());
    }
    for (String l : log) {
      if (l.startsWith("Unhandled error: ")) return l.substring("Unhandled error: ".length());
    }
    return null;
  }
}
