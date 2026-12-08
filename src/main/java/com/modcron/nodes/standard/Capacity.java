// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Problem;
import java.util.List;

/**
 * The draft check shared by the nodes that hold a whole document or file in working memory: a
 * warning, never an error (the server's memory can change), when a node's size limit is more than
 * the working memory this server gives a node at once. 0 from the draft means the server's memory
 * is not known: no warning.
 */
final class Capacity {
  private Capacity() {}

  /**
   * Adds the warning to {@code problems} when {@code limitBytes} is more than the server's working
   * memory. {@code label} says what the limit is, such as "The size limit".
   */
  static void check(
      List<Problem> problems, DraftView draft, String field, String label, long limitBytes) {
    if (draft == null) return;
    long memory = draft.workingMemory();
    if (memory <= 0 || limitBytes <= memory) return;
    problems.add(
        Problem.warning(
            field,
            label
                + " of "
                + Sizes.bytes(limitBytes)
                + " is more than the "
                + Sizes.bytes(memory)
                + " of working memory this server gives a node while others hold memory: a larger"
                + " input is read only when nothing else is using it, or refused in words."));
  }
}
