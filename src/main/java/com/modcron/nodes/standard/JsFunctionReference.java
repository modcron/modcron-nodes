// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

/**
 * The short reference shown beside a JS Function's Code field, in the help text subset (blank line
 * = new paragraph, {@code ## } heading, {@code - } list, backticks for code). Every fact in it is
 * also in the node's description, which has the detail.
 */
final class JsFunctionReference {
  private JsFunctionReference() {}

  static final String TEXT =
      """
      ## Arguments

      - `message`: payload, tags, priority, id, traceId, parentId and `error` (the error record, read-only; null unless the message left a node by its error output).
      - `message.valueAt(path)`, `message.previous(n)`, `message.previousByType(typeId)` and `message.previousByName(name)` read earlier hops; a hop that does not exist gives null.
      - `context.node` and `context.flow`: get, set, delete, keys and update.
      - `log`: debug, info, warn, error.
      - `store(name)`: a store the Stores field lists.
      - `flowLog(name).write(entry)` adds one entry to a log the Logs field lists: an object to a JSON log; to a Text log, text as it is, or any other value as one line of JSON. The log gives it the time and the next entry number, and notes which node wrote it. A script can write to a log, not read it. An entry is at most 256 KB. A message handled again after the server ended without a stop can write its entry twice. A simulated run writes nothing.

      ## Return

      - the message (change `message.payload`, `message.tags` or `message.priority` first);
      - an array of [outputName, message] pairs, to send to several outputs;
      - null, to send nothing.

      A script that throws, or returns something else, leaves by the error output with the reason.

      ## Where state goes

      Globals do not carry from one message to the next: keep state in `context.node` or `context.flow`, and a collection of records looked up by key in a store. With several workers, use `update`, not get then set.

      The Help tab has the full detail.
      """;
}
