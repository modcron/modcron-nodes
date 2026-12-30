// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.flowlog.FlowLogRefused;

/** The Java end of a script's {@code flowLog(name)}: not written yet. */
final class ScriptFlowLogs {
  private ScriptFlowLogs() {}

  /** The most an entry may be, as the server keeps it: 256 KB of JSON. */
  static final int MAX_ENTRY_BYTES = 256 * 1024;

  /** The most characters of JSON a write may hand over from the script. */
  static final int MAX_GIVEN_CHARS = 2 * MAX_ENTRY_BYTES + 64 * 1024;

  /** The JavaScript Error's name for a log's refusal: none yet. */
  static String errorName(FlowLogRefused.Reason reason) {
    return reason.name();
  }

  /** The bytes of UTF-8 a text takes: not counted yet. */
  static long utf8Bytes(String text) {
    return text.length();
  }
}
