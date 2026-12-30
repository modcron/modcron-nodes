// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeHost;
import com.modcron.node.flowlog.FlowLog;
import com.modcron.node.flowlog.FlowLogRefused;
import java.util.HashMap;
import java.util.Map;
import org.graalvm.polyglot.Value;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The Java end of a script's {@code flowLog(name)} while JS Function handles one message. Each call
 * names the log and hands the entry over as the JSON text of a one-element array (no entry: only
 * open the log, so a name the node may not use fails where the script asks for the log). The log
 * is the node's own, by {@link NodeHost#flowLog}, which lets a node write only to the logs its Logs
 * field lists. Write only: nothing of a log comes back into the script, so nothing here is counted
 * in the message's working memory.
 *
 * <p>A refusal comes back as the message's mark, the name of the JavaScript Error to throw and its
 * words, as for stores.
 */
final class ScriptFlowLogs {

  private static final JsonMapper JSON = Json.MAPPER;

  /** The most an entry may be, as the server keeps it: 256 KB of JSON. */
  static final int MAX_ENTRY_BYTES = 256 * 1024;

  /**
   * The most characters of JSON a write may hand over from the script: twice the largest entry,
   * and room for the array around it. A character is at least one byte of UTF-8, so a log refuses
   * more anyway, and a larger text is refused before it is parsed (the parse is not counted in
   * working memory).
   */
  static final int MAX_GIVEN_CHARS = 2 * MAX_ENTRY_BYTES + 64 * 1024;

  private final NodeHost<?> host;
  private final String mark;
  private final Map<String, FlowLog> open = new HashMap<>();

  ScriptFlowLogs(NodeHost<?> host, String mark) {
    this.host = host;
    this.mark = mark;
  }

  /** What a script is told when its log is not one the node's Logs field lists. */
  static String notListed(String name) {
    return "Add log '" + name + "' to this node's Logs list (it is not in it).";
  }

  /** The JavaScript Error's name for a log's refusal. */
  static String errorName(FlowLogRefused.Reason reason) {
    return switch (reason) {
      case NOT_WRITTEN -> "FlowLogNotWritten";
      case ENTRY_REFUSED -> "EntryRefused";
      case UNAVAILABLE, NOT_NAMED -> "FlowLogUnavailable";
    };
  }

  /** {@code (name, entryJson)} from the prelude; a null entry only opens the log. */
  Object call(Value... args) {
    String name = args[0].asString();
    try {
      FlowLog log = flowLog(name);
      if (args[1].isNull()) return null;
      String text = args[1].asString();
      if (text.length() > MAX_GIVEN_CHARS)
        return mark
            + "EntryRefused:"
            + "Write a part of the message instead: the entry was not written to log '"
            + name
            + "'; it is "
            // in bytes of UTF-8 as the log counts them, rounded up, so an entry over the limit
            // never reads as the limit itself
            + Sizes.count((utf8Bytes(text) + Sizes.KIB - 1) / Sizes.KIB)
            + " KB, and an entry is at most "
            + ScriptStores.mb(MAX_ENTRY_BYTES)
            + ".";
      JsonNode entry = JSON.readTree(text).get(0);
      log.write(entry);
      return null;
    } catch (FlowLogRefused e) {
      return mark + errorName(e.reason()) + ":" + e.getMessage();
    }
  }

  /** The bytes of UTF-8 the text takes, counted without making them. */
  static long utf8Bytes(String text) {
    long n = 0;
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (c < 0x80) n += 1;
      else if (c < 0x800) n += 2;
      else if (Character.isHighSurrogate(c)
          && i + 1 < text.length()
          && Character.isLowSurrogate(text.charAt(i + 1))) {
        n += 4;
        i++;
      } else n += 3;
    }
    return n;
  }

  private FlowLog flowLog(String name) throws FlowLogRefused {
    FlowLog l = open.get(name);
    if (l != null) return l;
    try {
      l = host.flowLog(name);
    } catch (FlowLogRefused e) {
      if (e.reason() == FlowLogRefused.Reason.NOT_NAMED)
        throw new FlowLogRefused(FlowLogRefused.Reason.NOT_NAMED, notListed(name));
      throw e;
    }
    open.put(name, l);
    return l;
  }
}
