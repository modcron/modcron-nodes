// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.snakeyaml.engine.v2.api.Dump;
import org.snakeyaml.engine.v2.api.DumpSettings;
import org.snakeyaml.engine.v2.common.FlowStyle;
import tools.jackson.databind.JsonNode;

/** Writes a JSON value as YAML in block style. The value's depth is checked before. */
final class YamlWriter {
  private YamlWriter() {}

  static String write(JsonNode value, int indent) {
    return dump(indent).dumpToString(plain(value));
  }

  /**
   * As {@link #write} and {@link #writeAll} ({@code all}), the document as UTF-8 bytes written into
   * {@code out}, counted in working memory as it grows (never an uncounted string first).
   */
  static byte[] write(JsonNode value, int indent, boolean all, CountedBytes out) {
    if (all) {
      List<Object> docs = new ArrayList<>();
      for (JsonNode d : value) docs.add(plain(d));
      dump(indent).dumpAll(docs.iterator(), out);
    } else {
      dump(indent).dump(plain(value), out);
    }
    return out.bytes();
  }

  /** Each element of a list as its own document, one after the other. */
  static String writeAll(JsonNode list, int indent) {
    List<Object> docs = new ArrayList<>();
    for (JsonNode d : list) docs.add(plain(d));
    return dump(indent).dumpAllToString(docs.iterator());
  }

  private static Dump dump(int indent) {
    return new Dump(
        DumpSettings.builder()
            .setDefaultFlowStyle(FlowStyle.BLOCK)
            .setIndent(indent)
            .setSplitLines(false)
            .setDereferenceAliases(true)
            .build());
  }

  /** Maps, lists, text, numbers, booleans and null: what the writer knows. */
  private static Object plain(JsonNode n) {
    if (n == null || n.isNull() || n.isMissingNode()) return null;
    if (n.isObject()) {
      Map<String, Object> m = new LinkedHashMap<>();
      for (var e : n.properties()) m.put(e.getKey(), plain(e.getValue()));
      return m;
    }
    if (n.isArray()) {
      List<Object> l = new ArrayList<>(n.size());
      for (JsonNode x : n) l.add(plain(x));
      return l;
    }
    if (n.isBoolean()) return n.booleanValue();
    if (n.isIntegralNumber()) {
      BigInteger b = n.bigIntegerValue();
      return b.bitLength() < 64 ? (Object) b.longValue() : b;
    }
    if (n.isNumber()) {
      // a number with more digits than a double holds is written as the nearest double
      double dv = n.doubleValue();
      return Double.isFinite(dv) ? (Object) dv : n.asString();
    }
    return n.asString();
  }
}
