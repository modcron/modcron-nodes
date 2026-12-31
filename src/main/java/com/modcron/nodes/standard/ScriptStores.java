// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryLease;
import com.modcron.node.NodeHost;
import com.modcron.node.Overloaded;
import com.modcron.node.store.Found;
import com.modcron.node.store.Store;
import com.modcron.node.store.StoreQuery;
import com.modcron.node.store.StoreRecord;
import com.modcron.node.store.StoreRefused;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.graalvm.polyglot.Value;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * The Java end of a script's {@code store(name)} while JS Function handles one message: each call
 * from the script names the store, the call and its arguments as JSON text, and gets JSON text
 * back. The store is the node's own, by {@link NodeHost#store}, which lets a node use only the
 * stores its Stores field lists.
 *
 * <p>A refusal comes back as the message's mark, the name of the JavaScript Error to throw and its
 * words (the prelude throws it, so a script can catch it as it catches ContextFull). Every value
 * that crosses into the script is counted in the message's working memory like the message itself,
 * at once and without waiting (the message already holds memory); without room the read throws
 * NotEnoughMemory in words and hands the script nothing.
 */
final class ScriptStores {

  private static final JsonMapper JSON = Json.MAPPER;
  private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

  private final NodeHost<?> host;
  private final MemoryLease lease;
  private final String mark;
  private final Map<String, Store> open = new HashMap<>();

  ScriptStores(NodeHost<?> host, MemoryLease lease, String mark) {
    this.host = host;
    this.lease = lease;
    this.mark = mark;
  }

  /** What a script is told when its store is not one the node's Stores field lists. */
  static String notListed(String name) {
    return "store '" + name + "' is not in this node's Stores list: add it there";
  }

  /** The JavaScript Error's name for a store's refusal. */
  static String errorName(StoreRefused.Reason reason) {
    return switch (reason) {
      case FULL -> "StoreFull";
      case VALUE_REFUSED -> "ValueRefused";
      case VERSION_CONFLICT -> "VersionConflict";
      case UNAVAILABLE, NOT_NAMED -> "StoreUnavailable";
    };
  }

  /**
   * Run on the script's thread as each store call begins: a test makes it a wait of the server
   * that no interrupt ends, as a store's write on a disk that hangs is.
   */
  static volatile Runnable calling;

  /** {@code (name, call, argumentsJson, fn)} from the prelude. */
  Object call(Value... args) {
    Runnable test = calling;
    if (test != null) test.run();
    String name = args[0].asString();
    String op = args[1].asString();
    try {
      Store store = store(name);
      if (op.equals("open")) return null;
      ArrayNode a =
          (ArrayNode)
              JSON.readTree(given(args[2].asString(), op));
      return call(store, op, a, args[3]);
    } catch (StoreRefused e) {
      return mark + errorName(e.reason()) + ":" + e.getMessage();
    } catch (BadCall e) {
      return mark + "TypeError:" + e.getMessage();
    } catch (NoRoom e) {
      return mark + "NotEnoughMemory:" + e.getMessage();
    } catch (TooBig e) {
      return mark + "ValueRefused:" + e.getMessage();
    }
  }

  private Store store(String name) throws StoreRefused {
    Store s = open.get(name);
    if (s != null) return s;
    try {
      s = host.store(name);
    } catch (StoreRefused e) {
      if (e.reason() == StoreRefused.Reason.NOT_NAMED)
        throw new StoreRefused(StoreRefused.Reason.NOT_NAMED, notListed(name));
      throw e;
    }
    open.put(name, s);
    return s;
  }

  private Object call(Store s, String op, ArrayNode a, Value fn) throws StoreRefused {
    switch (op) {
      case "get" -> {
        String key = a.get(0).asString();
        return into(
            s.get(key).orElse(null), "The record of key '" + key + "' in store '" + s.name() + "'");
      }
      case "has" -> {
        return Boolean.toString(s.has(a.get(0).asString()));
      }
      case "record" -> {
        String key = a.get(0).asString();
        return into(
            s.record(key).map(ScriptStores::record).orElse(null),
            "The record of key '" + key + "' in store '" + s.name() + "'");
      }
      case "put" -> {
        JsonNode o = a.get(2);
        StoreRecord r =
            s.put(
                a.get(0).asString(),
                a.get(1),
                forgetAfter(o, "put"),
                version(o, "put"));
        return Long.toString(r.version());
      }
      case "putIfAbsent" -> {
        JsonNode o = a.get(2);
        only(o, "putIfAbsent", "forgetAfter");
        return Boolean.toString(
            s.putIfAbsent(a.get(0).asString(), a.get(1), forgetAfter(o, "putIfAbsent")));
      }
      case "delete" -> {
        JsonNode o = a.get(1);
        Long v = version(o, "delete");
        String key = a.get(0).asString();
        return Boolean.toString(v == null ? s.delete(key) : s.delete(key, v));
      }
      case "increment" -> {
        JsonNode o = a.get(2);
        only(o, "increment", "field", "start", "forgetAfter");
        JsonNode field = o.get("field");
        if (field != null && !field.isNull() && !field.isString())
          throw new BadCall("increment's field is text, such as 'hits' or 'counts.home'");
        // a missing record starts at 0, or, counting a field, as an object that gets the field
        JsonNode start =
            o.has("start")
                ? o.get("start")
                : field == null || field.isNull() ? NODES.numberNode(0) : NODES.objectNode();
        if (start.isNull()) start = null;
        Optional<JsonNode> n =
            s.increment(
                a.get(0).asString(),
                field == null || field.isNull() ? null : field.asString(),
                a.get(1).asDouble(),
                start,
                forgetAfter(o, "increment"));
        return n.map(JsonNode::toString).orElse("null");
      }
      case "update" -> {
        JsonNode o = a.get(1);
        only(o, "update", "forgetAfter");
        String key = a.get(0).asString();
        String what = "The record of key '" + key + "' in store '" + s.name() + "'";
        Optional<StoreRecord> r =
            s.update(
                key,
                old -> {
                  // the script gets the value as it is now: counted as any other read
                  Value back = fn.execute(into(old, what));
                  return back.isNull()
                      ? null
                      : JSON.readTree(given(back.asString(), "update"));
                },
                forgetAfter(o, "update"));
        try {
          return into(r.map(StoreRecord::value).orElse(null), what);
        } catch (NoRoom e) {
          throw new NoRoom("The update was written, but its new value cannot be handed back: " + e.getMessage());
        }
      }
      case "find" -> {
        Found f = s.find(query(a.get(0), "find", true));
        ObjectNode out = NODES.objectNode();
        ArrayNode list = out.putArray("records");
        for (StoreRecord r : f.records()) list.add(record(r));
        out.put("cut", f.cut());
        return into(
            out,
            "What find found in store '" + s.name() + "'");
      }
      case "count" -> {
        return Long.toString(s.count(query(a.get(0), "count", false)));
      }
      default -> throw new IllegalArgumentException("unknown store call " + op);
    }
  }

  /**
   * The most characters of JSON a call may hand over from the script: twice the largest value a
   * store keeps, and room for the key and options. A store refuses more anyway, so a larger text
   * is refused before it is parsed (the parse is not counted in working memory).
   */
  static final int MAX_GIVEN_CHARS = 2 * Store.MAX_VALUE_BYTES + 64 * 1024;

  /** What the script handed over, refused in words before it is parsed when no store takes it. */
  private static String given(String text, String call) {
    if (text != null && text.length() > MAX_GIVEN_CHARS)
      throw new TooBig(
          call
              + " was given "
              + Sizes.count(text.length())
              + " characters of JSON; a store keeps a value of at most "
              + mb(Store.MAX_VALUE_BYTES)
              + " of JSON, and nothing was written");
    return text;
  }

  /** What the script handed over is more than any store keeps: ValueRefused in the script. */
  static final class TooBig extends RuntimeException {
    TooBig(String message) {
      super(message, null, false, false);
    }
  }

  /**
   * The JSON text of a value for the script, after its working memory is counted (null stays
   * null, uncounted).
   */
  private String into(JsonNode value, String what) {
    if (value == null || value.isNull()) return null;
    JsonSize size = JsonSize.of(value);
    if (size.chars() > JsFunction.MAX_JSON_CHARS)
      throw new JsFunction.TooLarge(
          what
              + " is "
              + Sizes.count(size.chars())
              + " characters of JSON; a script takes at most "
              + Sizes.count(JsFunction.MAX_JSON_CHARS));
    long need = JsFunction.workingMemory(size);
    try {
      // the message already holds memory, so it never waits for more
      lease.grow(need);
    } catch (Overloaded e) {
      throw new NoRoom(
          what
              + " needs "
              + mb(need)
              + " of working memory in the script, and there is no room for it now. "
              + e.getMessage());
    }
    return JsFunction.jsonText(value);
  }

  /** Bytes in words as operators read them: MB, KB (counted in binary), never MiB. */
  static String mb(long n) {
    if (n < Sizes.KIB) return n + (n == 1 ? " byte" : " bytes");
    double v = n < Sizes.MIB ? n / (double) Sizes.KIB : n / (double) Sizes.MIB;
    String unit = n < Sizes.MIB ? "KB" : "MB";
    return (v == Math.floor(v) ? String.valueOf((long) v) : String.format(Locale.ROOT, "%.1f", v))
        + " "
        + unit;
  }

  private static ObjectNode record(StoreRecord r) {
    ObjectNode o = NODES.objectNode();
    o.put("key", r.key());
    o.set("value", r.value() == null ? NODES.nullNode() : r.value());
    o.put("updatedAt", r.updatedAt() == null ? null : r.updatedAt().toString());
    o.put("expiresAt", r.expiresAt() == null ? null : r.expiresAt().toString());
    o.put("version", r.version());
    return o;
  }

  // options

  /** A read the message's working memory has no room for: NotEnoughMemory in the script. */
  static final class NoRoom extends RuntimeException {
    NoRoom(String message) {
      super(message, null, false, false);
    }
  }

  /** An option the script got wrong: a TypeError in the script with these words. */
  static final class BadCall extends RuntimeException {
    BadCall(String message) {
      super(message, null, false, false);
    }
  }

  private static void only(JsonNode o, String call, String... names) {
    List<String> known = List.of(names);
    for (String k : o.propertyNames()) {
      if (!known.contains(k))
        throw new BadCall(
            call
                + " has no option '"
                + k
                + "'"
                + (known.isEmpty() ? "" : ": it takes " + String.join(", ", known)));
    }
  }

  private static Long version(JsonNode o, String call) {
    only(o, call, call.equals("put") ? new String[] {"forgetAfter", "ifVersion"} : new String[] {"ifVersion"});
    JsonNode v = o.get("ifVersion");
    if (v == null || v.isNull()) return null;
    if (!v.isIntegralNumber() || v.asLong() < 0)
      throw new BadCall(
          "ifVersion is a record's version, from record(key).version or what put returned (0: the"
              + " key must have no record)");
    return v.asLong();
  }

  private static final Pattern SHORT = Pattern.compile("^(\\d+)\\s*(ms|s|m|h|d)$");

  /** "Forget after" as people write it: 30d, 12h, 15m, 90s, 500ms, or ISO-8601 (PT1H). */
  static Duration forgetAfter(JsonNode o, String call) {
    JsonNode v = o.get("forgetAfter");
    if (v == null || v.isNull()) return null;
    String s = v.isString() ? v.asString().strip() : v.toString();
    Duration d = null;
    if (v.isString()) {
      Matcher m = SHORT.matcher(s.toLowerCase(Locale.ROOT));
      try {
        if (m.matches()) {
          long n = Long.parseLong(m.group(1));
          d =
              switch (m.group(2)) {
                case "ms" -> Duration.ofMillis(n);
                case "s" -> Duration.ofSeconds(n);
                case "m" -> Duration.ofMinutes(n);
                case "h" -> Duration.ofHours(n);
                default -> Duration.ofDays(n);
              };
        } else d = Duration.parse(s.toUpperCase(Locale.ROOT));
      } catch (RuntimeException e) {
        d = null;
      }
    }
    if (d == null)
      throw new BadCall(
          call + "'s forgetAfter '" + s + "' is not a length of time: write '30d', '12h', '15m' or '90s'");
    if (d.isNegative() || d.isZero())
      throw new BadCall(call + "'s forgetAfter must be more than 0, not '" + s + "'");
    return d;
  }

  /**
   * A find's or count's query from the script's {@code {prefix, where, text, sortBy, descending,
   * limit}}. {@code where} maps a field of the value to the value it equals, or to {@code {op:
   * value}} with op one of {@code =, !=, <, <=, >, >=, contains, exists}.
   */
  private static StoreQuery query(JsonNode q, String call, boolean find) {
    if (find) only(q, call, "prefix", "where", "text", "sortBy", "descending", "limit");
    else only(q, call, "prefix", "where", "text");
    String prefix = text(q, "prefix", call);
    String textContains = text(q, "text", call);
    String sortBy = text(q, "sortBy", call);
    JsonNode d = q.get("descending");
    if (d != null && !d.isNull() && !d.isBoolean())
      throw new BadCall(call + "'s descending is true or false");
    int limit = 0;
    JsonNode l = q.get("limit");
    if (l != null && !l.isNull()) {
      if (!l.isIntegralNumber() || l.asLong() < 1 || l.asLong() > StoreQuery.MAX_LIMIT)
        throw new BadCall(
            call
                + "'s limit is a whole number from 1 to "
                + Sizes.count(StoreQuery.MAX_LIMIT)
                + " (without one: "
                + StoreQuery.DEFAULT_LIMIT
                + "), not "
                + l);
      limit = l.asInt();
    }
    List<StoreQuery.Condition> conditions = new ArrayList<>();
    JsonNode w = q.get("where");
    if (w != null && !w.isNull()) {
      if (!w.isObject())
        throw new BadCall(
            call
                + "'s where is an object of fields and values, such as { status: 'open' } or"
                + " { total: { '>': 10 } }");
      for (var e : w.properties()) {
        String path = e.getKey();
        JsonNode test = e.getValue();
        if (test.isObject() && test.size() == 1) {
          var only = test.properties().iterator().next();
          StoreQuery.Op op;
          try {
            op = StoreQuery.Op.of(only.getKey());
          } catch (IllegalArgumentException x) {
            throw new BadCall(call + "'s where, field '" + path + "': " + x.getMessage());
          }
          JsonNode value = only.getValue();
          if (op == StoreQuery.Op.EXISTS || op == StoreQuery.Op.NOT_EXISTS) {
            boolean yes = !value.isBoolean() || value.asBoolean();
            if (op == StoreQuery.Op.NOT_EXISTS) yes = !yes;
            conditions.add(
                new StoreQuery.Condition(
                    path, yes ? StoreQuery.Op.EXISTS : StoreQuery.Op.NOT_EXISTS, null));
          } else conditions.add(new StoreQuery.Condition(path, op, value));
        } else conditions.add(new StoreQuery.Condition(path, StoreQuery.Op.EQ, test));
      }
    }
    return new StoreQuery(
        prefix, conditions, textContains, sortBy, d != null && d.asBoolean(), limit);
  }

  private static String text(JsonNode q, String name, String call) {
    JsonNode v = q.get(name);
    if (v == null || v.isNull()) return null;
    if (!v.isString()) throw new BadCall(call + "'s " + name + " is text");
    return v.asString();
  }
}
