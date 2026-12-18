// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.HeadCheck;
import com.modcron.node.HeadVerdict;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.NodeHost;
import com.modcron.node.Problem;
import com.modcron.node.store.Store;
import com.modcron.node.store.StoreRefused;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.NullNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * "Callers need a key" on HTTP In and HTTP Stream In: a request is let in when the caller key it
 * sends is the key of a record in the store of caller keys; the record's value goes on the message
 * as {@code payload.caller}, and the header that carried the key is left out of the message.
 *
 * <p>Every request is one lookup in the store, nothing cached: a key deleted from the store is
 * refused from the next request checked after the delete. The store does the comparing (a lookup
 * by key), never a comparison of ours.
 */
final class CallerKeys {
  private CallerKeys() {}

  /** The choice of "Key sent in" for {@code Authorization: Bearer <key>}. */
  static final String BEARER = "Authorization: Bearer";

  /** The header a key is sent in when "Key sent in" is left empty. */
  static final String DEFAULT_HEADER = "x-api-key";

  /** Seconds a caller is told to wait when the keys cannot be checked now. */
  static final int RETRY_AFTER_SECONDS = 5;

  /** The settings of one node. */
  record Setting(boolean on, String sentIn, String store) {
    static Setting of(Boolean on, String sentIn, String store) {
      return new Setting(
          Boolean.TRUE.equals(on),
          sentIn == null || sentIn.isBlank() ? DEFAULT_HEADER : sentIn.strip(),
          store == null || store.isBlank() ? null : store.strip());
    }

    boolean bearer() {
      return sentIn.equalsIgnoreCase(BEARER);
    }

    /** The header, in lower case, that carries the key. */
    String header() {
      return bearer() ? "authorization" : sentIn.toLowerCase(Locale.ROOT);
    }

    /** How a caller sends its key, for the words of a refusal. */
    String how() {
      return bearer() ? "as Authorization: Bearer <key>" : "in the " + sentIn + " header";
    }
  }

  /** The outcome of a check: a caller let in (its record's value), or the answer of a refusal. */
  record Outcome(JsonNode caller, HttpReply refusal) {
    boolean lets() {
      return refusal == null;
    }
  }

  /**
   * Checks one request's key. A store that cannot be read refuses with 503 and raises the node's
   * alarm; a good read ends it.
   */
  static Outcome check(NodeHost<?> host, Setting s, HttpRequest request, Alarm alarm) {
    String key = keyOf(s, request);
    if (key == null) return new Outcome(null, tooLong(s, request) ? refusalTooLong(s) : refusal(s, false));
    if (s.store() == null) return noStore(host, alarm);
    Optional<JsonNode> found;
    try {
      Store store = host.store(s.store());
      found = store.get(key);
    } catch (StoreRefused e) {
      if (e.reason() == StoreRefused.Reason.VALUE_REFUSED) {
        alarm.fine(host);
        return new Outcome(null, refusal(s, true)); // a key no store keeps: not a caller's
      }
      return unreadable(host, alarm, s, e.getMessage());
    } catch (RuntimeException e) {
      return unreadable(host, alarm, s, e.getMessage() == null ? e.toString() : e.getMessage());
    }
    alarm.fine(host);
    return found.isPresent()
        ? new Outcome(found.get(), null)
        : new Outcome(null, refusal(s, true));
  }

  /**
   * The check of a request's head (Node API 0.19): the same check, asked by the server before the
   * body is read, so a caller without a key never has its body taken in. A caller let in carries
   * its record's value to the handler ({@link HttpRequest#carried}): one lookup per request.
   */
  static HeadCheck headCheck(NodeHost<?> host, Setting s, Alarm alarm) {
    return head -> {
      Outcome o = check(host, s, head, alarm);
      if (!o.lets()) return HeadVerdict.refuse(o.refusal());
      return HeadVerdict.letIn(o.caller() == null ? NullNode.getInstance() : o.caller());
    };
  }

  /**
   * Whether a request that reached the handler is let in: as its head check found ({@link
   * HttpRequest#carried}), or checked here when the server did not ask (a server before Node API
   * 0.19).
   */
  static Outcome admitted(NodeHost<?> host, Setting s, HttpRequest request, Alarm alarm) {
    if (!s.on()) return new Outcome(null, null);
    JsonNode found = request.carried();
    if (found != null) return new Outcome(found.isNull() ? null : found, null);
    return check(host, s, request, alarm);
  }

  /**
   * The key a request sends, or null when it sends none: the first value of the header, without
   * its scheme for Bearer; one longer than a store key can be ({@link Store#MAX_KEY_LENGTH}) is
   * none either, as no record can have it.
   */
  static String keyOf(Setting s, HttpRequest request) {
    String value = request.header(s.header());
    if (value == null) return null;
    value = value.strip();
    if (s.bearer()) {
      if (value.length() < 7 || !value.regionMatches(true, 0, "Bearer ", 0, 7)) return null;
      value = value.substring(7).strip();
    }
    if (value.isEmpty() || value.length() > Store.MAX_KEY_LENGTH) return null;
    return value;
  }

  /** Whether the request sends a key, but one longer than any store key can be. */
  static boolean tooLong(Setting s, HttpRequest request) {
    String value = request.header(s.header());
    if (value == null) return false;
    value = value.strip();
    if (s.bearer()) {
      if (value.length() < 7 || !value.regionMatches(true, 0, "Bearer ", 0, 7)) return false;
      value = value.substring(7).strip();
    }
    return value.length() > Store.MAX_KEY_LENGTH;
  }

  /** The 401 for a key longer than any store key can be: said so, as no record can have it. */
  static HttpReply refusalTooLong(Setting s) {
    String text =
        "The caller key sent "
            + s.how()
            + " is longer than "
            + Store.MAX_KEY_LENGTH
            + " characters, so it is not known here.";
    if (!s.bearer()) return HttpReply.text(401, text);
    return new HttpReply(
        401,
        Map.of(
            "Content-Type",
            "text/plain; charset=utf-8",
            "WWW-Authenticate",
            "Bearer error=\"invalid_token\""),
        text.getBytes(StandardCharsets.UTF_8));
  }

  /** The 401 a caller gets: in words, the same whether no key or an unknown one was sent. */
  static HttpReply refusal(Setting s, boolean sentOne) {
    String text =
        sentOne
            ? "The caller key sent " + s.how() + " is not known here."
            : "A caller key is needed: send it " + s.how() + ".";
    if (!s.bearer()) return HttpReply.text(401, text);
    return new HttpReply(
        401,
        Map.of(
            "Content-Type",
            "text/plain; charset=utf-8",
            "WWW-Authenticate",
            sentOne ? "Bearer error=\"invalid_token\"" : "Bearer"),
        text.getBytes(StandardCharsets.UTF_8));
  }

  static final String UNREADABLE =
      "Callers cannot be checked now: their keys cannot be read. Try again shortly.";

  /**
   * A store that cannot be read: the node's status says so in one sentence of ours, and the
   * store's own words go to the node's log (once, when the alarm is raised), never to the status.
   */
  private static Outcome unreadable(NodeHost<?> host, Alarm alarm, Setting s, String why) {
    alarm.raise(
        host,
        "The store of caller keys '"
            + s.store()
            + "' cannot be read; callers are refused (503) until it can be read.",
        "The store of caller keys '" + s.store() + "' cannot be read: " + why);
    return refused503();
  }

  /** No store chosen in a running configuration (the draft check refuses it): nobody is let in. */
  private static Outcome noStore(NodeHost<?> host, Alarm alarm) {
    alarm.raise(
        host, "No store of caller keys is chosen; callers are refused (503) until one is chosen.", null);
    return refused503();
  }

  private static Outcome refused503() {
    return new Outcome(
        null,
        new HttpReply(
            503,
            Map.of(
                "Content-Type",
                "text/plain; charset=utf-8",
                "Retry-After",
                Integer.toString(RETRY_AFTER_SECONDS)),
            UNREADABLE.getBytes(StandardCharsets.UTF_8)));
  }

  /**
   * The message's payload for a caller let in: the header that carried its key left out (so keys
   * are not in the message log), and the record's value as {@code caller}.
   */
  static void onMessage(ObjectNode payload, Setting s, JsonNode caller) {
    if (!s.on()) return;
    JsonNode headers = payload.get("headers");
    if (headers instanceof ObjectNode h) {
      for (String name : List.copyOf(h.propertyNames()))
        if (name.equalsIgnoreCase(s.header())) h.remove(name);
    }
    if (caller != null) payload.set("caller", caller);
  }

  /** The node's alarm for an unreadable store: raised once, ended by the next good read. */
  static final class Alarm {
    private volatile boolean raised;

    void raise(NodeHost<?> host, String text, String logLine) {
      if (!raised && logLine != null) host.log().warn(logLine);
      raised = true;
      host.alarm(text);
    }

    void fine(NodeHost<?> host) {
      if (raised) {
        raised = false;
        host.clearAlarm();
      }
    }
  }

  /** The draft check of the setting. */
  static void validate(Setting s, List<Problem> problems) {
    if (!s.on()) return;
    if (s.store() == null)
      problems.add(
          Problem.error("keyStore", "Choose the store of caller keys: callers are checked against it."));
    if (!s.bearer() && !isHeaderName(s.sentIn()))
      problems.add(
          Problem.error(
              "keySentIn",
              "Key sent in is a header name (letters, digits and - only, such as x-api-key) or "
                  + BEARER
                  + "."));
  }

  /**
   * The draft check's warning on the store itself: one that is missing or empty lets no caller in.
   * Nothing is said when the server cannot tell (before Node API 0.19, or a store it cannot read now).
   */
  static void warnOnStore(Setting s, DraftView draft, List<Problem> problems) {
    if (!s.on() || s.store() == null) return;
    DraftView.StoreHolds holds;
    try {
      holds = draft.storeHolds(s.store());
    } catch (RuntimeException | LinkageError e) {
      return; // a server before Node API 0.19
    }
    if (holds == DraftView.StoreHolds.MISSING)
      problems.add(
          Problem.warning(
              "keyStore",
              "The store of caller keys "
                  + s.store()
                  + " is missing: every caller is refused until it holds their keys."));
    else if (holds == DraftView.StoreHolds.EMPTY)
      problems.add(
          Problem.warning(
              "keyStore",
              "The store of caller keys "
                  + s.store()
                  + " is empty: every caller is refused until it holds their keys."));
  }

  private static boolean isHeaderName(String name) {
    if (name.isEmpty()) return false;
    for (int i = 0; i < name.length(); i++) {
      char c = name.charAt(i);
      if (!(c == '-' || c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')))
        return false;
    }
    return true;
  }

  static final String HELP_ON =
      """
      Only a caller that sends a caller key is let in, and only if that key is the key of a record \
      in the store of caller keys. Anyone else is answered 401 by this node, and nothing goes into \
      the flow. A record deleted from the store is refused from the next request.

      The record's value (any JSON: a name, a plan, limits) is on the message as payload.caller, \
      so the flow can route or log by caller. The header that carried the key is left out of the \
      message, so callers' keys are not in the message log.

      Add a key in Settings › Stores, or from a flow with Store Put (a sign-up flow); remove one \
      with Store Delete. A record with a forget after time stops working when it is forgotten. \
      One store can guard many endpoints.

      If the store cannot be read, callers are answered 503 with Retry-After and the node raises \
      its alarm; nobody is let in unchecked.""";

  static final String HELP_SENT_IN =
      """
      Where callers send their key:

      - x-api-key (the default): the header x-api-key: <key>.
      - Authorization: Bearer: the header Authorization: Bearer <key>; a refusal carries \
      WWW-Authenticate: Bearer.
      - a header of your own: type its name, such as x-shop-key.

      A key longer than 256 characters counts as unknown.""";

  static final String HELP_STORE =
      """
      The store whose records' keys are the caller keys, as they are: the record x7Qp… with the \
      value {"name": "Shop"} lets in the caller that sends x7Qp… and puts {"name": "Shop"} on \
      payload.caller. A new name makes a namespace store at deploy; Server › name is one of the \
      server's.""";
}
