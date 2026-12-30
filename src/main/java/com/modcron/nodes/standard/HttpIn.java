// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Choice;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.FormView;
import com.modcron.node.HeldCaller;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.Logger;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.PendingReply;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "http-in",
    takesOutsideInput = true,
    replyConnector = true,
    name = "HTTP In",
    category = "web",
    icon = "world-download",
    description =
        
        """
        Receives HTTP requests on a path of the server's HTTP listener for flows and sends each \
        one into the flow as a message. The sender is answered at once with 'accepted' (202), or \
        when the flow answers: by a message sent to this node's reply connector (any node may \
        connect to it). If none comes within the wait time limit the sender gets 504.

        ## Input

        A path ending in `/*` (`/api/*`) receives every path under it as well, and the rest after \
        the prefix is in `pathRest`.

        ## Output

        The payload holds `method`, `path`, `pathRest` (on a `/*` path), `url`, `query`, `headers`\
         and `body`:

        - in `headers`, `Set-Cookie` is always a list of its values; every other header is text \
        (repeats joined with a comma and a space);
        - the body is parsed as JSON when it is JSON; a number in it that is too large for a \
        decimal value, such as 1e400, stays text, and the node's log says so; one too small for it \
        is read as 0.

        With Callers need a key on, the payload also holds `caller`: the value of the record whose \
        key the caller sent, and the header that carried the key is left out of `headers`.

        ## Callers need a key

        Off by default. When on, only a caller that sends a caller key is let in, and only if that\
         key is the key of a record in the store of caller keys; anyone else is answered 401 by \
        this node and nothing goes into the flow. Three common set-ups:

        - `x-api-key` (the default): callers send `x-api-key: <key>`;
        - `Authorization: Bearer`: callers send `Authorization: Bearer <key>`;
        - a header of your own: type its name in Key sent in.

        Add a caller by putting a record in the store (Settings › Stores, or Store Put in a \
        sign-up flow): its key is the caller key, its value (a name, a plan) reaches the flow as \
        `payload.caller`. Store Delete removes one; the next request with that key gets 401.

        ## Limits

        A JSON body of 64 KB or more also needs working memory for its value, counted from the \
        text before the value is built (about 20 times the text for a list of texts, 37 for a \
        list of small records, the server's copies included). It waits for room up to 30 \
        seconds, then is answered 503 with `Retry-After`. A body that can never fit this \
        server (its value needs more working memory than one node can ever have, or the message \
        is larger than all the inboxes may hold) is answered 413 at once, with no \
        `Retry-After`: it will not fit later either, so the sender must send less.

        ## Errors

        The sender gets:

        - 504 when no answer comes within the wait time limit;
        - 503 with `Retry-After: 5`, never 404 (so a sender does not take the address for gone), \
        while the node is disabled, being reset, restarted after a crash or redeployed; a hard \
        failed node does the same until a reset;
        - 404 for a path the new config drops, once the changed node is running;
        - 503 with `Retry-After` and the code `flow-busy` while the flow has no room (an inbox \
        is closed for want of memory); the node log says why;
        - 413 with the code `can-never-fit` and no `Retry-After` for a JSON body that can \
        never fit this server (503 is only for "no room now");
        - with Callers need a key on: 401 for a caller without a known key (with \
        `WWW-Authenticate: Bearer` for Bearer), and 503 with `Retry-After` while the store of \
        caller keys cannot be read (the node raises its alarm).""")
public class HttpIn implements TriggerNode<HttpIn.Config> {

  public record Config(
      @Field(
              label = "Path",
              kind = FieldKind.TEXT,
              required = true,
              help =
                  """
                  The path, for example /orders. On the default listener it follows \
                  /hooks/<namespace id>; on any other listener it is the whole path. Unique per \
                  listener.

                  The address is /hooks/<namespace id><path>: the namespace's ID, never its name, \
                  so renaming the namespace changes nothing. An address the namespace had before \
                  (its old name, or a former ID) keeps answering as a webhook alias until it is \
                  removed.

                  A path ending in /* is a wildcard: /api/* receives /api and every path under it \
                  (/api/orders/7), and the message's payload.pathRest holds the rest after the \
                  prefix, with its leading slash and its encoding as sent (/orders/7; empty for \
                  /api itself; a trailing slash is kept). A proxy sends it on with HTTP Request's \
                  Path from the message set to payload.pathRest (not in the URL template, where \
                  {{...}} would encode / as %2F).

                  An exact path on another node wins over a wildcard, and a longer prefix wins \
                  over a shorter one (/api/orders/* over /api/*).

                  A request whose path has an empty, '.' or '..' segment (/api//x, /api/../x, also\
                   with ;params such as ..;, and more than one trailing slash) or an encoded slash\
                   (%2F) is refused with 400, never normalised, so it never leaves its prefix.

                  payload.url is the whole URL as the request reached the listener: the scheme is \
                  the listener's own and the host is the request's Host header: behind a reverse \
                  proxy that is the proxy's request to the server, as X-Forwarded-* headers are \
                  not applied (they are in payload.headers).""")
          String path,
      @Field(
              label = "Method",
              kind = FieldKind.TEXT,
              options = {"ANY", "GET", "POST", "PUT", "PATCH", "DELETE"},
              defaultValue = "\"POST\"",
              help =
                  """
                  Only requests with this method are received. ANY receives all methods.

                  The names offered are the usual ones; another method name can be typed (the \
                  listener reads it in any case, except ANY, which must be in capitals).""")
          String method,
      @Field(
              label = "Reply",
              kind = FieldKind.SELECT,
              options = {"accepted", "connector"},
              optionsFrom = "reply",
              defaultValue = "\"accepted\"",
              newNodeValue = "\"connector\"",
              help =
                  """
                  How the sender is answered:

                  - connector: hold the request until a message reaches this node's reply \
                  connector; its payload is the answer (by default status 200 and the payload as \
                  the body; see the Answer settings). Any node of the flow may connect to the \
                  reply connector, and the output done says how each request ended.
                  - accepted: answer 202 at once.

                  A saved node set to wait (an older setting) is held for the reply connector too.""")
          String reply,
      @Field(
              label = "Wait time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              showWhen = "reply!=accepted",
              help = "How long to wait for the flow before answering 504.")
          Integer waitSeconds,
      @Field(
              label = "Listener",
              kind = FieldKind.LISTENER,
              pathField = "path",
              methodField = "method",
              help =
                  """
                  Which HTTP listener for flows receives the requests. Empty is the standard one.

                  On any other listener (a server setting, each on its own port) the path is the \
                  whole address path, with no /hooks and no namespace, and is unique across \
                  namespaces.

                  "Reached at" under this field shows the full address.""")
          String listener,
      @Field(
              label = "Answer status",
              kind = FieldKind.TEXT,
              defaultValue = "\"200\"",
              templates = true,
              showWhen = "reply!=accepted",
              help =
                  "The status of the answer, 200 to 599, read from the message that reaches the"
                      + " reply connector. May use {{path}}, such as {{payload.status}}. A status"
                      + " that is not a number from 200 to 599 answers the sender 500 and sends the"
                      + " message to the error output.")
          String answerStatus,
      @Field(
              label = "Answer headers",
              kind = FieldKind.KEY_VALUE,
              templates = true,
              showWhen = "reply!=accepted",
              help = "Headers of the answer. Values may use {{path}}.")
          Map<String, String> answerHeaders,
      @Field(
              label = "Answer body",
              kind = FieldKind.MULTILINE,
              defaultValue = "\"{{payload}}\"",
              templates = true,
              showWhen = "reply!=accepted",
              help =
                  """
                  The body of the answer. May use {{path}}, such as {{payload.result}}.

                  If left out, the whole payload is sent. A Content-Type header is added if you do\
                   not set one: JSON when the body looks like JSON, otherwise plain text.""")
          String answerBody,
      @Field(
              label = "Callers need a key",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = CallerKeys.HELP_ON)
          Boolean callersNeedKey,
      @Field(
              label = "Key sent in",
              kind = FieldKind.TEXT,
              options = {CallerKeys.DEFAULT_HEADER, CallerKeys.BEARER},
              defaultValue = "\"" + CallerKeys.DEFAULT_HEADER + "\"",
              showWhen = "callersNeedKey=true",
              help = CallerKeys.HELP_SENT_IN)
          String keySentIn,
      @Field(
              label = "Store of caller keys",
              kind = FieldKind.STORE,
              showWhen = "callersNeedKey=true",
              help = CallerKeys.HELP_STORE)
          String keyStore) {

    /** Without "Callers need a key" (as before it). */
    Config(
        String path,
        String method,
        String reply,
        Integer waitSeconds,
        String listener,
        String answerStatus,
        Map<String, String> answerHeaders,
        String answerBody) {
      this(
          path, method, reply, waitSeconds, listener, answerStatus, answerHeaders, answerBody, null,
          null, null);
    }

    CallerKeys.Setting keys() {
      return CallerKeys.Setting.of(callersNeedKey, keySentIn, keyStore);
    }

    /** On the standard listener, the answer as the payload with status 200. */
    Config(String path, String method, String reply, Integer waitSeconds) {
      this(path, method, reply, waitSeconds, null);
    }

    /** The answer as the payload with status 200. */
    Config(String path, String method, String reply, Integer waitSeconds, String listener) {
      this(path, method, reply, waitSeconds, listener, null, null, null);
    }
  }

  private static final JsonMapper JSON = Json.MAPPER;

  private Registration registration;
  private final FlowBusy busy = new FlowBusy();
  private final NumberText.KeptLog keptLog = new NumberText.KeptLog();
  private final CallerKeys.Alarm keysAlarm = new CallerKeys.Alarm();

  @Override
  public void start(TriggerHost<Config> host) {
    Config config = host.config();
    String method = config.method() == null ? "POST" : config.method();
    registration =
        host.http(listenerOf(config.listener()))
            .listen(
                method.equals("ANY") ? "*" : method,
                normalise(config.path()),
                (request, reply) -> handle(host, request, reply),
                HttpIn::bodyNeed,
                config.keys().on() ? CallerKeys.headCheck(host, config.keys(), keysAlarm) : null);
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    if (registration != null) {
      registration.close();
      registration = null;
    }
  }

  private void handle(TriggerHost<Config> host, HttpRequest request, PendingReply reply) {
    Config config = host.config();
    CallerKeys.Setting keys = config.keys();
    JsonNode caller = null;
    if (keys.on()) {
      CallerKeys.Outcome checked = CallerKeys.admitted(host, keys, request, keysAlarm);
      if (!checked.lets()) {
        reply.send(checked.refusal());
        return;
      }
      caller = checked.caller();
    }
    // a saved flow that waits ("wait") is held for the reply connector, as a new node is
    boolean connector = isHeld(config.reply());
    Message message;
    String text = request.bodyText();
    // A JSON body becomes a tree many times its size: counted as working memory while it is
    // read, as its value is counted from the text (Json.treeEstimate), waiting for room; nothing for a body
    // under 64 KB, nor for one that is not parsed (a text kept as it is). The lease ends once the
    // message is made; from there until an inbox takes it the tree is not counted (a short step:
    // straight to the emit)
    try (MemoryLease parse = parseLease(host, request, text)) {
      JsonNode payload = describe(request, text, keptLog, host.log(), host::now);
      CallerKeys.onMessage((ObjectNode) payload, keys, caller);
      message = host.newMessage(payload);
    } catch (Json.TooDeepException e) {
      reply.send(HttpReply.text(400, "The body is " + Json.TOO_DEEP_TEXT + "."));
      return;
    } catch (Overloaded e) {
      // no room to read the body: later (503), or never (413)
      reply.send(Refusal.forBody(busy, host.log(), e, text));
      return;
    }
    try {
      if (connector) {
        int seconds = config.waitSeconds() == null ? 30 : config.waitSeconds();
        // The engine keeps the deadline and calls the caller once.
        host.emitHeld(
            "out",
            message.withReplyHandle(reply),
            Duration.ofSeconds(seconds),
            new Caller(reply, host.log(), config));
      } else {
        host.emit("out", message);
        reply.send(HttpReply.json(202, JSON.createObjectNode().put("accepted", true)));
      }
    } catch (Overloaded e) {
      reply.send(Refusal.forEmit(busy, host.log(), e)); // no room: try again later; too large for any inbox: 413
    } catch (TriggerDisabled e) {
      reply.send(HttpReply.text(503, "Unavailable."));
    }
  }

  /** The value of Reply that holds the request for the reply connector. */
  static final String CONNECTOR = "connector";

  /**
   * The choices of Reply: accepted and connector, and "wait" as well for a node that has it saved,
   * so that an older flow loads without a warning about its setting. A new node is not offered
   * "wait". This stays until a saved setting can be upgraded when the flow is loaded.
   */
  @Override
  public List<Choice> options(String source, Config config, FormView form) {
    List<Choice> choices = new ArrayList<>();
    choices.add(Choice.of("accepted"));
    choices.add(Choice.of(CONNECTOR));
    if (config != null && "wait".equals(config.reply()))
      choices.add(Choice.of("wait", "wait (older setting: answered through the reply connector)"));
    return choices;
  }

  /** Whether a Reply value holds the request for the reply connector: "wait" of old flows too. */
  static boolean isHeld(String reply) {
    return CONNECTOR.equals(reply) || "wait".equals(reply);
  }

  /**
   * The caller held for the engine in {@code connector} mode: it answers the request once, however
   * it ends. Handing the answer over only completes the request's pending answer; the listener
   * writes it to the connection, so a slow client costs the listener's own thread and never the
   * node that sends the reply.
   */
  static final class Caller implements HeldCaller {
    private final PendingReply reply;
    private final Logger log;
    private final Config config;

    /** The 500 this caller was answered with when its reply could not be made into an answer. */
    private volatile Answered refused;

    Caller(PendingReply reply, Logger log, Config config) {
      this.reply = reply;
      this.log = log;
      this.config = config;
    }

    @Override
    public Answered answer(Message message) throws NodeError {
      if (!reply.isOpen()) {
        return Answered.earlier(); // answered already (the deadline came first): nothing to build or write
      }
      HttpReplies.Built answer;
      try {
        answer =
            HttpReplies.build(
                message,
                HttpReplies.statusFrom(config.answerStatus(), message),
                config.answerHeaders(),
                config.answerBody());
      } catch (NodeError e) {
        // The reply cannot be made into an answer: the sender is told in words (no value, the
        // endpoint may be public); the message leaves by the error output with the reason.
        if (reply.send(HttpReply.text(500, NOT_ANSWERABLE))) {
          refused = new Answered(500, NOT_ANSWERABLE.getBytes(StandardCharsets.UTF_8).length);
        }
        throw e;
      }
      return hand(answer);
    }

    @Override
    public Answered timedOut() {
      return hand(
          new HttpReplies.Built(
              HttpReply.text(504, TIMED_OUT), TIMED_OUT.getBytes(StandardCharsets.UTF_8).length));
    }

    @Override
    public Answered gone(String why) {
      Answered already = refused;
      if (already != null) {
        return already; // the engine ends the exchange as gone after the refused reply
      }
      log.info("A request was answered 503: " + why);
      return hand(
          new HttpReplies.Built(
              HttpReply.text(503, UNAVAILABLE),
              UNAVAILABLE.getBytes(StandardCharsets.UTF_8).length));
    }

    private Answered hand(HttpReplies.Built answer) {
      return reply.send(answer.reply())
          ? new Answered(answer.reply().status(), answer.bytes())
          : Answered.earlier();
    }
  }

  static final String NOT_ANSWERABLE =
      "The flow could not make its answer: its status is not a number from 200 to 599.";

  static final String TIMED_OUT = "No answer from the flow in time.";

  static final String UNAVAILABLE =
      "The flow can no longer answer this request. Try again in a moment.";

  /** The HTTP listener's own wait for an answer, by default (a server setting). */
  static final int LISTENER_WAIT_SECONDS = 30;

  /** The listener a config names; blank means the standard one. */
  static String listenerOf(String listener) {
    return listener == null || listener.isBlank() ? "default" : listener.strip();
  }

  private static String methodOf(String method) {
    return method == null || method.isBlank() ? "POST" : method.strip().toUpperCase();
  }

  static String normalise(String path) {
    String p = path == null ? "" : path.strip();
    return p.startsWith("/") ? p : "/" + p;
  }

  /**
   * A body under this many characters reserves nothing: the collector's headroom is there for small
   * things, and a lease per small request is cost on the commonest path.
   */
  static final long PARSE_RESERVE_FROM = Json.RESERVE_FROM;

  private static final String PARSE_HINT = "A smaller request body asks for less.";

  /**
   * The working memory a request body's parse takes while the message is made from it (also HTTP
   * Stream In's, for a whole body): the value as counted from the text ({@link
   * Json#reserveToEmit}); nothing for a body under {@link #PARSE_RESERVE_FROM} or one that is not
   * parsed. A body sent without a Content-Length could not be told before it was read, so its
   * memory is asked for without waiting (it never holds the listener's room while it waits).
   */
  static MemoryLease parseLease(TriggerHost<?> host, HttpRequest request, String text)
      throws Overloaded {
    if (!parsesAsJson(request, text)) {
      return null;
    }
    return request.header("Content-Length") == null
        ? Json.reserveToEmit(host, text, false, CHUNKED_HINT)
        : Json.reserveToEmit(host, text, true, PARSE_HINT);
  }

  /** The payload of the message for one request. */
  static JsonNode describe(HttpRequest request) {
    return describe(request, request.bodyText(), null, null, null);
  }

  /**
   * What a body will need of working memory, told to the listener before it is read: its
   * parse, for a JSON body of 64 KB or more, as {@link #parsesAsJson} reads it. Only the length is
   * known here, so this is a first count to turn a body away unread; once it is read, {@link
   * #parseLease} asks for its value as counted from the text.
   */
  static long bodyNeed(String contentType, long length) {
    String type = contentType == null ? "" : contentType.toLowerCase();
    if (length < PARSE_RESERVE_FROM || !(type.contains("json") || type.isEmpty())) return 0;
    return MemoryEstimate.jsonText(length);
  }

  private static final String CHUNKED_HINT =
      "Send the body with a Content-Length to be told before it is sent.";

  /** Whether a body is read as JSON (a JSON type, or none), as {@link #describe} reads it. */
  static boolean parsesAsJson(HttpRequest request, String text) {
    String type = request.contentType() == null ? "" : request.contentType().toLowerCase();
    return !text.isEmpty() && (type.contains("json") || type.isEmpty());
  }

  /** The payload of the message for one request whose body is {@code text}. */
  static JsonNode describe(
      HttpRequest request,
      String text,
      NumberText.KeptLog keptLog,
      Logger log,
      java.time.InstantSource clock) {
    ObjectNode payload = JSON.createObjectNode();
    payload.put("method", request.method());
    payload.put("path", request.path());
    if (request.pathRest() != null) {
      payload.put("pathRest", request.pathRest()); // on a wildcard path only
    }
    if (request.url() != null) {
      payload.put("url", request.url());
    }
    ObjectNode query = payload.putObject("query");
    request.query().forEach(query::put);
    ObjectNode headers = payload.putObject("headers");
    for (Map.Entry<String, List<String>> h : request.headers().entrySet()) {
      NetworkNodes.putHeader(headers, h.getKey(), h.getValue());
    }
    boolean json = parsesAsJson(request, text);
    JsonNode body = null;
    if (json) {
      try {
        body = JsonNumbers.logged(keptLog, log, clock, () -> JSON.readTree(text));
      } catch (RuntimeException e) {
        if (Json.isTooDeep(e)) {
          throw new Json.TooDeepException(e);
        }
        body = null;
      }
    }
    if (body != null) {
      payload.set("body", body);
    } else {
      payload.put("body", text);
    }
    return payload;
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (config.path() == null || config.path().isBlank()) {
      problems.add(Problem.error("path", "A path is required."));
    } else {
      String wrong = ListenPaths.problem(config.path());
      String clash =
          wrong != null
              ? wrong
              : ListenPaths.clash(
                  config.listener(), config.path(), methodOf(config.method()), draft);
      if (clash != null) {
        problems.add(Problem.error("path", clash));
      }
    }
    if (config.reply() != null
        && !List.of("accepted", "wait", CONNECTOR).contains(config.reply())) {
      problems.add(Problem.error("reply", "Choose accepted or connector."));
    }
    if (config.waitSeconds() != null && config.waitSeconds() < 1) {
      problems.add(Problem.error("waitSeconds", "The wait time limit is at least 1 second."));
    }
    if (isHeld(config.reply()) && config.waitSeconds() != null && config.waitSeconds() > LISTENER_WAIT_SECONDS) {
      problems.add(
          Problem.warning(
              "waitSeconds",
              "The wait time limit is above "
                  + LISTENER_WAIT_SECONDS
                  + " seconds, the HTTP listener's own wait (by default): the listener may answer"
                  + " the sender first, so the longer wait may never take effect."));
    }
    if (config.answerStatus() != null && !config.answerStatus().isBlank()) {
      Paths.checkTemplate("answerStatus", config.answerStatus(), problems);
      if (config.answerStatus().indexOf('{') < 0) {
        Integer fixed = HttpReplies.parseStatus(config.answerStatus());
        if (fixed == null || !HttpReplies.isFinalStatus(fixed)) {
          problems.add(
              Problem.error(
                  "answerStatus",
                  "The answer status is a number from 200 to 599, or a {{path}} to one."));
        }
      }
    }
    Paths.checkTemplate("answerBody", config.answerBody(), problems);
    if (config.answerHeaders() != null) {
      config
          .answerHeaders()
          .values()
          .forEach(v -> Paths.checkTemplate("answerHeaders", v, problems));
    }
    CallerKeys.validate(config.keys(), problems);
    CallerKeys.warnOnStore(config.keys(), draft, problems);
    if (!isHeld(config.reply()) && draft.replyConnected()) {
      problems.add(
          Problem.warning(
              "reply",
              "Messages wired to the reply connector are not used: Reply is "
                  + (config.reply() == null ? "accepted" : config.reply())
                  + "."));
    }
    if (isHeld(config.reply()) && !draft.replyConnected()) {
      int seconds = config.waitSeconds() == null ? 30 : config.waitSeconds();
      problems.add(
          Problem.warning(
              "reply",
              "Nobody answers: callers get 504 after "
                  + seconds
                  + " s. Connect a node to the reply connector."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
