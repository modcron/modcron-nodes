// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.ConnectionsFull;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.HeldCaller;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.Logger;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.PendingReply;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.ReplyBody;
import com.modcron.node.StreamFailed;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamTimedOut;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@NodeType(
    id = "http-stream-in",
    takesOutsideInput = true,
    streamReply = true,
    streamOutputs = {"body"},
    name = "HTTP Stream In",
    category = "web",
    icon = "world-download",
    description =
        
        """
        Receives HTTP requests on a path of the server's HTTP listener for flows, like HTTP In, \
        and answers each one with a stream: the bytes of a stream that reaches this node's stream \
        reply connector (on top) are written to the sender as they come, flushed after every read,\
         so server-sent events arrive one by one and a download of any size passes through without\
         being held. Each request goes into the flow by `out` as a message. A trigger has no error\
         output.

        ## Input

        Each request goes into the flow by `out` as a message (`method`, `path`, `pathRest`, \
        `url`, `query`, `headers` and `body`, as HTTP In sends it). A path ending in `/*` receives\
         every path under it, so a proxy sends `pathRest` on to the upstream with HTTP Request's \
        Path from the message.

        With Body as: stream the message has no body, and the body goes on the stream output \
        `body` as it arrives, any size, at the sender's pace (an upload to File Write).

        ## Output

        The answer is the stream reaching the stream reply connector. The status and headers come \
        from the stream's origin message, by the Status and Headers settings: by default the \
        status and headers HTTP Request put at its result path.

        - Hop-by-hop headers (Connection, Keep-Alive, Transfer-Encoding, TE, Trailer, Upgrade, \
        Proxy-*) are never passed on.
        - Content-Length is passed on only when it is the length the stream carries, otherwise the\
         body is chunked.

        To answer with a plain message instead (a refusal, say), send it through a Stream node \
        into the stream reply connector: its payload is the body. The output `done` says how each \
        request ended.

        ## Limits

        - A body past Largest body (1024 MB by default) is answered 413.
        - After the first byte a stream that stops moving is ended by the stream idle time (the \
        server setting `streamIdleSeconds`).
        - The server has room for a limited number of streamed answers at once; the server setting\
         `modcron.connections.memory` raises it.

        ## Errors

        The status and headers are written with the first byte, so until then the sender can still\
         be told otherwise:

        - 504 when no byte comes within the wait for the first byte;
        - 502 when the stream fails before its first byte;
        - 503 with `Retry-After` when the server has no room for another stream (the node log says \
        how many it holds);
        - 500 when the status is not a number from 200 to 599 or the headers are not an object, as\
         HTTP In answers (the node log says why).

        Other cases:

        - A body the flow fails to take (a node refused it) is answered 502 without the flow's \
        words (the node log has them). To give the sender an upstream's own answer instead (its \
        413, say), turn on HTTP Request's 'Treat other statuses as normal', so that answer comes \
        back through the stream reply. With Body as: stream the wait for the first byte counts \
        from the body's end.
        - A stream that fails after the first byte cuts the HTTP connection with no clean end, so the \
        sender never takes a part for the whole.
        - A sender that hangs up takes the stream down, and its source is told (HTTP Request stops\
         reading the upstream answer).
        - While the node is disabled, being reset or redeployed, its path answers 503.
        - Callers need a key works as on HTTP In: a caller without a known key is answered 401 \
        and nothing goes into the flow, the record's value is on the message as `caller`, and the \
        header that carried the key is left out of the message.

        ## Good to know

        - A proxy is HTTP Stream In → HTTP Request (Answer as: stream) → the stream reply connector.
        - A path and method belong to one node, of this type or HTTP In.
        - Simulating streams nothing: a trigger is not simulated, and a simulated HTTP Request or \
        Stream node shows what it would send without opening its stream.""")
public class HttpStreamIn implements TriggerNode<HttpStreamIn.Config> {

  public record Config(
      @Field(
              label = "Path",
              kind = FieldKind.TEXT,
              required = true,
              help =
                  """
                  The path, for example /download. On the default listener it follows \
                  /hooks/<namespace id>; on any other listener it is the whole path.

                  A path and method belong to one node, of this type or HTTP In.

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
              defaultValue = "\"GET\"",
              help =
                  "Only requests with this method are received. ANY receives all methods. Another"
                      + " method name can be typed.")
          String method,
      @Field(
              label = "Listener",
              kind = FieldKind.LISTENER,
              pathField = "path",
              methodField = "method",
              help =
                  "Which HTTP listener for flows receives the requests, as for HTTP In. Empty is"
                      + " the standard one. \"Reached at\" under this field shows the full address.")
          String listener,
      @Field(
              label = "Wait for the first byte (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help =
                  """
                  How long the sender waits for the first byte of the answer; then it gets 504.

                  After the first byte the stream idle time applies instead (the server setting \
                  streamIdleSeconds): a stream that brings nothing for that long is ended.""")
          Integer waitSeconds,
      @Field(
              label = "Status",
              kind = FieldKind.TEXT,
              defaultValue = "\"{{payload.status}}\"",
              templates = true,
              help =
                  "The status of the answer, 200 to 599, read from the stream's origin message:"
                      + " by default where HTTP Request put it (its result path, payload). A fixed"
                      + " number works too. A status that is not a number from 200 to 599 answers"
                      + " the sender 500.")
          String status,
      @Field(
              label = "Headers",
              kind = FieldKind.TEXT,
              defaultValue = "\"{{payload.headers}}\"",
              templates = true,
              help =
                  """
                  The headers of the answer: a {{path}} to an object of names and values in the \
                  stream's origin message, by default where HTTP Request put them (its result \
                  path, payload).

                  A value that is a list is sent as that header repeated (Set-Cookie).

                  To change them, set fields on the message before HTTP Request and name them \
                  here: once the stream has started its origin is fixed. Empty sends only \
                  Content-Type (from the stream when known). Headers that are not an object answer\
                   the sender 500.""")
          String headers,
      @Field(
              label = "Body as",
              kind = FieldKind.SELECT,
              options = {"message", "stream"},
              defaultValue = "\"message\"",
              help =
                  """
                  - message: the request's body in the message on 'out', as HTTP In puts it (up to\
                   the listener's largest body).
                  - stream: the message on 'out' has no body, and the body goes on the stream \
                  output 'body' as it arrives, any size, at the sender's pace (an upload to File \
                  Write, or on to HTTP Request).""")
          String bodyAs,
      @Field(
              label = "Largest body (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "1024",
              showWhen = "bodyAs=stream",
              help =
                  """
                  The largest request body taken as a stream, in MB, counted as it arrives.

                  Empty: no limit, which the operator chooses knowing that any sender reaching the\
                   path may then send as much as it likes.

                  A body declared larger is answered 413 at once and nothing goes into the flow; a\
                   body that runs past it fails its stream, and the sender gets 413 unless it was \
                  answered already.""")
          Integer maxBodyMib,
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

    Config(String path, String method, Integer waitSeconds) {
      this(path, method, null, waitSeconds, null, null, null, null);
    }

    /** Without "Callers need a key" (as before it). */
    Config(
        String path,
        String method,
        String listener,
        Integer waitSeconds,
        String status,
        String headers,
        String bodyAs,
        Integer maxBodyMib) {
      this(
          path, method, listener, waitSeconds, status, headers, bodyAs, maxBodyMib, null, null,
          null);
    }

    CallerKeys.Setting keys() {
      return CallerKeys.Setting.of(callersNeedKey, keySentIn, keyStore);
    }

    Config(
        String path,
        String method,
        String listener,
        Integer waitSeconds,
        String status,
        String headers) {
      this(path, method, listener, waitSeconds, status, headers, null, null);
    }

    boolean streamsBody() {
      return STREAM.equals(bodyAs);
    }
  }

  static final String STREAM = "stream";

  static final String DEFAULT_STATUS = "{{payload.status}}";
  static final String DEFAULT_HEADERS = "{{payload.headers}}";

  private Registration registration;
  private final FlowBusy busy = new FlowBusy();
  private final NumberText.KeptLog keptLog = new NumberText.KeptLog();
  private final CallerKeys.Alarm keysAlarm = new CallerKeys.Alarm();

  /**
   * Whether a caller is let in, by "Callers need a key": the record's value of its key (null when
   * the setting is off, or a record of null), or a refusal already sent; see {@link CallerKeys}.
   */
  private CallerKeys.Outcome admit(
      TriggerHost<Config> host, HttpRequest request, PendingReply reply) {
    CallerKeys.Setting keys = host.config().keys();
    CallerKeys.Outcome checked = CallerKeys.admitted(host, keys, request, keysAlarm);
    if (!checked.lets()) reply.send(checked.refusal());
    return checked;
  }

  @Override
  public void start(TriggerHost<Config> host) {
    Config config = host.config();
    String method = methodOf(config.method());
    var http = host.http(HttpIn.listenerOf(config.listener()));
    String m = method.equals("ANY") ? "*" : method;
    String path = HttpIn.normalise(config.path());
    com.modcron.node.HeadCheck check =
        config.keys().on() ? CallerKeys.headCheck(host, config.keys(), keysAlarm) : null;
    registration =
        config.streamsBody()
            ? http.listenStreamingBody(
                m,
                path,
                (request, body, reply) -> handleStreaming(host, request, body, reply),
                check)
            // a whole body is parsed as HTTP In parses it: the same need, told before it is read
            : http.listen(
                m, path, (request, reply) -> handle(host, request, reply), HttpIn::bodyNeed, check);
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
    CallerKeys.Outcome in = admit(host, request, reply);
    if (!in.lets()) return;
    Message message;
    String text = request.bodyText();
    // a JSON body is parsed as HTTP In parses it, with the same reserve while the message is made
    try (com.modcron.node.MemoryLease parse = HttpIn.parseLease(host, request, text)) {
      var payload =
          (tools.jackson.databind.node.ObjectNode)
              HttpIn.describe(request, text, keptLog, host.log(), host::now);
      CallerKeys.onMessage(payload, config.keys(), in.caller());
      message = host.newMessage(payload);
    } catch (Json.TooDeepException e) {
      reply.send(HttpReply.text(400, "The body is " + Json.TOO_DEEP_TEXT + "."));
      return;
    } catch (com.modcron.node.Overloaded e) {
      // no room to read the body: later (503), or never (413)
      reply.send(Refusal.forBody(busy, host.log(), e, text));
      return;
    }
    try {
      // No reply handle on the message: this node answers only by its stream reply connector.
      host.emitHeld(
          "out", message, Duration.ofSeconds(waitOf(config)), new Caller(reply, host.log(), config));
    } catch (Overloaded e) {
      reply.send(Refusal.forEmit(busy, host.log(), e));
    } catch (TriggerDisabled e) {
      reply.send(HttpReply.text(503, "Unavailable."));
    }
  }

  /** A request whose body is handed on unread: the message on 'out', the body on 'body'. */
  private void handleStreaming(
      TriggerHost<Config> host, HttpRequest request, InputStream body, PendingReply reply) {
    Config config = host.config();
    CallerKeys.Outcome in = admit(host, request, reply);
    if (!in.lets()) return; // before a byte of the body is read
    long limit =
        config.maxBodyMib() == null || config.maxBodyMib() <= 0
            ? -1
            : (long) config.maxBodyMib() << 20;
    long declared = declaredLength(request);
    if (limit >= 0 && declared > limit) {
      reply.send(HttpReply.text(413, tooLarge(limit)));
      return;
    }
    var payload = (tools.jackson.databind.node.ObjectNode) HttpIn.describe(request);
    payload.remove("body"); // the body goes on 'body'
    CallerKeys.onMessage(payload, config.keys(), in.caller());
    Message message = host.newMessage(payload);
    Caller caller = new Caller(reply, host.log(), config);
    String type = request.contentType();
    var info = new com.modcron.node.StreamInfo(null, type == null || type.isBlank() ? null : type, declared);
    try {
      host.emitHeld(
          "out",
          message,
          Duration.ofSeconds(waitOf(config)),
          caller,
          new Outputs.Opening("body", message, info, out -> copyBody(body, out, limit, declared, caller)));
    } catch (ConnectionsFull e) {
      String why = e.getMessage() == null ? NO_ROOM : e.getMessage();
      host.log().info("A request was answered 503: " + why); // the server's words stay in the log
      reply.send(notNow());
    } catch (Overloaded e) {
      reply.send(Refusal.forEmit(busy, host.log(), e));
    } catch (TriggerDisabled e) {
      reply.send(HttpReply.text(503, "Unavailable."));
    }
  }

  /** The request body onto the stream, counted against the limit, flushed as it comes. */
  static void copyBody(InputStream body, OutputStream out, long limit, long declared, Caller caller)
      throws Exception {
    byte[] b = new byte[READ_BYTES];
    long n = 0;
    while (true) {
      int r;
      try {
        r = body.read(b);
      } catch (IOException e) {
        throw new NodeError(
            "The sender stopped sending the body after " + Sizes.words(n) + ": " + e.getMessage(), e);
      }
      if (r < 0) break;
      n += r;
      if (limit >= 0 && n > limit) {
        caller.tooLarge = tooLarge(limit);
        throw new NodeError(caller.tooLarge);
      }
      out.write(b, 0, r); // waits while the readers are behind: the sender's pace
    }
    if (declared >= 0 && n != declared) {
      throw new NodeError(
          "The request body ended after "
              + Sizes.words(n)
              + " of the "
              + Sizes.words(declared)
              + " it said it had.");
    }
  }

  static String tooLarge(long limit) {
    return "The request body is larger than the limit of " + (limit >> 20) + " MB.";
  }

  /** The Content-Length the request declares, or -1. */
  static long declaredLength(HttpRequest request) {
    for (var h : request.headers().entrySet()) {
      if (h.getKey().equalsIgnoreCase("content-length") && !h.getValue().isEmpty()) {
        try {
          long v = Long.parseLong(h.getValue().getFirst().strip());
          return v < 0 ? -1 : v;
        } catch (NumberFormatException e) {
          return -1;
        }
      }
    }
    return -1;
  }

  static int waitOf(Config config) {
    return config.waitSeconds() == null ? 30 : Math.max(1, config.waitSeconds());
  }

  static String methodOf(String method) {
    return method == null || method.isBlank() ? "GET" : method.strip().toUpperCase();
  }

  static final String TIMED_OUT = "No answer from the flow in time.";
  static final String NO_FIRST_BYTE = "No answer from the flow in time: nothing came to stream.";
  static final String FAILED_BEFORE = "The flow's answer failed before it started.";
  static final String BODY_FAILED = "The flow could not take the request's body.";

  /** What a caller is told when the server cannot take the request now: no sizes, no settings. */
  static final String NOT_NOW = "The server has no room for this request now; try again later.";

  /** The answer to a request the server cannot take now: 503 with {@code Retry-After}, our own words. */
  static HttpReply notNow() {
    return new HttpReply(
        503,
        java.util.Map.of(
            "Content-Type", "text/plain; charset=utf-8", "Retry-After", FlowBusy.RETRY_AFTER_SECONDS),
        NOT_NOW.getBytes(StandardCharsets.UTF_8));
  }

  /** How the engine's words start when there is no room for another stream. */
  static final String NO_ROOM = "no room for another stream";
  static final String NOT_ANSWERABLE =
      "The flow could not make its answer: its status is not a number from 200 to 599, or its"
          + " headers are not an object.";
  static final String MESSAGE_REPLY =
      "HTTP Stream In answers only by a stream: send a message through a Stream node into its"
          + " stream reply connector.";

  /** Read size: a read returns what has come, at most this; every read is written and flushed. */
  static final int READ_BYTES = 64 * 1024;

  /**
   * The caller held for the engine: answered once, by a stream, or in words when none comes or it
   * fails before its first byte.
   */
  static final class Caller implements HeldCaller {
    private final PendingReply reply;
    private final Logger log;
    private final Config config;

    /** Set when the request body ran past the limit: the sender is then told 413. */
    volatile String tooLarge;

    Caller(PendingReply reply, Logger log, Config config) {
      this.reply = reply;
      this.log = log;
      this.config = config;
    }

    @Override
    public Answered answer(Message message) throws NodeError {
      throw new NodeError(MESSAGE_REPLY); // no message reply connector: never matched
    }

    @Override
    public Answered answer(Message origin, StreamIn stream) throws Exception {
      String statusTemplate = config.status() == null ? DEFAULT_STATUS : config.status();
      String headersTemplate = config.headers() == null ? DEFAULT_HEADERS : config.headers();
      InputStream body = stream.body();
      // status and headers wait for the first byte: a stream that fails before it is a 502 (or 504
      // when none comes), whatever its origin message could or could not say about a status
      byte[] b = new byte[READ_BYTES];
      int n;
      try {
        n = body.read(b);
      } catch (StreamTimedOut e) {
        return tooLarge != null ? words(413, tooLarge) : words(504, NO_FIRST_BYTE);
      } catch (StreamFailed e) {
        if (tooLarge != null) {
          return words(413, tooLarge);
        }
        log.info("A request was answered 502: " + e.getMessage());
        return words(502, FAILED_BEFORE);
      }
      StreamedHead head;
      try {
        head = StreamedHead.of(origin, statusTemplate, headersTemplate, stream.info());
      } catch (NodeError e) {
        // in words, with no value from the flow: the path may be public
        log.warn("A request was answered 500: " + e.getMessage());
        body.close();
        return words(500, NOT_ANSWERABLE);
      }
      ReplyBody out;
      try {
        out = reply.open(head.status(), head.headers(), head.length());
      } catch (IOException e) {
        throw new NodeError("The caller went away before the answer started: " + Why.of(e), e);
      }
      long written = 0;
      boolean clean = false;
      try {
        while (n >= 0) {
          if (n > 0) {
            try {
              out.write(b, 0, n);
              out.flush(); // as it comes: server-sent events one by one
            } catch (IOException e) {
              throw new NodeError(
                  "The caller went away after " + Sizes.words(written) + " of the answer", e);
            }
            written += n;
          }
          n = body.read(b); // a failure from here on cuts the answer short
        }
        if (head.length() >= 0 && written != head.length()) {
          throw new NodeError(
              "The stream ended after "
                  + Sizes.words(written)
                  + " of the "
                  + Sizes.words(head.length())
                  + " it said it had; the answer was cut short.");
        }
        try {
          out.close();
        } catch (IOException e) {
          throw new NodeError(
              "The caller went away at the end of the answer, after " + Sizes.words(written), e);
        }
        clean = true;
      } finally {
        if (!clean) {
          out.abort(); // no clean end: the sender never takes a part for the whole
        }
      }
      return new Answered(head.status(), written);
    }

    @Override
    public Answered timedOut() {
      String large = tooLarge;
      if (large != null) {
        return words(413, large);
      }
      return words(504, TIMED_OUT);
    }

    @Override
    public Answered gone(String why) {
      String large = tooLarge;
      if (large != null) {
        return words(413, large);
      }
      if (!config.streamsBody() || why != null && why.startsWith(NO_ROOM)) {
        log.info("A request was answered 503: " + why); // the server's words stay in the log
        return answered(notNow());
      }
      // with Body as: stream, the body's stream failed in the flow (a node refused it): its words
      // may hold values from the flow or an upstream, so the sender is told only that it failed;
      // the log says why
      log.info("A request was answered 502: " + why);
      return words(502, BODY_FAILED);
    }

    private Answered answered(HttpReply answer) {
      return reply.send(answer)
          ? new Answered(answer.status(), answer.body().length)
          : Answered.earlier();
    }

    private Answered words(int status, String text) {
      return reply.send(HttpReply.text(status, text))
          ? new Answered(status, text.getBytes(StandardCharsets.UTF_8).length)
          : Answered.earlier();
    }
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (config.path() == null || config.path().isBlank()) {
      problems.add(Problem.error("path", "A path is required."));
    } else if (ListenPaths.problem(config.path()) != null) {
      problems.add(Problem.error("path", ListenPaths.problem(config.path())));
    } else {
      String clash = clash(config, draft);
      if (clash != null) {
        problems.add(Problem.error("path", clash));
      }
    }
    if (config.waitSeconds() != null && config.waitSeconds() < 1) {
      problems.add(Problem.error("waitSeconds", "The wait for the first byte is at least 1 second."));
    }
    if (config.waitSeconds() != null && config.waitSeconds() > HttpIn.LISTENER_WAIT_SECONDS) {
      problems.add(
          Problem.warning(
              "waitSeconds",
              "The wait for the first byte is above "
                  + HttpIn.LISTENER_WAIT_SECONDS
                  + " seconds, the HTTP listener's own wait (by default): the listener may answer"
                  + " the sender first."));
    }
    String status = config.status();
    if (status != null && !status.isBlank()) {
      Paths.checkTemplate("status", status, problems);
      if (status.indexOf('{') < 0) {
        Integer fixed = HttpReplies.parseStatus(status);
        if (fixed == null || !HttpReplies.isFinalStatus(fixed)) {
          problems.add(
              Problem.error("status", "The status is a number from 200 to 599, or a {{path}} to one."));
        }
      }
    }
    Paths.checkTemplate("headers", config.headers(), problems);
    if (config.bodyAs() != null && !List.of("message", STREAM).contains(config.bodyAs())) {
      problems.add(Problem.error("bodyAs", "Choose message or stream."));
    }
    if (config.maxBodyMib() != null && config.maxBodyMib() < 1) {
      problems.add(Problem.error("maxBodyMib", "The largest body is at least 1 MB, or empty."));
    }
    CallerKeys.validate(config.keys(), problems);
    CallerKeys.warnOnStore(config.keys(), draft, problems);
    return problems;
  }

  /** The words for a path and method another HTTP In or HTTP Stream In node holds, or null. */
  static String clash(Config config, DraftView draft) {
    return ListenPaths.clash(config.listener(), config.path(), methodOf(config.method()), draft);
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
