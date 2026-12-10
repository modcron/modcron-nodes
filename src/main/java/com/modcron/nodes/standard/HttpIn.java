// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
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
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "http-in",
    takesOutsideInput = true,
    replyConnector = true,
    name = "HTTP In",
    category = "triggers",
    icon = "world-download",
    description =
        "Receives HTTP requests on a path of the server's HTTP listener for flows and sends each"
            + " one into the flow as a message. A path ending in /* (/api/*) receives every path"
            + " under it as well, and the rest after the prefix is in pathRest. The payload holds"
            + " method, path, pathRest (on a /* path), url, query, headers (Set-Cookie"
            + " is always a list of its values, every other header is text, repeats joined with a"
            + " comma and a space) and"
            + " body; the body is parsed as JSON when it is JSON. The sender is answered at once"
            + " with 'accepted' (202), or when the flow answers: by a message sent to this node's"
            + " reply connector (any node may connect to it), or by an HTTP Response node"
            + " downstream. The first answer wins. If none comes within the wait time limit the"
            + " sender gets 504. While the node is"
            + " disabled, being reset, restarted after a crash or redeployed, its path answers 503"
            + " with Retry-After: 5, never 404 (so a"
            + " sender does not take the address for gone); a hard failed node does the same until"
            + " a reset, and a path the new config drops answers 404 once the new instance is up;"
            + " while the flow is backed up (its inbox is closed for want of memory) the answer is"
            + " 503 with Retry-After and the code 'flow-busy', and the node log says which node is"
            + " backed up. A JSON body of 64 KiB or more is counted as working memory while it is"
            + " read (about 12 times its size, as a parsed tree takes): it waits for room up to 30"
            + " seconds, then is answered 503 with Retry-After.")
public class HttpIn implements TriggerNode<HttpIn.Config> {

  public record Config(
      @Field(
              label = "Path",
              kind = FieldKind.TEXT,
              required = true,
              help =
                  "The path, for example /orders. On the default listener it follows"
                      + " /hooks/<namespace id>; on any other listener it is the whole path. Unique"
                      + " per listener. The address is /hooks/<namespace id><path>: the namespace's"
                      + " ID, never its name, so renaming the namespace changes nothing. An address"
                      + " the namespace had before (its old name, or a former ID) keeps answering"
                      + " as a webhook alias until it is removed."
                      + ListenPaths.MATCHING_HELP)
          String path,
      @Field(
              label = "Method",
              kind = FieldKind.TEXT,
              options = {"ANY", "GET", "POST", "PUT", "PATCH", "DELETE"},
              defaultValue = "\"POST\"",
              help =
                  "Only requests with this method are received. ANY receives all methods. The names"
                      + " offered are the usual ones; another method name can be typed (the"
                      + " listener reads it in any case, except ANY, which must be in capitals).")
          String method,
      @Field(
              label = "Reply",
              kind = FieldKind.SELECT,
              options = {"accepted", "wait", "connector"},
              defaultValue = "\"accepted\"",
              newNodeValue = "\"connector\"",
              help =
                  "connector: hold the request until a message reaches this node's reply connector;"
                      + " its payload is the answer (by default status 200 and the payload as the"
                      + " body; see the Answer settings). Any node of the flow may connect to the"
                      + " reply connector, and the output done says how each request ended. An HTTP"
                      + " Response node downstream can answer too; the first answer wins. accepted:"
                      + " answer 202 at once. wait: hold the request until an HTTP Response node in"
                      + " this flow answers it (older flows; the reply connector is not used).")
          String reply,
      @Field(
              label = "Wait time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              showWhen = "reply=wait|connector",
              help = "How long to wait for the flow before answering 504.")
          Integer waitSeconds,
      @Field(
              label = "Listener",
              kind = FieldKind.LISTENER,
              pathField = "path",
              methodField = "method",
              help =
                  "Which HTTP listener for flows receives the requests. Empty is the standard one:"
                      + " http://<host>:8081/hooks/<namespace id>/<path>. Any other listener (a"
                      + " server setting, each on its own port) is reached at http://<host>:<its"
                      + " port>/<path>: the path is the whole address path, with no /hooks and no"
                      + " namespace, and is unique across namespaces.")
          String listener,
      @Field(
              label = "Answer status",
              kind = FieldKind.TEXT,
              defaultValue = "\"200\"",
              templates = true,
              showWhen = "reply=connector",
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
              showWhen = "reply=connector",
              help = "Headers of the answer. Values may use {{path}}.")
          Map<String, String> answerHeaders,
      @Field(
              label = "Answer body",
              kind = FieldKind.MULTILINE,
              defaultValue = "\"{{payload}}\"",
              templates = true,
              showWhen = "reply=connector",
              help =
                  "The body of the answer. May use {{path}}, such as {{payload.result}}. If left"
                      + " out, the whole payload is sent. A Content-Type header is added if you do"
                      + " not set one: JSON when the body looks like JSON, otherwise plain text,"
                      + " as HTTP Response does.")
          String answerBody) {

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

  /** The 504 timer: lives while an HTTP In node is started. */
  private static final Shared<ScheduledThreadPoolExecutor> TIMER =
      Shared.timer("modcron-http-in-timeout");

  private final Shared.Hold<ScheduledThreadPoolExecutor> timerHold = new Shared.Hold<>(TIMER);
  private volatile ScheduledThreadPoolExecutor timer;

  /** The requests this node still waits to have answered, with their 504 tasks. */
  private final java.util.Map<PendingReply, Wait> waiting =
      new java.util.concurrent.ConcurrentHashMap<>();

  /** One waiting request: its 504 task, its deadline, and after a stop the thread that keeps it. */
  private static final class Wait {
    final ScheduledFuture<?> task;
    final long deadlineNanos;
    volatile Thread handoff;

    Wait(ScheduledFuture<?> task, long deadlineNanos) {
      this.task = task;
      this.deadlineNanos = deadlineNanos;
    }
  }

  /** How many 504 tasks are queued now (for tests). */
  static int queuedTimeouts() {
    ScheduledThreadPoolExecutor t = TIMER.current();
    return t == null ? 0 : t.getQueue().size();
  }

  private Registration registration;
  private final FlowBusy busy = new FlowBusy();

  @Override
  public void start(TriggerHost<Config> host) {
    Config config = host.config();
    String method = config.method() == null ? "POST" : config.method();
    timer = timerHold.take();
    registration =
        host.http(listenerOf(config.listener()))
            .listen(
                method.equals("ANY") ? "*" : method,
                normalise(config.path()),
                (request, reply) -> handle(host, request, reply),
                HttpIn::bodyNeed);
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    if (registration != null) {
      registration.close();
      registration = null;
    }
    timer = null;
    // A stop (a reset, a deploy, a restart) must not answer a request whose message is in the
    // flow: the flow may still answer it. The timer goes with the last node, so each open
    // deadline is handed to a short-lived thread that answers 504 at the deadline unless the flow
    // answered first. It ends by then, so it holds this plugin no longer than the wait.
    for (var entry : waiting.entrySet()) {
      Wait w = entry.getValue();
      w.task.cancel(false);
      w.handoff = Thread.ofVirtual().start(deadline(entry.getKey(), w.deadlineNanos));
    }
    waiting.clear();
    timerHold.drop();
  }

  private void handle(TriggerHost<Config> host, HttpRequest request, PendingReply reply) {
    Config config = host.config();
    boolean wait = "wait".equals(config.reply());
    boolean connector = CONNECTOR.equals(config.reply());
    Message message;
    String text = request.bodyText();
    // A JSON body becomes a tree several times its size: counted as working memory while it is
    // read, as a parsed tree is (MemoryEstimate.jsonText), waiting for room; nothing for a body
    // under 64 KiB, nor for one that is not parsed (a text kept as it is). The lease ends once the
    // message is made; from there until an inbox takes it the tree is not counted (a short step:
    // straight to the emit)
    long parsed =
        text.length() < PARSE_RESERVE_FROM || !parsesAsJson(request, text)
            ? 0
            : MemoryEstimate.jsonText(text.length());
    // a body sent without a Content-Length could not be told before it was read: its memory is
    // asked for without waiting, so it never holds the listener's room while it waits
    // a small body takes no lease at all: the commonest path pays nothing for the rule
    try (MemoryLease parse =
        parsed == 0
            ? null
            : request.header("Content-Length") == null
                ? WorkWait.now(host.memory(), parsed, CHUNKED_HINT)
                : WorkWait.reserve(host.memory(), parsed, PARSE_HINT)) {
      message = host.newMessage(describe(request, text));
    } catch (Json.TooDeepException e) {
      reply.send(HttpReply.text(400, "The body is " + Json.TOO_DEEP_TEXT + "."));
      return;
    } catch (Overloaded e) {
      reply.send(busy.answer(host.log(), e)); // no room to read the body now: try again later
      return;
    }
    try {
      if (connector) {
        int seconds = config.waitSeconds() == null ? 30 : config.waitSeconds();
        // The engine keeps the deadline and calls the caller once: no timer of the node's own. The
        // handle stays on the message, so an HTTP Response downstream can answer too; the first
        // answer wins.
        host.emitHeld(
            "out",
            message.withReplyHandle(reply),
            Duration.ofSeconds(seconds),
            new Caller(reply, host.log(), config));
      } else if (wait) {
        int seconds = config.waitSeconds() == null ? 30 : config.waitSeconds();
        ScheduledThreadPoolExecutor t = timer;
        if (t == null) {
          reply.send(HttpReply.text(503, "Unavailable."));
          return;
        }
        ScheduledFuture<?> timeout;
        try {
          timeout =
              t.schedule(
                  () -> {
                    waiting.remove(reply);
                    reply.send(HttpReply.text(504, TIMED_OUT));
                  },
                  seconds,
                  TimeUnit.SECONDS);
        } catch (java.util.concurrent.RejectedExecutionException e) {
          reply.send(HttpReply.text(503, "Unavailable."));
          return;
        }
        Wait w = new Wait(timeout, System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds));
        waiting.put(reply, w);
        if (timer == null) { // stopped just now: its timer is gone, so answer here
          waiting.remove(reply);
          timeout.cancel(false);
          reply.send(HttpReply.text(503, "Unavailable."));
          return;
        }
        try {
          host.emit("out", message.withReplyHandle(cancelling(reply, w)));
        } catch (TriggerDisabled e) {
          waiting.remove(reply);
          timeout.cancel(false);
          throw e;
        }
      } else {
        host.emit("out", message);
        reply.send(HttpReply.json(202, JSON.createObjectNode().put("accepted", true)));
      }
    } catch (Overloaded e) {
      reply.send(busy.answer(host.log(), e)); // the flow is backed up: try again later
    } catch (TriggerDisabled e) {
      reply.send(HttpReply.text(503, "Unavailable."));
    }
  }

  /**
   * The reply handle the flow gets: once the request is answered, the 504 task is cancelled, so the
   * answered request is not kept alive for the rest of the wait.
   */
  private PendingReply cancelling(PendingReply reply, Wait wait) {
    return new PendingReply() {
      @Override
      public boolean send(HttpReply answer) {
        boolean sent = reply.send(answer);
        if (sent) {
          waiting.remove(reply);
          wait.task.cancel(false);
          Thread h = wait.handoff;
          if (h != null) {
            h.interrupt(); // answered: the thread that kept the deadline need not wait on
          }
        }
        return sent;
      }

      @Override
      public boolean isOpen() {
        return reply.isOpen();
      }
    };
  }

  /** The value of Reply that holds the request for the reply connector. */
  static final String CONNECTOR = "connector";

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
        return Answered.earlier(); // an HTTP Response answered first: nothing to build or write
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

  /**
   * Answers 504 at the deadline unless the request was answered by then. It sleeps in one-second
   * slices and looks at the request each time, so a request that is answered or dropped by the
   * listener lets the thread (and the plugin it holds) go within a second, not at the deadline.
   */
  static Runnable deadline(PendingReply reply, long deadlineNanos) {
    return () -> {
      try {
        long left;
        while ((left = deadlineNanos - System.nanoTime()) > 0) {
          if (!reply.isOpen()) {
            return;
          }
          TimeUnit.NANOSECONDS.sleep(Math.min(left, TimeUnit.SECONDS.toNanos(1)));
        }
      } catch (InterruptedException e) {
        return; // answered
      }
      reply.send(HttpReply.text(504, TIMED_OUT));
    };
  }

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
  static final long PARSE_RESERVE_FROM = 64 * 1024;

  private static final String PARSE_HINT = "A smaller request body asks for less.";

  /** The payload of the message for one request. */
  static JsonNode describe(HttpRequest request) {
    return describe(request, request.bodyText());
  }

  /**
   * What a body will need of working memory, told to the listener before it is read: its
   * parse, for a JSON body of 64 KiB or more, as {@link #parsesAsJson} reads it.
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
  static JsonNode describe(HttpRequest request, String text) {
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
        body = JSON.readTree(text);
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
      problems.add(Problem.error("reply", "Choose accepted, wait or connector."));
    }
    if (config.waitSeconds() != null && config.waitSeconds() < 1) {
      problems.add(Problem.error("waitSeconds", "The wait time limit is at least 1 second."));
    }
    boolean waits = "wait".equals(config.reply()) || CONNECTOR.equals(config.reply());
    if (waits && config.waitSeconds() != null && config.waitSeconds() > LISTENER_WAIT_SECONDS) {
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
        if (fixed == null || !HttpResponse.isFinalStatus(fixed)) {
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
    boolean responseDownstream = draft.reachableDownstream("http-response");
    if (!CONNECTOR.equals(config.reply()) && draft.replyConnected()) {
      problems.add(
          Problem.warning(
              "reply",
              "Messages wired to the reply connector are not used: Reply is "
                  + (config.reply() == null ? "accepted" : config.reply())
                  + "."));
    }
    if ("wait".equals(config.reply()) && !responseDownstream) {
      problems.add(
          Problem.warning(
              "reply",
              "Reply is 'wait' but no HTTP Response node is downstream; senders will get 504."));
    }
    if (CONNECTOR.equals(config.reply())) {
      boolean connected = draft.replyConnected();
      if (connected && responseDownstream) {
        problems.add(
            Problem.warning(
                "reply",
                "This request is answered by the reply connector and by an HTTP Response"
                    + " downstream; the first answer wins, and the other is not sent (an HTTP"
                    + " Response that comes second leaves by its error output)."));
      } else if (!connected && !responseDownstream) {
        int seconds = config.waitSeconds() == null ? 30 : config.waitSeconds();
        problems.add(
            Problem.warning(
                "reply",
                "Nobody answers: callers get 504 after "
                    + seconds
                    + " s. Connect a node to the reply connector, or put an HTTP Response"
                    + " downstream."));
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
