// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.Message;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.PendingReply;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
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
    name = "HTTP In",
    category = "triggers",
    icon = "world-download",
    description =
        "Receives HTTP requests on a path of the server's HTTP listener for flows and sends each"
            + " one into the flow as a message. The payload holds method, path, query, headers and"
            + " body; the body is parsed as JSON when it is JSON. The sender is answered either at"
            + " once with 'accepted' (202), or when an HTTP Response node downstream answers; if"
            + " none does within the wait time limit the sender gets 504. While the node is"
            + " disabled, being reset, restarted after a crash or redeployed, its path answers 503"
            + " with Retry-After: 5, never 404 (so a"
            + " sender does not take the address for gone); a hard failed node does the same until"
            + " a reset, and a path the new config drops answers 404 once the new instance is up;"
            + " while the flow is backed up (its inbox is closed for want of memory) the answer is"
            + " 503 with Retry-After and the code 'flow-busy', and the node log says which node is"
            + " backed up.")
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
                      + " as a webhook alias until it is removed.")
          String path,
      @Field(
              label = "Method",
              kind = FieldKind.TEXT,
              options = {"ANY", "GET", "POST", "PUT", "PATCH", "DELETE"},
              defaultValue = "\"POST\"",
              help =
                  "Only requests with this method are received. ANY receives all methods. The names"
                      + " offered are the usual ones; another method name can be typed (the listener"
                      + " reads it in any case, except ANY, which must be in capitals).")
          String method,
      @Field(
              label = "Reply",
              kind = FieldKind.SELECT,
              options = {"accepted", "wait"},
              defaultValue = "\"accepted\"",
              help =
                  "accepted: answer 202 at once. wait: hold the request until an HTTP Response"
                      + " node in this flow answers it.")
          String reply,
      @Field(
              label = "Wait time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              showWhen = "reply=wait",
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
          String listener) {

    /** On the standard listener. */
    Config(String path, String method, String reply, Integer waitSeconds) {
      this(path, method, reply, waitSeconds, null);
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
                (request, reply) -> handle(host, request, reply));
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
    Message message;
    try {
      message = host.newMessage(describe(request));
    } catch (Json.TooDeepException e) {
      reply.send(HttpReply.text(400, "The body is " + Json.TOO_DEEP_TEXT + "."));
      return;
    }
    try {
      if (wait) {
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
                    reply.send(HttpReply.text(504, "No answer from the flow in time."));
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
      reply.send(HttpReply.text(504, "No answer from the flow in time."));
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

  /** The payload of the message for one request. */
  static JsonNode describe(HttpRequest request) {
    ObjectNode payload = JSON.createObjectNode();
    payload.put("method", request.method());
    payload.put("path", request.path());
    ObjectNode query = payload.putObject("query");
    request.query().forEach(query::put);
    ObjectNode headers = payload.putObject("headers");
    for (Map.Entry<String, List<String>> h : request.headers().entrySet()) {
      headers.put(h.getKey(), String.join(", ", h.getValue()));
    }
    String text = request.bodyText();
    String type = request.contentType() == null ? "" : request.contentType().toLowerCase();
    JsonNode body = null;
    if (!text.isEmpty() && (type.contains("json") || type.isEmpty())) {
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
    } else if (config.path().strip().contains(" ") || config.path().contains("?")) {
      problems.add(Problem.error("path", "A path has no spaces or query string."));
    }
    String myListener = listenerOf(config.listener());
    if (config.path() != null && !config.path().isBlank()) {
      String mine = methodOf(config.method());
      for (JsonNode other : draft.otherConfigs("http-in")) {
        JsonNode otherListener = other.get("listener");
        if (!myListener.equals(
            listenerOf(
                otherListener == null || otherListener.isNull()
                    ? null
                    : otherListener.asString()))) {
          continue;
        }
        JsonNode otherPath = other.get("path");
        if (otherPath == null
            || !otherPath.isString()
            || !normalise(otherPath.asString()).equals(normalise(config.path()))) {
          continue;
        }
        JsonNode otherMethod = other.get("method");
        String theirs =
            methodOf(otherMethod == null || otherMethod.isNull() ? null : otherMethod.asString());
        if (mine.equals(theirs) || mine.equals("ANY") || theirs.equals("ANY")) {
          problems.add(
              Problem.error(
                  "path",
                  "The path "
                      + normalise(config.path())
                      + " is already used by another HTTP In"
                      + " node for "
                      + (mine.equals(theirs) ? mine : mine + " and " + theirs)
                      + ". Paths are unique in a namespace."));
          break;
        }
      }
    }
    if (config.reply() != null && !List.of("accepted", "wait").contains(config.reply())) {
      problems.add(Problem.error("reply", "Choose accepted or wait."));
    }
    if (config.waitSeconds() != null && config.waitSeconds() < 1) {
      problems.add(Problem.error("waitSeconds", "The wait time limit is at least 1 second."));
    }
    if ("wait".equals(config.reply())
        && config.waitSeconds() != null
        && config.waitSeconds() > LISTENER_WAIT_SECONDS) {
      problems.add(
          Problem.warning(
              "waitSeconds",
              "The wait time limit is above "
                  + LISTENER_WAIT_SECONDS
                  + " seconds, the HTTP listener's own wait (by default): the listener may answer"
                  + " the sender first, so the longer wait may never take effect."));
    }
    if ("wait".equals(config.reply()) && !draft.reachableDownstream("http-response")) {
      problems.add(
          Problem.warning(
              "reply",
              "Reply is 'wait' but no HTTP Response node is downstream; senders will get 504."));
    }
    return problems;
  }
}
