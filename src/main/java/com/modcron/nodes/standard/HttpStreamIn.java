// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "http-stream-in",
    takesOutsideInput = true,
    streamReply = true,
    name = "HTTP Stream In",
    category = "triggers",
    icon = "world-download",
    description =
        "Receives HTTP requests on a path of the server's HTTP listener for flows, like HTTP In,"
            + " and answers each one with a stream: the bytes of a stream that reaches this node's"
            + " stream reply connector (on top) are written to the sender as they come, flushed"
            + " after every read, so server-sent events arrive one by one and a download of any"
            + " size passes through without being held. Each request goes into the flow by 'out'"
            + " as a message (method, path, query, headers and body, as HTTP In sends it). A"
            + " proxy is HTTP Stream In → HTTP Request (Answer as: stream) → the stream reply"
            + " connector. To answer with a plain message instead (a refusal, say), send it"
            + " through a Stream node into the stream reply connector: its payload is the body."
            + " The status and headers come from the stream's origin message, by the Status and"
            + " Headers settings: by default the status and headers HTTP Request put at its result"
            + " path. Hop-by-hop headers (Connection, Keep-Alive, Transfer-Encoding, TE, Trailer,"
            + " Upgrade, Proxy-*) are never passed on; Content-Length only when it is the length"
            + " the stream carries, otherwise the body is chunked. The status and headers are"
            + " written with the first byte, so until then the sender can still be told"
            + " otherwise: 504 when no byte comes within the wait for the first byte; 502 when"
            + " the stream fails before its first byte; 503 when the server has no room for"
            + " another streamed answer (the words say how many it holds; the server setting"
            + " modcron.connections.memory raises it); 500 when the status is not a number from"
            + " 200 to 599 or the headers are not an object, as HTTP In answers (the node log"
            + " says why). After the first byte a stream that stops"
            + " moving is ended by the stream idle time (the server setting streamIdleSeconds),"
            + " and a stream that fails cuts the connection with no clean end, so the sender"
            + " never takes a part for the whole. A sender that hangs up takes the stream down,"
            + " and its source is told (HTTP Request stops reading the upstream answer). The"
            + " output done says how each request ended. A path and method belong to one node,"
            + " of this type or HTTP In. While the node is disabled, being reset or redeployed,"
            + " its path answers 503. Simulating streams nothing: a trigger is not simulated,"
            + " and a simulated HTTP Request or Stream node shows what it would send without"
            + " opening its stream. A trigger has no error output.")
public class HttpStreamIn implements TriggerNode<HttpStreamIn.Config> {

  public record Config(
      @Field(
              label = "Path",
              kind = FieldKind.TEXT,
              required = true,
              help =
                  "The path, for example /download. On the default listener it follows"
                      + " /hooks/<namespace id>; on any other listener it is the whole path. A path"
                      + " and method belong to one node, of this type or HTTP In.")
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
                      + " the standard one: http://<host>:8081/hooks/<namespace id>/<path>.")
          String listener,
      @Field(
              label = "Wait for the first byte (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help =
                  "How long the sender waits for the first byte of the answer; then it gets 504."
                      + " After the first byte the stream idle time applies instead (the server"
                      + " setting streamIdleSeconds): a stream that brings nothing for that long is"
                      + " ended.")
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
                  "The headers of the answer: a {{path}} to an object of names and values in the"
                      + " stream's origin message, by default where HTTP Request put them (its"
                      + " result path, payload). A value that is a list is sent as that header"
                      + " repeated (Set-Cookie). To change them, set fields on the message before"
                      + " HTTP Request and name them here: once the stream has started its origin"
                      + " is fixed. Empty sends only Content-Type (from the stream when known)."
                      + " Headers that are not an object answer the sender 500.")
          String headers) {

    Config(String path, String method, Integer waitSeconds) {
      this(path, method, null, waitSeconds, null, null);
    }
  }

  static final String DEFAULT_STATUS = "{{payload.status}}";
  static final String DEFAULT_HEADERS = "{{payload.headers}}";

  private Registration registration;
  private final FlowBusy busy = new FlowBusy();

  @Override
  public void start(TriggerHost<Config> host) {
    Config config = host.config();
    String method = methodOf(config.method());
    registration =
        host.http(HttpIn.listenerOf(config.listener()))
            .listen(
                method.equals("ANY") ? "*" : method,
                HttpIn.normalise(config.path()),
                (request, reply) -> handle(host, request, reply));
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
    Message message;
    try {
      message = host.newMessage(HttpIn.describe(request));
    } catch (Json.TooDeepException e) {
      reply.send(HttpReply.text(400, "The body is " + Json.TOO_DEEP_TEXT + "."));
      return;
    }
    try {
      // No reply handle on the message: this node answers only by its stream reply connector.
      host.emitHeld(
          "out", message, Duration.ofSeconds(waitOf(config)), new Caller(reply, host.log(), config));
    } catch (Overloaded e) {
      reply.send(busy.answer(host.log(), e));
    } catch (TriggerDisabled e) {
      reply.send(HttpReply.text(503, "Unavailable."));
    }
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
      StreamedHead head;
      try {
        head = StreamedHead.of(origin, statusTemplate, headersTemplate, stream.info());
      } catch (NodeError e) {
        // in words, with no value from the flow: the path may be public
        log.warn("A request was answered 500: " + e.getMessage());
        body.close();
        return words(500, NOT_ANSWERABLE);
      }
      byte[] b = new byte[READ_BYTES];
      int n;
      try {
        n = body.read(b); // status and headers wait for the first byte
      } catch (StreamTimedOut e) {
        return words(504, NO_FIRST_BYTE);
      } catch (StreamFailed e) {
        log.info("A request was answered 502: " + e.getMessage());
        return words(502, FAILED_BEFORE);
      }
      ReplyBody out;
      try {
        out = reply.open(head.status(), head.headers(), head.length());
      } catch (IOException e) {
        throw new NodeError("The caller went away before the answer started: " + e.getMessage(), e);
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
                  "The caller went away after " + Sizes.bytes(written) + " of the answer", e);
            }
            written += n;
          }
          n = body.read(b); // a failure from here on cuts the answer short
        }
        if (head.length() >= 0 && written != head.length()) {
          throw new NodeError(
              "The stream ended after "
                  + Sizes.bytes(written)
                  + " of the "
                  + Sizes.bytes(head.length())
                  + " it said it had; the answer was cut short.");
        }
        try {
          out.close();
        } catch (IOException e) {
          throw new NodeError(
              "The caller went away at the end of the answer, after " + Sizes.bytes(written), e);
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
      return words(504, TIMED_OUT);
    }

    @Override
    public Answered gone(String why) {
      log.info("A request was answered 503: " + why);
      return words(503, why);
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
    } else if (config.path().strip().contains(" ") || config.path().contains("?")) {
      problems.add(Problem.error("path", "A path has no spaces or query string."));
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
        if (fixed == null || !HttpResponse.isFinalStatus(fixed)) {
          problems.add(
              Problem.error("status", "The status is a number from 200 to 599, or a {{path}} to one."));
        }
      }
    }
    Paths.checkTemplate("headers", config.headers(), problems);
    if (draft.reachableDownstream("http-response")) {
      problems.add(
          Problem.warning(
              "path",
              "An HTTP Response downstream cannot answer these requests: HTTP Stream In answers"
                  + " only by its stream reply connector."));
    }
    return problems;
  }

  /** The words for a path and method another HTTP In or HTTP Stream In node holds, or null. */
  static String clash(Config config, DraftView draft) {
    String listener = HttpIn.listenerOf(config.listener());
    String path = HttpIn.normalise(config.path());
    String mine = methodOf(config.method());
    for (String type : List.of("http-in", "http-stream-in")) {
      for (JsonNode other : draft.otherConfigs(type)) {
        JsonNode l = other.get("listener");
        if (!listener.equals(HttpIn.listenerOf(l == null || l.isNull() ? null : l.asString()))) {
          continue;
        }
        JsonNode p = other.get("path");
        if (p == null || !p.isString() || !HttpIn.normalise(p.asString()).equals(path)) {
          continue;
        }
        JsonNode m = other.get("method");
        String given = m == null || m.isNull() ? null : m.asString();
        String theirs =
            type.equals("http-in")
                ? (given == null || given.isBlank() ? "POST" : given.strip().toUpperCase())
                : methodOf(given);
        if (mine.equals(theirs) || mine.equals("ANY") || theirs.equals("ANY")) {
          return "The path "
              + path
              + " is already used by another "
              + (type.equals("http-in") ? "HTTP In" : "HTTP Stream In")
              + " node for "
              + (mine.equals(theirs) ? mine : mine + " and " + theirs)
              + ". A path and method belong to one node, of HTTP In or HTTP Stream In.";
        }
      }
    }
    return null;
  }
}
