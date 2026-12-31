// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.HttpReply;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamNode;
import com.modcron.node.StreamOuts;
import com.modcron.node.TlsTrust;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "http-request",
    name = "HTTP Request",
    category = "web",
    icon = "world-upload",
    streamInputs = {"body"},
    streamOutputs = {"stream"},
    description =
        
        """
        Calls an outside HTTP API and puts the answer into the message. Header values, the body \
        and the URL may use `{{path}}` to take values from the message. The answer is written to \
        the result path (the payload by default) as status, headers and body. A reply with a \
        status outside 200 to 299 goes to the error output with the answer attached, unless 'Treat\
         other statuses as normal' is on.

        ## Input

        Header values and body may use `{{path}}` to take values from the message. The URL may \
        too, and its values are URL-encoded:

        - in the path and query, `{{path}}` is inserted as one encoded piece (a space becomes \
        `%20`, and `/ ? & = #` are encoded);
        - `{{{path}}}` inserts the value raw;
        - a URL that is only `{{path}}` is inserted as it is;
        - `{{path}}` in the host or port is an error (use `{{{path}}}`), except a \
        variable: `{{vars.baseUrl}}/orders/{{payload.id}}` inserts the base address as it is, \
        the namespace's own setting, changed in one place (Settings › Variables);
        - `{{secrets.name}}` inserts a secret (Settings › Secrets), encoded as one piece wherever \
        it stands, before the path too: `https://me:{{secrets.password}}@host/…`; a URL that is \
        only `{{secrets.name}}` (a webhook address kept as a secret) is inserted as it is, and \
        `{{{secrets.name}}}` inserts it as it is, anywhere. The node's own words, output and log show `‹secret name›`, \
        never the value.

        A name and password in the address (`https://me:{{secrets.password}}@host/…`) are sent \
        as Basic authentication, not in the address, and the node shows the address with \
        `‹name and password›` in their place. An Authorization header of your own, or the Bearer \
        token secret, is sent instead of them. A redirect to another host is followed without them.

        A secret for the other server goes in a header as `{{secrets.name}}`, for example Authorization \
        `Bearer {{secrets.github}}`: the value is sent, and the node shows `‹secret github›`. A \
        secret that is not there is an error of that message, and nothing is sent.

        A method that is not GET, POST, PUT, PATCH, DELETE, HEAD or OPTIONS is refused in words on\
         the error output. GET and HEAD have no body.

        Headers from the message leave out the ones that belong to one connection (Connection, \
        Keep-Alive, Transfer-Encoding, TE, Trailer, Upgrade, Proxy-*) and Host, Content-Length, \
        Expect and Accept-Encoding.

        A stream reaching the stream input `body` is sent as the request's body, as it arrives, \
        any size: the request is made from the stream's origin message as the settings make it for\
         a message (Body is not used), with the stream's length when it is known, else chunked, \
        and its content type unless a Content-Type header is set; the time limit then counts from \
        the body's end. The answer goes on as below, a message on `out` or the stream `stream`. A \
        request with a body from a stream is sent once and never again, whatever happens: a \
        refusal or a failure after it started goes to the error output in words, saying it may or \
        may not have been carried out. A body from a stream is never sent when simulated.

        Connect either the message input or the body stream, not both: each one makes a call.

        ## Output

        The answer is written to the result path (the payload by default) as status, headers and \
        body:

        - `Set-Cookie` is always a list of its values; every other header is text (repeats joined \
        with a comma and a space);
        - the body is parsed as JSON when it is JSON.

        Answer as 'stream' sends the answer's body as it arrives, any size, on the stream output \
        `stream` (to File Write or Stream Buffer, say), at the pace of the slowest node reading \
        it, and nothing on `out`: the stream starts from the message with status and headers at \
        the result path, once they have come within the time limit. A status outside 200 to 299 \
        goes to the error output as below, with no stream; an answer that breaks off fails the \
        stream in words, so nothing after it treats it as whole (File Write leaves no file). \
        When the far end ends the connection early, everything that had arrived is passed on \
        first; a reset can lose what was still on its way. The error's byte count is always what \
        was passed on.

        ## Limits

        - An answer over 10 MB is an error.
        - A JSON answer is read into a value only when the server has the working memory for it, \
        and when it is no larger than 'Largest JSON answer'; otherwise it goes to the error output\
         as text at `body`, in words saying the request was carried out.
        - The memory a value takes is\040"""
            + Json.SIZES_HELP
            + """
        . How large an answer is read as JSON depends on the server's memory and on what else it \
        holds; a larger one is kept as text.

        ## Errors

        These go to the error output:

        - a reply with a status outside 200 to 299, with the answer attached, unless 'Treat other \
        statuses as normal' is on;
        - network failures, a bad URL, a missing secret and the time limit;
        - an https server's certificate that this server does not trust: it names both ways out \
        (see 'Don't check the server's certificate');
        - a proxy that cannot be reached, refuses the host (403) or wants a sign-in it did not get\
         (407): an error in words, never a 407 answer.

        Retries: if the server drops the connection before any answer, a GET or a HEAD is sent \
        again by Java's own client, up to 5 attempts within moments (it only reads, and the \
        setting is Java's, not this node's). POST, PUT, PATCH, DELETE and OPTIONS are never sent \
        again by anything in this node, and a failure after one was sent says it may or may not \
        have been carried out. A GET whose connection drops may be sent again by Java's HTTP \
        client: do not use GET for something that mustn't happen twice (a trigger link, a device \
        toggle).

        When a server ends its connections without saying so (an older device that answers \
        HTTP/1.0, say), the node notices it at the first call that fails, and from then on every \
        call to it gets a new connection instead of reusing one. That failed call is not sent \
        again: the same failure comes from a server that carried the call out and then closed. \
        Before you send such a call again, check at the server whether it was carried out.

        ## Good to know

        - Calls go through the server's outbound proxy, if it has one, signing in to it when the \
        server has a proxy password (when the server's proxy is changed, a node already started \
        uses the new one from its next call, within a couple of seconds).
        - An https server's certificate is checked.
        - A proxied upload is HTTP Stream In (Body as: stream) → HTTP Request (its body from the \
        stream, Answer as: stream) → HTTP Stream In's stream reply.
        - A proxy that sends on what it was sent, whatever the method: HTTP In or HTTP Stream In \
        (any method) → HTTP Request with Method 'From the message' (`payload.method`), Path from \
        the message `payload.pathRest` (which HTTP In and HTTP Stream In fill when their path ends\
         in `/*`: the rest of the path, with its leading slash), Query from the message \
        `payload.query`, Headers from the message `payload.headers`, and Body `{{payload.body}}` \
        (or HTTP Stream In's body stream) → the reply.
        - The path is not part of the URL template because `{{path}}` encodes `/` as `%2F`; Path \
        from the message takes an already encoded path, keeps what is encoded and the slashes.
        - The call really happens even when simulated (with stream, it shows the start of the body\
         and reads no more), so this node is not safe to simulate.""")
public class HttpRequestNode
    implements ProcessNode<HttpRequestNode.Config>, StreamNode<HttpRequestNode.Config> {

  public record Config(
      @Field(
              label = "Method",
              kind = FieldKind.SELECT,
              options = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", FROM_MESSAGE},
              defaultValue = "\"GET\"",
              help =
                  "The HTTP method. 'From the message' takes it from the message, at the path"
                      + " below (HTTP In and HTTP Stream In put it at payload.method): a proxy"
                      + " sends what it was sent.")
          String method,
      @Field(
              label = "URL",
              kind = FieldKind.TEXT,
              required = true,
              templates = true,
              help =
                  """
                  The full address, http or https. May use {{path}}: its value is URL-encoded in \
                  the path and query (a space becomes %20), and a field that is only {{path}} is \
                  inserted as it is.

                  {{{path}}} inserts the value raw, for a host, a base URL or a piece that is \
                  already encoded. {{path}} in the host or port is refused: use {{{path}}}; a \
                  variable there goes in as it is: {{vars.baseUrl}}/orders/{{payload.id}}.

                  {{secrets.name}} inserts a secret, encoded like any value, before the path too \
                  (https://me:{{secrets.password}}@host); the node shows ‹secret name› in place \
                  of it. A name and password in the address (me:{{secrets.password}}@) are sent \
                  as Basic authentication, unless Headers or the Bearer token secret give an \
                  Authorization.""")
          String url,
      @Field(
              label = "Headers",
              kind = FieldKind.KEY_VALUE,
              templates = true,
              help =
                  "Request headers. Values may use {{path}}, and {{secrets.name}} for a secret"
                      + " (Bearer {{secrets.github}}): it is sent, never shown. A value with a"
                      + " character a header cannot carry (outside printable ASCII, or a line break)"
                      + " is refused for that message, and nothing is sent.")
          Map<String, String> headers,
      @Field(
              label = "Body",
              kind = FieldKind.MULTILINE,
              templates = true,
              help =
                  "The request body, for methods that have one. May use {{path}}. A Content-Type"
                      + " of application/json is added when the body looks like JSON and you set"
                      + " none.")
          String body,
      @Field(
              label = "Bearer token secret",
              kind = FieldKind.SECRET,
              help =
                  "The name of a secret holding a token. It is sent as 'Authorization: Bearer'."
                      + " Leave empty for none.")
          String bearerSecret,
      @Field(
              label = "Answer time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help = "The whole call, including reading the answer.")
          Integer timeoutSeconds,
      @Field(
              label = "Treat other statuses as normal",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  """
                  Off: a status outside 200 to 299 goes to the error output. On: every status \
                  leaves by 'out' and the flow looks at the status itself.

                  The server's outbound proxy wanting a sign-in (407) is not the server's answer: \
                  it is always an error.""")
          Boolean anyStatusIsNormal,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the answer (status, headers, body) is written. Must be under payload, or"
                      + " the payload itself.")
          String resultPath,
      @Field(
              label = "Don't check the server's certificate",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  """
                  Off (the default): an https server's certificate must come from an authority \
                  this server trusts (Java's own, or one in modcron.tls.extra-certificates) and \
                  name the host. On: it is not checked at all (any issuer, self-signed, expired, \
                  any name), for a device whose certificate cannot be put there.

                  Anyone on the network path could then read or change the call and its answer, \
                  the token included. The draft check and the node log say so.""")
          Boolean skipTlsChecks,
      @Field(
              label = "Answer as",
              kind = FieldKind.SELECT,
              options = {"message", "stream"},
              defaultValue = "\"message\"",
              help =
                  """
                  - message: the whole answer in the message (at most 10 MB), by 'out'.
                  - stream: the body as it arrives, any size, on the stream output 'stream'; the \
                  time limit is then for the answer to start (its status and headers), and a body \
                  that stops moving is ended by the stream's idle time.

                  When the body breaks off, the error output gets the message that asked, \
                  unchanged (so a flow can reconnect from there), with the answer's status and \
                  headers, the bytes and the seconds in its error's details. Everything that \
                  had arrived is passed on first; a reset can lose what was still on its way. \
                  The bytes are always what was passed on.""")
          String answerAs,
      @Field(
              label = "Method path",
              kind = FieldKind.PATH,
              showWhen = "method=From the message",
              defaultValue = "\"payload.method\"",
              help =
                  "Where the method is read when Method is 'From the message'. A value that is not"
                      + " GET, POST, PUT, PATCH, DELETE, HEAD or OPTIONS is refused in words, on"
                      + " the error output.")
          String methodFrom,
      @Field(
              label = "Path from the message",
              kind = FieldKind.PATH,
              defaultValue = "\"\"",
              help =
                  """
                  Empty: none. For a proxy, payload.pathRest, which HTTP In and HTTP Stream In \
                  fill when their path ends in /*: an URL path that is already encoded, as sent \
                  (like /a%20b/c, with its leading slash), added to the end of the URL's path.

                  What is encoded stays as it is (%20 is never made %2520); only what a path may \
                  not hold (a space, say) is encoded. A part that is . or .. (also as %2e) is \
                  refused, and so is %2F or %5C inside a part, so a request cannot climb out of \
                  the URL's path.""")
          String pathFrom,
      @Field(
              label = "Query from the message",
              kind = FieldKind.PATH,
              defaultValue = "\"\"",
              help =
                  "Empty: none. A path such as payload.query: an object of names and values (a"
                      + " list gives the name repeated) added to the URL's query, encoded.")
          String queryFrom,
      @Field(
              label = "Headers from the message",
              kind = FieldKind.PATH,
              defaultValue = "\"\"",
              help =
                  """
                  Empty: none (it is not on by itself: after another HTTP Request, payload.headers\
                   holds the answer's headers). A path such as payload.headers: an object of names\
                   and values, sent as request headers, as HTTP In gives them.

                  Left out: Connection, Keep-Alive, Transfer-Encoding, TE, Trailer, Upgrade, \
                  Proxy-*, Host, Content-Length, Expect and Accept-Encoding (this node reads the \
                  answer as it is, not compressed). A header set in Headers above, or the bearer \
                  token, replaces the one from the message.""")
          String headersFrom,
      @Field(
              label = "While a stream is open, a new message",
              kind = FieldKind.SELECT,
              options = {OPENS_ANOTHER, WAITS, IS_IGNORED},
              showWhen = "answerAs=stream",
              defaultValue = "\"opens another\"",
              help =
                  """
                  What a message does while an answer this node streams is still open.

                  - opens another: it calls again, and both streams run.
                  - waits: it waits in the inbox until the open stream has ended (looked at every \
                  second), then calls; with 'waits', Workers must be 1 (the engine hands messages \
                  back on one worker only).
                  - is ignored: it is dropped and counted in the node's log, not an error, also \
                  with several workers; a message that holds a waiting caller (from HTTP In) \
                  answers it at once with 503, "<this node's name> already has a stream open and \
                  ignores new messages until it ends", and a Retry-After of 5 seconds, so the \
                  caller does not wait out its time limit.

                  For a far end that allows one HTTP connection per key, or to keep a reconnect loop \
                  from opening a second stream.""")
          String whileOpen,
      @Field(
              label = "Read a JSON answer into a value",
              kind = FieldKind.BOOLEAN,
              showWhen = "answerAs=message",
              defaultValue = "true",
              help =
                  """
                  On: an answer whose content type is JSON is put at body as a value. Off: body is\
                   always the answer's text. A value takes several times the answer in working \
                  memory; when the server has no room for it, the answer goes to the error output \
                  as text at body, as does one nested too deeply to read, so nothing is lost once \
                  the request has gone.

                  One exception: on a small server under the G1 collector, a JSON answer near the \
                  limit may be read as a value and then refused by the next node's inbox. It then \
                  reaches the error output without its body, in the server's words ('refused: the \
                  server is low on memory …; not carried: no room'), which do not say that the \
                  request was carried out: it was, once.""")
          Boolean jsonAsValue,
      @Field(
              label = "Largest JSON answer (MB)",
              kind = FieldKind.NUMBER,
              showWhen = "jsonAsValue=true",
              defaultValue = DEFAULT_LARGEST_JSON_TEXT,
              help =
                  """
                  The largest JSON answer read into a value, 0.1 to 10. At 10, the default, it is \
                  the limit on any answer: every JSON answer the server has room for is a value, \
                  as before the setting came. A JSON answer over a lower setting goes to the error\
                   output with the answer as text at body: the request was carried out and nothing\
                   is lost.

                  Whatever the setting, the server's room decides below it, the same way. A value \
                  takes\040"""
                      + LARGEST_JSON_COST_TEXT
                      + """
                  , for a list of small records (JSON text), up to three times that for lists of lists.""")
          Double largestJsonMb) {

    /** The settings of before the JSON answer's size could be set. */
    public Config(
        String method,
        String url,
        Map<String, String> headers,
        String body,
        String bearerSecret,
        Integer timeoutSeconds,
        Boolean anyStatusIsNormal,
        String resultPath,
        Boolean skipTlsChecks,
        String answerAs,
        String methodFrom,
        String pathFrom,
        String queryFrom,
        String headersFrom,
        String whileOpen) {
      this(
          method,
          url,
          headers,
          body,
          bearerSecret,
          timeoutSeconds,
          anyStatusIsNormal,
          resultPath,
          skipTlsChecks,
          answerAs,
          methodFrom,
          pathFrom,
          queryFrom,
          headersFrom,
          whileOpen,
          null,
          null);
    }

    /** The settings of before a message could wait for an open stream. */
    public Config(
        String method,
        String url,
        Map<String, String> headers,
        String body,
        String bearerSecret,
        Integer timeoutSeconds,
        Boolean anyStatusIsNormal,
        String resultPath,
        Boolean skipTlsChecks,
        String answerAs,
        String methodFrom,
        String pathFrom,
        String queryFrom,
        String headersFrom) {
      this(
          method,
          url,
          headers,
          body,
          bearerSecret,
          timeoutSeconds,
          anyStatusIsNormal,
          resultPath,
          skipTlsChecks,
          answerAs,
          methodFrom,
          pathFrom,
          queryFrom,
          headersFrom,
          (String) null);
    }

    /** The settings of before the message could say where the method, path, query and headers come from. */
    public Config(
        String method,
        String url,
        Map<String, String> headers,
        String body,
        String bearerSecret,
        Integer timeoutSeconds,
        Boolean anyStatusIsNormal,
        String resultPath,
        Boolean skipTlsChecks,
        String answerAs) {
      this(
          method,
          url,
          headers,
          body,
          bearerSecret,
          timeoutSeconds,
          anyStatusIsNormal,
          resultPath,
          skipTlsChecks,
          answerAs,
          null,
          null,
          null,
          null,
          (String) null);
    }
  }

  /** The Largest JSON answer setting's default, in MB (10^6 bytes), and as the field gives it. */
  static final double DEFAULT_LARGEST_JSON_MB = 10;

  static final String DEFAULT_LARGEST_JSON_TEXT = "10";

  /** The highest setting, in MB: the limit on any answer ({@link #MAX_BODY_BYTES}) itself. */
  static final double LARGEST_JSON_MAX_MB = 10;

  /**
   * What the help says a list of small records takes as a value, from records numbered as they come
   * to the same values repeated (a test checks both ends).
   */
  static final String LARGEST_JSON_COST_TEXT = "about 37 to 47 times its size in memory";

  /** Whether a JSON answer is read into a value (the tickbox, on when not set). */
  static boolean jsonAsValue(Config c) {
    return c.jsonAsValue() == null || c.jsonAsValue();
  }

  /**
   * The largest JSON answer read into a value, in bytes: the setting, within 0.1 to 10 MB. At 10
   * (the default) it is the limit on any answer (10 MiB), so no answer is text for the setting's
   * sake that was a value before it came.
   */
  static long largestJsonBytes(Config c) {
    double mb = c.largestJsonMb() == null ? DEFAULT_LARGEST_JSON_MB : c.largestJsonMb();
    if (mb >= LARGEST_JSON_MAX_MB) return MAX_BODY_BYTES;
    return Math.round(Math.max(0.1, mb) * 1e6);
  }

  /** The setting as the words give it: "0.5 MB". */
  static String largestJsonText(Config c) {
    return mb(largestJsonBytes(c));
  }

  /** Bytes in MB (10^6 bytes), as the setting is: "0.5 MB", "1.02 MB". */
  static String mb(long bytes) {
    return new java.math.BigDecimal(bytes)
            .movePointLeft(6)
            .setScale(bytes >= 100_000 ? 2 : 3, java.math.RoundingMode.HALF_UP)
            .stripTrailingZeros()
            .toPlainString()
        + " MB";
  }

  /** Whether an answer is JSON over the Largest JSON answer (kept as text, by the error output). */
  static boolean jsonOver(Config c, HttpResponse<?> response, long bytes) {
    return jsonAsValue(c) && isJson(response) && bytes > largestJsonBytes(c);
  }

  /** The words for a JSON answer over the setting; the request was carried out. */
  static String overWords(Config c, HttpResponse<?> response, long bytes, String method) {
    return "The server answered "
        + response.statusCode()
        + " with "
        + mb(bytes)
        + " of JSON, more than Largest JSON answer ("
        + largestJsonText(c)
        + "), so it is kept as text at body. The "
        + method
        + " request was carried out.";
  }

  private static boolean isJson(HttpResponse<?> response) {
    return response.headers().firstValue("content-type").orElse("").toLowerCase().contains("json");
  }

  static final String OPENS_ANOTHER = "opens another";
  static final String WAITS = "waits";
  static final String IS_IGNORED = "is ignored";

  /** How often a waiting message looks again whether the open stream has ended. */
  static final Duration WAIT_RECALL = Duration.ofSeconds(1);

  /** The answers each node is streaming now, by node id: across its workers. */
  static final java.util.concurrent.ConcurrentHashMap<
          String, java.util.concurrent.atomic.AtomicInteger>
      OPEN = new java.util.concurrent.ConcurrentHashMap<>();

  /** The messages each node ignored since its open stream began, by node id. */
  static final java.util.concurrent.ConcurrentHashMap<
          String, java.util.concurrent.atomic.AtomicLong>
      IGNORED = new java.util.concurrent.ConcurrentHashMap<>();

  static int open(String nodeId) {
    var n = OPEN.get(nodeId);
    return n == null ? 0 : n.get();
  }

  private static java.util.concurrent.atomic.AtomicInteger counter(String nodeId) {
    // never removed: a node id's counter stays, so a slot is always taken and given back on one
    return OPEN.computeIfAbsent(nodeId, k -> new java.util.concurrent.atomic.AtomicInteger());
  }

  /** A stream of this node's opens (opens another): counted until {@link #closed}. */
  static void opened(String nodeId) {
    if (counter(nodeId).getAndIncrement() == 0) IGNORED.remove(nodeId);
  }

  /**
   * Takes the node's one slot for a call that may open a stream (waits, is ignored): false while a
   * stream of it is open or another worker's call holds the slot. Checked and taken in one step, so
   * messages on several workers at once make one call.
   */
  static boolean claim(String nodeId) {
    if (!counter(nodeId).compareAndSet(0, 1)) return false;
    IGNORED.remove(nodeId);
    return true;
  }

  static void closed(String nodeId) {
    counter(nodeId).decrementAndGet();
  }

  /** The Method choice that reads the method from the message. */
  static final String FROM_MESSAGE = "From the message";

  /** The methods this node sends. */
  static final List<String> METHODS =
      List.of("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS");

  /** The largest answer body read, so one call cannot exhaust memory. */
  static final int MAX_BODY_BYTES = 10 * 1024 * 1024;

  /**
   * Added to the error of a request that is not safe to repeat when the server may have received
   * it. This node never repeats a request by itself. Java's HTTP client repeats a GET or a HEAD
   * whose connection is dropped before any answer (up to 5 attempts, within moments; the setting
   * is the JVM's and also bounds redirects, so it is not switched off here) and no other method;
   * {@code HttpRequestSendOnceTest} holds both.
   */
  static final String MAY_HAVE_HAPPENED =
      ". The request may or may not have been carried out (not repeated, as it is not safe to"
          + " repeat).";

  static boolean safeToRepeat(String method) {
    return !method.equals("POST") && !method.equals("PATCH");
  }

  private static final JsonMapper JSON = Json.MAPPER;

  /**
   * The clients, one per trust, shared by every HTTP Request node of this plugin: one selector
   * thread and one connection pool for all of them, so nodes calling the same API reuse its
   * connections. Built from the host's builder ({@code host.httpClient(trust)}: the server's
   * outbound proxy and its sign-in, the authorities it trusts, or none checked), which is the same
   * for every node of a server; the rest (redirects, connect timeout) is the same for every node
   * too. Counted: a started node holds its client, a call holds it while it runs, and the last to
   * let go shuts it down and drops it, so a replaced plugin's class loader is not kept alive.
   */
  static final class Pool {
    final PoolKey key;
    final HttpClient client;

    /** What builds a client of one call; null in a client of one call. */
    private final HttpClient.Builder builder;

    /**
     * The servers (origins) that ended a kept connection under a call: each call to one of them gets
     * a client of its own. Kept while the client is; at most {@link #MAX_CLOSING_SERVERS}.
     */
    private final java.util.Set<String> closing = java.util.concurrent.ConcurrentHashMap.newKeySet();

    int users; // guarded by POOLS

    Pool(PoolKey key, HttpClient client, HttpClient.Builder builder) {
      this.key = key;
      this.client = client;
      this.builder = builder;
    }

    /** Whether this is a client of one call, shut down when the call lets go. */
    boolean ofOneCall() {
      return builder == null;
    }

    void closes(URI uri) {
      if (builder != null && closing.size() < MAX_CLOSING_SERVERS) closing.add(origin(uri));
    }

    boolean isClosing(URI uri) {
      return !closing.isEmpty() && closing.contains(origin(uri));
    }
  }

  /**
   * The most servers a shared client remembers as ending their connections; past it, calls to a
   * further one keep reusing connections (and may fail as before, in words).
   */
  static final int MAX_CLOSING_SERVERS = 1000;

  /** Scheme, host and port: whom a connection goes to. */
  static String origin(URI uri) {
    String scheme = uri.getScheme().toLowerCase(java.util.Locale.ROOT);
    int port = uri.getPort() >= 0 ? uri.getPort() : scheme.equals("https") ? 443 : 80;
    return scheme + "://" + uri.getHost().toLowerCase(java.util.Locale.ROOT) + ":" + port;
  }

  /**
   * The client for a call to {@code uri}: the shared one, or, for a server known to end its
   * connections, a client of this call alone, built as the shared one was (same proxy, trust and
   * sign-in). Java's client keeps a connection whose answer did not say "Connection: close", even
   * from an HTTP/1.0 server that ends it, and may then write the next request into it; a client of
   * one call has no connection to reuse. Give it back with {@link #release}, which shuts it down.
   */
  static Pool forCall(NodeHost<Config> host, URI uri) throws NodeError {
    Pool shared = acquire(host);
    if (!shared.isClosing(uri)) return shared;
    try {
      HttpClient one;
      synchronized (shared.builder) {
        one = VirtualHttp.build(shared.builder);
      }
      Pool p = new Pool(shared.key, one, null);
      p.users = 1;
      return p;
    } finally {
      release(shared);
    }
  }

  /**
   * Notes that a call's connection ended before any answer, on the shared client: the next calls
   * to that server get a client of their own. The call itself is never sent again: the same failure
   * comes from a server that read it, carried it out and then closed.
   */
  static void endedBeforeAnswer(Pool pool, URI uri) {
    pool.closes(uri);
  }

  /**
   * Whether a call's failure is a connection that ended before any answer: an I/O failure that is
   * not a refused connection, a failed TLS handshake or a time limit (the client's connect time
   * limit or a request's own), each of which says nothing about how the server ends connections.
   */
  static boolean endedBeforeAnswer(Throwable failure) {
    boolean io = false;
    for (Throwable t = failure; t != null; t = t.getCause()) {
      if (t instanceof java.net.ConnectException
          || t instanceof javax.net.ssl.SSLHandshakeException
          || t instanceof java.net.http.HttpTimeoutException) {
        return false;
      }
      if (t instanceof IOException) io = true;
    }
    return io;
  }

  /** What a shared client was built for: the trust, and the outbound proxy it was given. */
  record PoolKey(TlsTrust trust, String proxy) {}

  /**
   * One client per trust and outbound proxy, shared while any node holds it. A changed proxy gets a
   * new client; holders of the old one keep it until they let go, and the last one shuts it down.
   */
  static final java.util.Map<PoolKey, Pool> POOLS = new java.util.HashMap<>();

  /** The proxy of the builder, as text, found at most every {@link #PROBE_NANOS} (and at a start). */
  private static final java.util.Map<TlsTrust, long[]> PROBED_AT = new java.util.EnumMap<>(TlsTrust.class);

  private static final java.util.Map<TlsTrust, String> PROBED = new java.util.EnumMap<>(TlsTrust.class);
  static final long PROBE_NANOS = 2_000_000_000L;

  /**
   * Which proxy the host's builder gives: asked of a throwaway client (a builder does not say), for
   * a made-up address. Cached for a moment, so a call does not build a client to ask.
   */
  private static String proxyOf(HttpClient.Builder builder, TlsTrust trust, boolean fresh) {
    synchronized (PROBED_AT) {
      long now = System.nanoTime();
      long[] at = PROBED_AT.get(trust);
      if (!fresh && at != null && now - at[0] < PROBE_NANOS) return PROBED.get(trust);
      HttpClient probe = builder.build();
      String key;
      try {
        key =
            probe
                .proxy()
                .map(p -> p.select(URI.create("http://probe.invalid/")))
                .filter(l -> !l.stream().allMatch(x -> x.type() == java.net.Proxy.Type.DIRECT))
                .map(String::valueOf)
                .orElse("none"); // a selector that only ever says DIRECT is no proxy: one key
      } finally {
        probe.shutdownNow();
      }
      PROBED_AT.put(trust, new long[] {now});
      PROBED.put(trust, key);
      return key;
    }
  }

  /**
   * Takes a hold on the client for this node's trust. The host is asked every time, so a node
   * whose type does not say it skips TLS checks is refused the unverified one in core's words,
   * even when another node's is open.
   */
  static Pool acquire(NodeHost<Config> host) throws NodeError {
    return acquire(host, false);
  }

  private static Pool acquire(NodeHost<Config> host, boolean atStart) throws NodeError {
    TlsTrust trust = trust(host.config());
    HttpClient.Builder builder = host.httpClient(trust);
    PoolKey key = new PoolKey(trust, proxyOf(builder, trust, atStart));
    synchronized (POOLS) {
      Pool p = POOLS.get(key);
      if (p == null) {
        builder.followRedirects(HttpClient.Redirect.NORMAL).connectTimeout(Duration.ofSeconds(10));
        p = new Pool(key, VirtualHttp.build(builder), builder);
        POOLS.put(key, p);
      }
      p.users++;
      return p;
    }
  }

  /** Gives a hold back; the last one shuts the client down (a client of one call, at once). */
  static void release(Pool p) {
    synchronized (POOLS) {
      if (--p.users > 0) {
        return;
      }
      if (!p.ofOneCall()) POOLS.remove(p.key, p);
    }
    p.client.shutdownNow();
  }

  /** The hold this node takes at start and gives back at stop; null while not started. */
  private Pool held; // guarded by this

  /** Whether the certificate of the server is checked, by this node's config. */
  static TlsTrust trust(Config c) {
    return Boolean.TRUE.equals(c.skipTlsChecks()) ? TlsTrust.UNVERIFIED : TlsTrust.VERIFIED;
  }

  private final NumberText.KeptLog keptLog = new NumberText.KeptLog();

  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    return trust(c) == TlsTrust.UNVERIFIED;
  }

  @Override
  public void start(NodeHost<Config> host) throws NodeError {
    Pool p = acquire(host, true);
    Pool before;
    synchronized (this) {
      before = held;
      held = p;
    }
    if (before != null) {
      release(before);
    }
  }

  @Override
  public void stop(NodeHost<Config> host) {
    Pool p;
    synchronized (this) {
      p = held;
      held = null;
    }
    if (p != null) {
      release(p);
    }
  }

  /** Whether the request never left: the TLS handshake failed (an untrusted certificate, say). */
  private static boolean handshakeFailed(Throwable e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof javax.net.ssl.SSLHandshakeException) {
        return true;
      }
    }
    return false;
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config config = host.config();
    String nodeId = host.node().id();
    boolean oneAtATime =
        "stream".equals(config.answerAs())
            && !host.simulating()
            && (WAITS.equals(config.whileOpen()) || IS_IGNORED.equals(config.whileOpen()));
    if (oneAtATime && !claim(nodeId)) {
      if (WAITS.equals(config.whileOpen())) return Outputs.notYet(in, WAIT_RECALL);
      long n =
          IGNORED
              .computeIfAbsent(nodeId, k -> new java.util.concurrent.atomic.AtomicLong())
              .incrementAndGet();
      host.log()
          .info(
              "Ignored: an answer this node streams is still open ("
                  + n
                  + " ignored since it opened).");
      answerIgnored(in, host);
      return Outputs.none();
    }
    boolean[] handed = {false};
    try {
      return call(in, config, host, oneAtATime, handed);
    } finally {
      // the slot taken above goes back on every way out that opened no stream (an error, another
      // status, a failure): a stream gives it back when it ends
      if (oneAtATime && !handed[0]) closed(nodeId);
    }
  }

  /** The wait a caller of an ignored message is asked to leave before it tries again. */
  static final int IGNORED_RETRY_AFTER_SECONDS = 5;

  /** What a caller is told when its message is ignored because a stream is open. */
  static String ignoredWords(String nodeName) {
    return "'"
        + nodeName
        + "' already has a stream open and ignores new messages until it ends";
  }

  /**
   * Answers the caller an ignored message holds, at once: 503 in words with a Retry-After, so it is
   * not left to wait out its time limit for a 504. A message that holds no caller (or whose caller
   * was answered already) leaves nothing to do.
   */
  private static void answerIgnored(Message in, NodeHost<Config> host) {
    String words = ignoredWords(host.node().name());
    try {
      host.reply(
          in,
          new HttpReply(
              503,
              Map.of(
                  "Content-Type",
                  "text/plain; charset=utf-8",
                  "Retry-After",
                  Integer.toString(IGNORED_RETRY_AFTER_SECONDS)),
              words.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
      try {
        // the engine's hold of the caller (HTTP In's reply connector) ends now, not at its deadline
        host.answerCall(in, false);
      } catch (NodeError | RuntimeException held) {
        // the caller was not held that way, or is no longer: nothing to end
      }
      return;
    } catch (NodeError | UnsupportedOperationException notAnHttpRequest) {
      // no HTTP request waits on this message, or it was answered already: a caller held another way
      // (a trigger's own, such as an MCP tool's) is answered below
    }
    try {
      host.answerCall(in.withPayload(host.json().stringNode(words)), true);
    } catch (NodeError | UnsupportedOperationException noCaller) {
      // nobody waits on this message
    }
  }

  private Outputs call(
      Message in, Config config, NodeHost<Config> host, boolean claimed, boolean[] handed)
      throws NodeError {
    Prepared prepared = prepare(in, config, host, false);
    String method = prepared.method();
    HttpRequest.Builder builder = prepared.builder();
    String body = prepared.body();
    String shownUrl = prepared.shownUrl();
    ShownSecrets shown = prepared.shown();
    int seconds = config.timeoutSeconds() == null ? 30 : Math.max(1, config.timeoutSeconds());
    boolean streaming = "stream".equals(config.answerAs());
    if (!streaming) {
      builder.timeout(Duration.ofSeconds(seconds)); // the whole call
    }
    builder.method(
        method,
        body.isEmpty() || method.equals("GET") || method.equals("HEAD")
            ? HttpRequest.BodyPublishers.noBody()
            : HttpRequest.BodyPublishers.ofString(body));

    HttpResponse<java.io.InputStream> response = null;
    String responseBody;
    long answerBytes;
    HttpRequest request = builder.build();
    Pool pool = forCall(host, request.uri());
    boolean handedOver = false;
    Thread bounded = null;
    try {
      response =
          streaming
              ? start(pool, request, seconds)
              : pool.client.send(request, HttpResponse.BodyHandlers.ofInputStream());
      boolean ok = response.statusCode() >= 200 && response.statusCode() < 300;
      if (streaming && (ok || Boolean.TRUE.equals(config.anyStatusIsNormal()))) {
        Outputs o =
            stream(in, config, prepared, response, pool, seconds, host, claimed, handed);
        handedOver = true;
        return o;
      }
      if (streaming) {
        bounded = closeAfter(response.body(), seconds); // an error answer read whole, in time
      }
      try (java.io.InputStream in2 = response.body()) {
        byte[] bytes =
            Bytes.upTo(
                in2, declaredLength(method, response), MAX_BODY_BYTES + 1);
        if (bytes.length > MAX_BODY_BYTES) {
          throw new NodeError(
              "The answer is larger than the limit of " + MAX_BODY_BYTES / (1024 * 1024) + " MB");
        }
        answerBytes = bytes.length;
        responseBody = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
      }
    } catch (java.net.http.HttpTimeoutException e) {
      throw new NodeError(
          "The call took longer than "
              + Sizes.seconds(seconds)
              + (safeToRepeat(method) ? "" : MAY_HAVE_HAPPENED),
          e);
    } catch (IOException e) {
      boolean notArrived = e instanceof java.net.ConnectException || handshakeFailed(e);
      if (response == null && endedBeforeAnswer(e)) endedBeforeAnswer(pool, request.uri());
      throw new NodeError(
          "The call failed: "
              + shown.words(Why.of(e))
              + (safeToRepeat(method) || notArrived ? "" : MAY_HAVE_HAPPENED),
          shown.cause(e));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new NodeError("The call was interrupted", e);
    } finally {
      if (bounded != null) bounded.interrupt();
      if (!handedOver) release(pool);
    }

    boolean over = jsonOver(config, response, answerBytes);
    AsText[] why = {null};
    Message out = result(in, response, responseBody, config, host, method, over, true, why);
    if (over) {
      return Outputs.error(out, overWords(config, response, answerBytes, method));
    }
    if (why[0] != null) {
      return Outputs.error(out, why[0].words(response, responseBody, answerBytes, method));
    }
    boolean ok = response.statusCode() >= 200 && response.statusCode() < 300;
    if (!ok && !Boolean.TRUE.equals(config.anyStatusIsNormal())) {
      return Outputs.error(out, "The server answered " + response.statusCode());
    }
    return Outputs.to("out", out);
  }

  /**
   * The body's length as the answer declares it; -1 if not, or for an answer that has no body
   * whatever the header says (to a HEAD; 204 and 304).
   */
  static long declaredLength(String method, HttpResponse<?> response) {
    if (method.equals("HEAD") || response.statusCode() == 204 || response.statusCode() == 304) {
      return -1;
    }
    return response.headers().firstValueAsLong("content-length").orElse(-1);
  }

  /**
   * A request as the node's settings make it for a message: method, URL, headers and the bearer
   * token; the Body setting's text unless the body comes from a stream.
   */
  record Prepared(
      String method,
      String url,
      String shownUrl,
      ShownSecrets shown,
      HttpRequest.Builder builder,
      String body,
      boolean hasType) {

    /**
     * The name of the answer's stream: the last part of the URL's path, as the node shows it
     * ({@code ‹secret name›} where a secret stands), or null.
     */
    String streamName() {
      if (shownUrl.equals(url)) {
        String path = URI.create(url).getPath();
        return path == null || path.isEmpty() || path.endsWith("/")
            ? null
            : path.substring(path.lastIndexOf('/') + 1);
      }
      String u = shownUrl;
      int cut = u.indexOf('#');
      if (cut >= 0) u = u.substring(0, cut);
      cut = u.indexOf('?');
      if (cut >= 0) u = u.substring(0, cut);
      int scheme = u.indexOf("://");
      int start = scheme < 0 ? 0 : u.indexOf('/', scheme + 3);
      if (start < 0 || u.endsWith("/")) return null;
      String last = u.substring(u.lastIndexOf('/') + 1);
      try {
        return java.net.URLDecoder.decode(last.replace("+", "%2B"), java.nio.charset.StandardCharsets.UTF_8);
      } catch (IllegalArgumentException e) {
        return last;
      }
    }
  }

  /**
   * The method: the setting, or with 'From the message' the text at the method path (payload.method
   * by default). Anything that is not one of {@link #METHODS} is refused in words.
   */
  static String methodOf(Message in, Config config) throws NodeError {
    String chosen = config.method() == null ? "GET" : config.method().strip();
    if (!chosen.equals(FROM_MESSAGE)) {
      return chosen.toUpperCase(java.util.Locale.ROOT);
    }
    String path =
        config.methodFrom() == null || config.methodFrom().isBlank()
            ? "payload.method"
            : config.methodFrom().strip();
    JsonNode value;
    try {
      value = Path.parse(path).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("The method cannot be read from " + path + ": " + Why.of(e), e);
    }
    if (value == null || value.isNull() || value.isMissingNode()) {
      throw new NodeError("The message has no method at " + path + ".");
    }
    if (!value.isString()) {
      throw new NodeError("The method at " + path + " is not text.");
    }
    String m = value.asString().strip().toUpperCase(java.util.Locale.ROOT);
    if (!METHODS.contains(m)) {
      throw new NodeError(
          "The method at "
              + path
              + " is "
              + (isSecretPath(path) ? Path.shownSecret(Path.parse(path).secretName()) : "'" + FromMessage.clip(value.asString()) + "'")
              + ", which this node does not send. It sends "
              + String.join(", ", METHODS)
              + ".");
    }
    return m;
  }

  /**
   * A header whose value a secret filled in, refused in words when it holds a character a header
   * cannot carry (outside printable ASCII, or a line break): the HTTP client would send it changed
   * or refuse it in words that quote it. Names the secrets, never the value; nothing is sent.
   */
  private static void refuseUnsendable(String name, String template, String value, Message in)
      throws NodeError {
    if (!sendable(value)) throw new NodeError(unsendable(name, Path.renderShown(template, in).strip()));
  }

  /** What the node's words show in place of a URL's user info. */
  static final String USER_INFO_SHOWN = "‹name and password›";

  /**
   * The Basic authentication for a URL's raw user info ({@code user:password}, each part
   * percent-encoded as the URL holds it): decoded, joined by ':', base64 of its UTF-8.
   */
  static String basic(String rawUserInfo) {
    int colon = rawUserInfo.indexOf(':');
    String user = UserInfo.decode(colon < 0 ? rawUserInfo : rawUserInfo.substring(0, colon));
    String password = colon < 0 ? "" : UserInfo.decode(rawUserInfo.substring(colon + 1));
    return "Basic "
        + java.util.Base64.getEncoder()
            .encodeToString((user + ":" + password).getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  /** A URL's user info: found, taken out, decoded. */
  static final class UserInfo {
    private UserInfo() {}

    /** The URL with the user info (and its '@') replaced by {@code with}; as it is if it has none. */
    static String without(String url, String with) {
      int scheme = url.indexOf("://");
      if (scheme < 0) return url;
      int start = scheme + 3;
      int end = url.length();
      for (char c : new char[] {'/', '?', '#'}) {
        int i = url.indexOf(c, start);
        if (i >= 0 && i < end) end = i;
      }
      int at = url.lastIndexOf('@', end - 1);
      if (at < start) return url;
      return url.substring(0, start) + with + url.substring(at + 1);
    }

    /** Percent-decoding as a URL means it ('+' is a plus, not a space). */
    static String decode(String s) {
      try {
        return java.net.URLDecoder.decode(s.replace("+", "%2B"), java.nio.charset.StandardCharsets.UTF_8);
      } catch (IllegalArgumentException e) {
        return s; // a '%' not followed by two hex digits: taken as written
      }
    }
  }

  /** Whether a header can carry the value as it is: printable ASCII and tabs, no line breaks. */
  static boolean sendable(String value) {
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if ((c < 0x20 && c != '\t') || c > 0x7E) return false;
    }
    return true;
  }

  /** The words for a header that cannot be sent; {@code shown}, if given, is its value as shown. */
  static String unsendable(String name, String shown) {
    return "Invalid request: the header "
        + name
        + " cannot be sent: "
        + (shown == null ? "it holds" : "as filled in (" + shown + ") it holds")
        + " a character a header cannot carry (only printable ASCII, no line breaks). Nothing was"
        + " sent.";
  }

  private static boolean isSecretPath(String path) {
    try {
      return Path.parse(path).isSecret();
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  static Prepared prepare(Message in, Config config, NodeHost<Config> host, boolean streamed)
      throws NodeError {
    String method = methodOf(in, config);
    HttpRequest.Builder builder;
    String body;
    String renderedUrl;
    String shownUrl;
    String urlGiven = null;
    boolean credentials = false;
    boolean hasType;
    String urlTemplate = config.url() == null ? "" : config.url();
    List<String> templates = new ArrayList<>(List.of(urlTemplate));
    if (!streamed && config.body() != null) templates.add(config.body());
    if (config.headers() != null) templates.addAll(config.headers().values());
    ShownSecrets shown =
        ShownSecrets.of(
            in,
            templates,
            java.util.Arrays.asList(config.pathFrom(), config.queryFrom(), config.headersFrom()));
    try {
      renderedUrl = Path.renderUrl(urlTemplate, in).strip();
      shownUrl = shown.any() ? Path.renderUrlShown(urlTemplate, in).strip() : renderedUrl;
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad URL: " + shown.words(e.getMessage()), e);
    }
    try {
      renderedUrl = FromMessage.url(renderedUrl, in, config.pathFrom(), config.queryFrom());
      shownUrl =
          shown.any()
              ? shown.words(FromMessage.url(shownUrl, in, config.pathFrom(), config.queryFrom()))
              : renderedUrl;
    } catch (NodeError e) {
      throw new NodeError(shown.words(e.getMessage()), shown.cause(e));
    }
    // a name and password are never shown, whatever the client makes of the address (two raw '@'
    // leave it no user info and no host)
    urlGiven = renderedUrl;
    shownUrl = UserInfo.without(shownUrl, USER_INFO_SHOWN + "@");
    credentials = !UserInfo.without(urlGiven, "").equals(urlGiven);
    try {
      URI uri;
      try {
        uri = URI.create(renderedUrl);
      } catch (IllegalArgumentException e) {
        // the library's words quote the address: said again with the address as shown
        throw new IllegalArgumentException(
            shown.words(Why.of(e).replace(renderedUrl, shownUrl)), credentials ? null : shown.cause(e));
      }
      if (uri.getScheme() == null || !uri.getScheme().matches("(?i)https?")) {
        throw new NodeError("The URL must start with http:// or https://: " + shownUrl);
      }
      // user info (https://me:pw@host) is sent as Basic authentication, never in the address: the
      // HTTP client would drop it, and every word, log line and report shows the URL without it
      String basic = null;
      if (uri.getRawUserInfo() != null) {
        basic = basic(uri.getRawUserInfo());
        renderedUrl = UserInfo.without(renderedUrl, "");
        uri = URI.create(renderedUrl);
      }
      builder = HttpRequest.newBuilder(uri);
      if (uri.getScheme().equalsIgnoreCase("http")) {
        // Plain http:// speaks HTTP/1.1: the client's HTTP/2 would offer an upgrade (h2c) with the
        // first request, and servers that close the connection on an upgrade nobody takes (Node.js
        // ones listening for WebSockets, such as Node-RED) would answer nothing. Set per request,
        // whatever client the server gives; https:// agrees on its version in the TLS handshake.
        builder.version(HttpClient.Version.HTTP_1_1);
      }
      body = streamed || config.body() == null ? "" : Path.render(config.body(), in);
      // by lower-case name, so what is set here replaces what the message brought
      Map<String, List<String>> sent = FromMessage.headers(in, config.headersFrom());
      Map<String, String> names = new java.util.HashMap<>();
      if (config.headers() != null) {
        for (Map.Entry<String, String> h : config.headers().entrySet()) {
          String lower = h.getKey().toLowerCase(java.util.Locale.ROOT);
          names.put(lower, h.getKey());
          String value = HeaderValues.render(h.getValue(), in);
          if (Paths.namesSecret(h.getValue())) refuseUnsendable(h.getKey(), h.getValue(), value, in);
          sent.put(lower, new ArrayList<>(List.of(value)));
        }
      }
      hasType = sent.containsKey("content-type");
      if (!body.isEmpty() && !hasType) {
        String t = body.strip();
        if (t.startsWith("{") || t.startsWith("[")) {
          sent.put("content-type", new ArrayList<>(List.of("application/json")));
          names.put("content-type", "Content-Type");
        }
      }
      if (config.bearerSecret() != null && !config.bearerSecret().isBlank()) {
        String token = host.secret(config.bearerSecret());
        if (token == null) {
          throw new NodeError("Secret not found: " + config.bearerSecret());
        }
        sent.put("authorization", new ArrayList<>(List.of("Bearer " + token)));
        names.put("authorization", "Authorization");
      }
      // an Authorization of its own (a header, from the message, the bearer secret) wins
      if (basic != null && !sent.containsKey("authorization")) {
        sent.put("authorization", new ArrayList<>(List.of(basic)));
        names.put("authorization", "Authorization");
      }
      for (Map.Entry<String, List<String>> h : sent.entrySet()) {
        String name = names.getOrDefault(h.getKey(), h.getKey());
        for (String v : h.getValue()) {
          // whatever filled it: the client would send it changed ('?') or refuse it quoting it
          if (!sendable(v)) throw new NodeError(unsendable(name, null));
          builder.header(name, v);
        }
      }
    } catch (IllegalArgumentException e) {
      throw new NodeError(
          "Invalid request: "
              + shown.words(String.valueOf(e.getMessage()).replace(urlGiven, shownUrl).replace(renderedUrl, shownUrl)),
          credentials ? null : shown.cause(e));
    }
    return new Prepared(method, renderedUrl, shownUrl, shown, builder, body, hasType);
  }

  /**
   * The message with the whole answer (status, headers, body) at the result path. A JSON body is
   * parsed into a value with its memory reserved first ({@link Json#parseNeed}); the lease is
   * left open for the engine to give back once the message is sent. With no room, or nested too
   * deeply to read, the answer is kept as text and {@code why} says which: the request has been
   * carried out, so its answer is never dropped.
   */
  Message result(
      Message in,
      HttpResponse<?> response,
      String responseBody,
      Config config,
      NodeHost<Config> host,
      String method,
      boolean over,
      boolean mayWait,
      AsText[] why)
      throws NodeError {
    ObjectNode result = JSON.createObjectNode();
    result.put("status", response.statusCode());
    ObjectNode headers = result.putObject("headers");
    response.headers().map().forEach((k, v) -> NetworkNodes.putHeader(headers, k.toLowerCase(), v));
    String type = response.headers().firstValue("content-type").orElse("").toLowerCase();
    JsonNode parsed = null;
    boolean asValue =
        jsonAsValue(config) && type.contains("json") && !responseBody.isEmpty() && !over;
    MemoryLease lease = null;
    if (asValue) {
      // counted from the answer's text; the request has been carried out, so with no room the
      // answer is kept as text (by the error output), never refused
      lease = reserveValue(host, valueNeed(responseBody, mayWait), mayWait);
      if (lease == null) {
        asValue = false;
        why[0] = mayWait ? AsText.NO_ROOM : AsText.NO_ROOM_AT_ONCE;
      }
    }
    if (asValue) {
      try {
        parsed = JsonNumbers.logged(keptLog, host.log(), host::now, () -> JSON.readTree(responseBody));
      } catch (RuntimeException e) {
        lease.close(); // kept as text: nothing large was built
        if (Json.isTooDeep(e)) {
          why[0] = AsText.TOO_DEEP;
        }
        parsed = null;
      }
    }
    if (parsed != null) {
      result.set("body", parsed);
    } else {
      result.put("body", responseBody);
    }

    String resultPath =
        config.resultPath() == null || config.resultPath().isBlank()
            ? "payload"
            : config.resultPath();
    Message out;
    try {
      out = Path.parse(resultPath).write(in, result);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the answer: " + Why.of(e), e);
    }
    return out;
  }

  /**
   * What is asked for an answer read as a value. A call that cannot wait for room (a streamed
   * body's) does not count the parser's own share ({@link Json#parseTransient}): refused at once,
   * it would turn to text an answer that fits without it. That share is bounded by the answer's cap.
   */
  private static long valueNeed(String text, boolean mayWait) {
    return mayWait ? Json.parseNeed(text) : Json.treeEstimate(text);
  }

  /**
   * The value's memory, counted from the answer's text; null when there is no room. With {@code
   * mayWait}, waiting for room as other large nodes do: only where nothing is held meanwhile (a
   * message's call holds no lease: the answer's bytes are read by Java's own client, which the
   * server does not count, and the message itself is the inbox's). Without it, at once.
   */
  private static MemoryLease reserveValue(NodeHost<Config> host, long needs, boolean mayWait) {
    try {
      return mayWait ? WorkWait.reserve(host.memory(), needs, "") : host.memory().reserve(needs);
    } catch (Overloaded e) {
      return null;
    }
  }

  /**
   * Why a JSON answer is kept as text at body, by the error output, once the request has been
   * carried out: no room for the value now, or nested deeper than any value may be.
   */
  enum AsText {
    NO_ROOM,
    /** No room for a call that cannot wait for it. */
    NO_ROOM_AT_ONCE,
    TOO_DEEP;

    String words(HttpResponse<?> response, String text, long bytes, String method) {
      return this == TOO_DEEP
          ? tooDeepWords(response, bytes, method)
          : noRoomWords(response, valueNeed(text, this == NO_ROOM), bytes, method);
    }
  }

  /** The words for a JSON answer nested too deeply to read as a value, after it was sent. */
  static String tooDeepWords(HttpResponse<?> response, long bytes, String method) {
    return "The server answered "
        + response.statusCode()
        + " with "
        + mb(bytes)
        + " of JSON "
        + Json.TOO_DEEP_TEXT
        + ", too deeply to read as a value, so it is kept as text at body. The "
        + method
        + " request was carried out.";
  }

  /** The words for a JSON answer kept as text for want of working memory, after it was sent. */
  static String noRoomWords(HttpResponse<?> response, long needs, long bytes, String method) {
    return "The server answered "
        + response.statusCode()
        + " with "
        + mb(bytes)
        + " of JSON, which as a value needs "
        + Sizes.words(needs)
        + " of working memory the server has no room for now, so it is kept as text at body. The "
        + method
        + " request was carried out.";
  }

  /**
   * A stream reaching the stream input 'body': the request made from its origin, with the stream
   * as its body (see {@link HttpRequestStreamBody}).
   */
  @Override
  public void onStream(StreamIn in, StreamOuts outs, StreamHost<Config> host) throws Exception {
    HttpRequestStreamBody.send(this, in, outs, host);
  }

  /** The message with the answer's status and headers at the result path (no body). */
  static Message withHead(Message in, HttpResponse<?> response, Config config) throws NodeError {
    String resultPath =
        config.resultPath() == null || config.resultPath().isBlank() ? "payload" : config.resultPath();
    try {
      return Path.parse(resultPath).write(in, head(response));
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the answer: " + e.getMessage(), e);
    }
  }

  /**
   * Sends a request whose answer is streamed: the time limit covers its start (status and
   * headers), not the body, which flows as long as bytes come (the stream's idle time ends a stall).
   * The body is read as an {@link AnswerBody}: should the connection end part-way, what had arrived
   * is passed on before the failure.
   */
  static HttpResponse<java.io.InputStream> start(Pool pool, HttpRequest request, int seconds)
      throws IOException, InterruptedException {
    var call = pool.client.sendAsync(request, AnswerBody.HANDLER);
    try {
      return call.get(seconds, java.util.concurrent.TimeUnit.SECONDS);
    } catch (java.util.concurrent.TimeoutException e) {
      call.cancel(true);
      throw new java.net.http.HttpTimeoutException("no answer started within the time limit");
    } catch (InterruptedException e) {
      call.cancel(true);
      throw e;
    } catch (java.util.concurrent.ExecutionException e) {
      if (e.getCause() instanceof IOException io) throw io;
      throw new IOException(e.getCause() == null ? e.getMessage() : e.getCause().getMessage(), e.getCause());
    }
  }

  /** Closes a body after the time limit unless interrupted first (the read is then done). */
  static Thread closeAfter(java.io.InputStream body, int seconds) {
    return Thread.ofVirtual()
        .start(
            () -> {
              try {
                Thread.sleep(Duration.ofSeconds(seconds));
                closeQuietly(body);
              } catch (InterruptedException e) {
                // read in time
              }
            });
  }

  /** The answer's status and headers, as they are written at the result path. */
  private static ObjectNode head(HttpResponse<?> response) {
    ObjectNode result = JSON.createObjectNode();
    result.put("status", response.statusCode());
    ObjectNode headers = result.putObject("headers");
    response.headers().map().forEach((k, v) -> NetworkNodes.putHeader(headers, k.toLowerCase(), v));
    return result;
  }

  /**
   * The answer's body on the stream output, read by the writer once the result is accepted. Should
   * the writer never run (no room for another stream, an output connected to nothing, simulating),
   * the body is closed after the time limit, so the connection is not held.
   */
  private static Outputs stream(
      Message in,
      Config config,
      Prepared prepared,
      HttpResponse<java.io.InputStream> response,
      Pool pool,
      int seconds,
      NodeHost<Config> host,
      boolean claimed,
      boolean[] handed)
      throws NodeError {
    String resultPath =
        config.resultPath() == null || config.resultPath().isBlank() ? "payload" : config.resultPath();
    Message origin;
    try {
      origin = Path.parse(resultPath).write(in, head(response));
    } catch (IllegalArgumentException e) {
      closeQuietly(response.body());
      release(pool);
      throw new NodeError("Cannot write the answer: " + Why.of(e), e);
    }
    long length = response.headers().firstValueAsLong("content-length").orElse(-1);
    String type = response.headers().firstValue("content-type").orElse(null);
    String url = prepared.shownUrl(); // for words: secrets as ‹secret name›
    String name = prepared.streamName();
    if (host.simulating()) {
      // simulating opens no stream: the start of the body is shown, and the rest is not read
      byte[] head;
      try (java.io.InputStream body = response.body()) {
        // what has come so far, at most the preview: a slow body does not hold up simulating
        byte[] b = new byte[NetworkNodes.PREVIEW_BYTES];
        int n = body.read(b);
        head = n <= 0 ? new byte[0] : java.util.Arrays.copyOf(b, n);
      } catch (IOException e) {
        head = new byte[0];
      } finally {
        release(pool);
      }
      var preview = NetworkNodes.preview(head, java.nio.charset.StandardCharsets.UTF_8);
      host.log()
          .info(
              "Simulated: the answer to "
                  + url
                  + " came with status "
                  + response.statusCode()
                  + (length >= 0 ? ", " + Sizes.words(length) : "")
                  + (type == null ? "" : ", " + type)
                  + "; its body would go on 'stream'; it starts, as "
                  + preview.as()
                  + ": "
                  + preview.start());
      return Outputs.none()
          .andStream("stream", origin, new com.modcron.node.StreamInfo(name, type, length < -1 ? -1 : length), out -> {});
    }
    String nodeId = host.node().id();
    java.util.concurrent.atomic.AtomicBoolean counted =
        new java.util.concurrent.atomic.AtomicBoolean(true);
    Runnable done =
        () -> {
          if (counted.compareAndSet(true, false)) closed(nodeId);
        };
    if (!claimed) opened(nodeId); // a claimed call holds its slot already
    handed[0] = true; // from here the stream (or its give-up) gives the slot back
    java.util.concurrent.atomic.AtomicBoolean taken = new java.util.concurrent.atomic.AtomicBoolean();
    Thread giveUp =
        Thread.ofVirtual()
            .start(() -> {
              try {
                Thread.sleep(Duration.ofSeconds(seconds));
              } catch (InterruptedException e) {
                // given up below all the same
              }
              if (taken.compareAndSet(
                  false, true)) { // the writer never ran: no room, nothing connected
                closeQuietly(response.body());
                release(pool);
                done.run();
              }
            });
    host.log()
        .debug(
            "The answer to "
                + url
                + " came with status "
                + response.statusCode()
                + (length >= 0 ? ", " + Sizes.words(length) : "")
                + (type == null ? "" : ", " + type)
                + "; its body goes on 'stream' as it arrives.");
    ObjectNode answer = head(response);
    return Outputs.none()
        .andStream(
            "stream",
            origin,
            new com.modcron.node.StreamInfo(name, type, length < -1 ? -1 : length),
            new com.modcron.node.ResultWriter() {
              /** Set when this writer's own read or length check failed: the node's word. */
              private volatile String broke;

              private volatile long bytes;
              private volatile long nanos;

              @Override
              public Outputs write(java.io.OutputStream out, com.modcron.node.WriterContext ctx)
                  throws Exception {
                if (!taken.compareAndSet(false, true))
                  throw new NodeError(
                      "The answer's body was given up: the stream did not start within the time"
                          + " limit of "
                          + Sizes.seconds(seconds)
                          + ".");
                giveUp.interrupt();
                long n = 0;
                long started = System.nanoTime();
                try (java.io.InputStream body = response.body()) {
                  byte[] b = new byte[64 * 1024];
                  while (true) {
                    int r;
                    try {
                      r = body.read(b);
                    } catch (IOException e) {
                      bytes = n;
                      nanos = System.nanoTime() - started;
                      broke = brokeOff(n, nanos, e);
                      throw new NodeError(broke, e);
                    }
                    if (r < 0) break;
                    out.write(b, 0, r); // waits while the readers are behind
                    n += r;
                  }
                } finally {
                  release(pool);
                  done.run();
                }
                if (length >= 0 && n != length) {
                  bytes = n;
                  nanos = System.nanoTime() - started;
                  broke =
                      "The answer ended after "
                          + Sizes.words(n)
                          + " of the "
                          + Sizes.words(length)
                          + " it said it had.";
                  throw new NodeError(broke);
                }
                return Outputs.none();
              }

              /**
               * The stream was not opened (no room for another, nothing connected, the node or a
               * reader stopping): the answer and the slot are let go at once, not after the time
               * limit, so a node that waits for or ignores new messages while a stream is open does
               * not keep doing so for a stream that never ran.
               */
              @Override
              public Outputs refused(String why, com.modcron.node.WriterContext ctx) {
                if (taken.compareAndSet(false, true)) {
                  giveUp.interrupt();
                  closeQuietly(response.body());
                  release(pool);
                  done.run();
                }
                return Outputs.none();
              }

              /**
               * The answer broke off: the error leaves from the message that asked, unchanged, with
               * the answer's head, the bytes and the seconds in its details, in place of the
               * engine's copy from the stream's origin. A failure elsewhere in the stream is that
               * node's: nothing more from here.
               */
              @Override
              public Outputs failed(String why, com.modcron.node.WriterContext ctx) {
                String words = broke;
                if (words == null) return Outputs.none();
                ObjectNode details = JSON.createObjectNode();
                details.set("answer", answer);
                details.put("bytes", bytes);
                details.put("seconds", Math.round(nanos / 1e8) / 10.0);
                return Outputs.error(in, words, details);
              }
            });
  }

  /**
   * Why an answer's body ended before its end, in words. The JDK says only "closed" (or "EOF
   * reached") when the connection ends without the answer's end (no last chunk, fewer bytes than
   * its length): that is the far end, or something between it and this server, closing it, not
   * this server's own limits (which end a stream as "stopped" in its ended message).
   */
  static String brokeOff(long bytes, long nanos, IOException e) {
    String why = Why.of(e);
    String after =
        "The answer broke off after "
            + Sizes.words(bytes)
            + " and "
            + seconds(nanos)
            + ": ";
    String low = why == null ? "" : why.toLowerCase(java.util.Locale.ROOT);
    if (low.equals("closed") || low.contains("eof") || low.contains("connection reset"))
      return after
          + "the far end (or something between it and this server, such as a proxy) closed the"
          + " connection before the answer ended ("
          + why
          + ")";
    return after + why;
  }

  private static String seconds(long nanos) {
    double s = nanos / 1e9;
    return s < 10 ? String.format(java.util.Locale.ROOT, "%.1f s", s) : Math.round(s) + " s";
  }

  static void closeQuietly(java.io.InputStream s) {
    try {
      s.close();
    } catch (IOException e) {
      // nothing to do
    }
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String url = config.url() == null ? "" : config.url().strip();
    if (url.isEmpty()) {
      problems.add(Problem.error("url", "A URL is required."));
    } else if (!url.matches("(?i)https?://.*") && !url.startsWith("{{")) {
      problems.add(Problem.error("url", "The URL must start with http:// or https://."));
    }
    Path.checkUrlTemplate(config.url()).forEach(t -> problems.add(Problem.error("url", t)));
    Paths.checkTemplate("body", config.body(), problems);
    if (config.headers() != null) {
      config.headers().values().forEach(v -> Paths.checkTemplate("headers", v, problems));
    }
    if (config.method() != null
        && !METHODS.contains(config.method())
        && !FROM_MESSAGE.equals(config.method())) {
      problems.add(Problem.error("method", "Unknown method: " + config.method()));
    }
    for (var f :
        List.of(
            Map.entry("methodFrom", config.methodFrom() == null ? "" : config.methodFrom()),
            Map.entry("pathFrom", config.pathFrom() == null ? "" : config.pathFrom()),
            Map.entry("queryFrom", config.queryFrom() == null ? "" : config.queryFrom()),
            Map.entry("headersFrom", config.headersFrom() == null ? "" : config.headersFrom()))) {
      if (!f.getValue().isBlank() && !Path.isValid(f.getValue().strip())) {
        problems.add(Problem.error(f.getKey(), "Not a valid path."));
      }
    }
    if (config.whileOpen() != null
        && !List.of(OPENS_ANOTHER, WAITS, IS_IGNORED).contains(config.whileOpen())) {
      problems.add(Problem.error("whileOpen", "Choose opens another, waits or is ignored."));
    }
    if (WAITS.equals(config.whileOpen())
        && "stream".equals(config.answerAs())
        && draft != null
        && draft.workers() > 1) {
      problems.add(
          Problem.error(
              "whileOpen",
              "With 'waits', Workers must be 1: a message waits by being handed back, which a node"
                  + " does on one worker only. Set Workers to 1, or choose 'is ignored'."));
    }
    if (config.answerAs() != null && !List.of("message", "stream").contains(config.answerAs())) {
      problems.add(Problem.error("answerAs", "Choose message or stream."));
    }
    if (config.largestJsonMb() != null
        && (config.largestJsonMb() < 0.1 || config.largestJsonMb() > LARGEST_JSON_MAX_MB)) {
      problems.add(Problem.error("largestJsonMb", "Largest JSON answer is 0.1 to 10 MB."));
    }
    if (config.timeoutSeconds() != null && config.timeoutSeconds() < 1) {
      problems.add(Problem.error("timeoutSeconds", "The answer time limit is at least 1 second."));
    }
    if (config.bearerSecret() != null
        && !config.bearerSecret().isBlank()
        && !draft.secretExists(config.bearerSecret())) {
      problems.add(
          Problem.warning("bearerSecret", "No secret named " + config.bearerSecret() + "."));
    }
    if (config.resultPath() != null && !config.resultPath().isBlank()) {
      if (!Path.isValid(config.resultPath())) {
        problems.add(Problem.error("resultPath", "Not a valid path."));
      } else if (!Path.parse(config.resultPath()).root().equals("payload")) {
        problems.add(Problem.error("resultPath", "The answer can only be written under payload."));
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.callsOut());
  }
}
