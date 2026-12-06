// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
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
    category = "output",
    icon = "world-upload",
    description =
        "Calls an outside HTTP API and puts the answer into the message. Header values and body"
            + " may use {{path}} to take values from the message. The URL may too, and its values"
            + " are URL-encoded: in the path and query, {{path}} is inserted as one encoded piece"
            + " (a space becomes %20, and / ? & = # are encoded), {{{path}}} inserts the value raw,"
            + " a URL that is only {{path}} is inserted as it is, and {{path}} in the host or port"
            + " is an error (use {{{path}}}). The answer is written to the"
            + " result path (the payload by default) as status, headers and body; the body is"
            + " parsed as JSON when it is JSON. A reply with a status outside 200 to 299 goes to"
            + " the error output with the answer attached, unless 'Treat other statuses as normal'"
            + " is on. An answer over 10 MB is an error. Network failures, a bad URL, a missing"
            + " secret and the time limit also go to the error output. Certificates of https"
            + " servers are checked; the option 'Turn off TLS certificate checks' is unsafe and"
            + " only for test servers. The call really happens even in a preview, so this node is"
            + " not safe to simulate.")
public class HttpRequestNode implements ProcessNode<HttpRequestNode.Config> {

  public record Config(
      @Field(
              label = "Method",
              kind = FieldKind.SELECT,
              options = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"},
              defaultValue = "\"GET\"",
              help = "The HTTP method.")
          String method,
      @Field(
              label = "URL",
              kind = FieldKind.TEXT,
              required = true,
              templates = true,
              help =
                  "The full address, http or https. May use {{path}}: its value is URL-encoded in"
                      + " the path and query (a space becomes %20), and a field that is only"
                      + " {{path}} is inserted as it is. {{{path}}} inserts the value raw, for a"
                      + " host, a base URL or a piece that is already encoded. {{path}} in the host"
                      + " or port is refused: use {{{path}}}.")
          String url,
      @Field(
              label = "Headers",
              kind = FieldKind.KEY_VALUE,
              templates = true,
              help = "Request headers. Values may use {{path}}.")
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
              label = "Time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help = "The whole call, including reading the answer.")
          Integer timeoutSeconds,
      @Field(
              label = "Treat other statuses as normal",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Off: a status outside 200 to 299 goes to the error output. On: every status"
                      + " leaves by 'out' and the flow looks at the status itself.")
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
              label = "Turn off TLS certificate checks",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "UNSAFE. On: an https server's certificate is not checked at all (not its"
                      + " issuer, its dates or its host name), so anyone on the network path can"
                      + " read and change the call. Use it only for a test server with a"
                      + " self-signed certificate. Off (the default): the certificate must be"
                      + " valid.")
          Boolean skipTlsChecks) {}

  /** The largest answer body read, so one call cannot exhaust memory. */
  static final int MAX_BODY_BYTES = 10 * 1024 * 1024;

  /**
   * Added to the error of a request that is not safe to repeat when the server may have received
   * it. This node never repeats a request by itself.
   */
  static final String MAY_HAVE_HAPPENED =
      ". The request may or may not have been carried out (not repeated, as it is not safe to"
          + " repeat).";

  static boolean safeToRepeat(String method) {
    return !method.equals("POST") && !method.equals("PATCH");
  }

  private static final JsonMapper JSON = Json.MAPPER;

  /**
   * The shared clients live while a node that uses them is started (and for the length of one call
   * of a node that is not started), then they are shut down and dropped, so a replaced plugin's
   * class loader is not kept alive by a client thread.
   */
  private static final Shared<HttpClient> CLIENTS =
      new Shared<>(
          () ->
              VirtualHttp.build(
                  HttpClient.newBuilder()
                      .followRedirects(HttpClient.Redirect.NORMAL)
                      .connectTimeout(Duration.ofSeconds(10))),
          HttpClient::shutdownNow);

  /** A client that accepts any certificate and host name. Only used when the node asks for it. */
  private static final Shared<HttpClient> INSECURE =
      new Shared<>(HttpRequestNode::newInsecureClient, HttpClient::shutdownNow);

  private final Shared.Hold<HttpClient> plainHold = new Shared.Hold<>(CLIENTS);
  private final Shared.Hold<HttpClient> insecureHold = new Shared.Hold<>(INSECURE);

  private static HttpClient newInsecureClient() {
    try {
      javax.net.ssl.SSLContext ctx = javax.net.ssl.SSLContext.getInstance("TLS");
      ctx.init(null, new javax.net.ssl.TrustManager[] {new TrustEverything()}, null);
      return VirtualHttp.build(
          HttpClient.newBuilder()
              .followRedirects(HttpClient.Redirect.NORMAL)
              .connectTimeout(Duration.ofSeconds(10))
              .sslContext(ctx));
    } catch (java.security.GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public void start(NodeHost<Config> host) {
    if (Boolean.TRUE.equals(host.config().skipTlsChecks())) {
      insecureHold.take();
    } else {
      plainHold.take();
    }
  }

  @Override
  public void stop(NodeHost<Config> host) {
    plainHold.drop();
    insecureHold.drop();
  }

  /**
   * Accepts every certificate. Being an extended trust manager also stops the JDK from checking the
   * host name.
   */
  private static final class TrustEverything extends javax.net.ssl.X509ExtendedTrustManager {
    public void checkClientTrusted(java.security.cert.X509Certificate[] c, String a) {}

    public void checkServerTrusted(java.security.cert.X509Certificate[] c, String a) {}

    public void checkClientTrusted(
        java.security.cert.X509Certificate[] c, String a, java.net.Socket s) {}

    public void checkServerTrusted(
        java.security.cert.X509Certificate[] c, String a, java.net.Socket s) {}

    public void checkClientTrusted(
        java.security.cert.X509Certificate[] c, String a, javax.net.ssl.SSLEngine e) {}

    public void checkServerTrusted(
        java.security.cert.X509Certificate[] c, String a, javax.net.ssl.SSLEngine e) {}

    public java.security.cert.X509Certificate[] getAcceptedIssuers() {
      return new java.security.cert.X509Certificate[0];
    }
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config config = host.config();
    String method = config.method() == null ? "GET" : config.method().toUpperCase();
    HttpRequest.Builder builder;
    String body;
    String renderedUrl;
    try {
      renderedUrl = Path.renderUrl(config.url() == null ? "" : config.url(), in).strip();
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad URL: " + e.getMessage(), e);
    }
    try {
      URI uri = URI.create(renderedUrl);
      if (uri.getScheme() == null || !uri.getScheme().matches("(?i)https?")) {
        throw new NodeError("The URL must start with http:// or https://: " + uri);
      }
      builder = HttpRequest.newBuilder(uri);
      body = config.body() == null ? "" : Path.render(config.body(), in);
      boolean hasType = false;
      if (config.headers() != null) {
        for (Map.Entry<String, String> h : config.headers().entrySet()) {
          builder.header(h.getKey(), Path.render(h.getValue(), in));
          hasType |= h.getKey().equalsIgnoreCase("content-type");
        }
      }
      if (!body.isEmpty() && !hasType) {
        String t = body.strip();
        if (t.startsWith("{") || t.startsWith("[")) {
          builder.header("Content-Type", "application/json");
        }
      }
      if (config.bearerSecret() != null && !config.bearerSecret().isBlank()) {
        String token = host.secret(config.bearerSecret());
        if (token == null) {
          throw new NodeError("Secret not found: " + config.bearerSecret());
        }
        builder.header("Authorization", "Bearer " + token);
      }
    } catch (IllegalArgumentException e) {
      throw new NodeError("Invalid request: " + e.getMessage(), e);
    }
    int seconds = config.timeoutSeconds() == null ? 30 : Math.max(1, config.timeoutSeconds());
    builder.timeout(Duration.ofSeconds(seconds));
    builder.method(
        method,
        body.isEmpty() || method.equals("GET") || method.equals("HEAD")
            ? HttpRequest.BodyPublishers.noBody()
            : HttpRequest.BodyPublishers.ofString(body));

    HttpResponse<java.io.InputStream> response;
    String responseBody;
    Shared<HttpClient> shared = Boolean.TRUE.equals(config.skipTlsChecks()) ? INSECURE : CLIENTS;
    HttpClient client = shared.acquire();
    try {
      response = client.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream());
      try (java.io.InputStream in2 = response.body()) {
        byte[] bytes = in2.readNBytes(MAX_BODY_BYTES + 1);
        if (bytes.length > MAX_BODY_BYTES) {
          throw new NodeError(
              "The answer is larger than the limit of " + MAX_BODY_BYTES / (1024 * 1024) + " MB");
        }
        responseBody = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
      }
    } catch (java.net.http.HttpTimeoutException e) {
      throw new NodeError(
          "The call took longer than "
              + seconds
              + " seconds"
              + (safeToRepeat(method) ? "" : MAY_HAVE_HAPPENED),
          e);
    } catch (IOException e) {
      boolean notArrived = e instanceof java.net.ConnectException;
      throw new NodeError(
          "The call failed: "
              + e.getMessage()
              + (safeToRepeat(method) || notArrived ? "" : MAY_HAVE_HAPPENED),
          e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new NodeError("The call was interrupted", e);
    } finally {
      shared.release();
    }

    ObjectNode result = JSON.createObjectNode();
    result.put("status", response.statusCode());
    ObjectNode headers = result.putObject("headers");
    response.headers().map().forEach((k, v) -> headers.put(k.toLowerCase(), String.join(", ", v)));
    String type = response.headers().firstValue("content-type").orElse("").toLowerCase();
    JsonNode parsed = null;
    if (type.contains("json") && !responseBody.isEmpty()) {
      try {
        parsed = JSON.readTree(responseBody);
      } catch (RuntimeException e) {
        if (Json.isTooDeep(e)) {
          throw new NodeError("The answer is " + Json.TOO_DEEP_TEXT, e);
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
      throw new NodeError("Cannot write the answer: " + e.getMessage(), e);
    }
    boolean ok = response.statusCode() >= 200 && response.statusCode() < 300;
    if (!ok && !Boolean.TRUE.equals(config.anyStatusIsNormal())) {
      return Outputs.error(out, "The server answered " + response.statusCode());
    }
    return Outputs.to("out", out);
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
        && !List.of("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD").contains(config.method())) {
      problems.add(Problem.error("method", "Unknown method: " + config.method()));
    }
    if (config.timeoutSeconds() != null && config.timeoutSeconds() < 1) {
      problems.add(Problem.error("timeoutSeconds", "The time limit is at least 1 second."));
    }
    if (config.bearerSecret() != null
        && !config.bearerSecret().isBlank()
        && !draft.secretExists(config.bearerSecret())) {
      problems.add(
          Problem.warning("bearerSecret", "No secret named " + config.bearerSecret() + "."));
    }
    if (Boolean.TRUE.equals(config.skipTlsChecks())) {
      problems.add(
          Problem.warning(
              "skipTlsChecks", "TLS certificate checks are off: this call is not safe."));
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
}
