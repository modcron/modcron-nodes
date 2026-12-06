// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.HttpReply;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "http-response",
    name = "HTTP Response",
    category = "output",
    icon = "corner-up-left",
    description =
        "Answers the HTTP request that this message came from, using the status, headers and body"
            + " set here. Header values and body may use {{path}} to take values from the message;"
            + " the status can come from the message through Status path. The message carries on to"
            + " the 'out' output. Leaves by the error output if the message did not come from an"
            + " HTTP In node that waits for the flow, or if the request was already answered or has"
            + " timed out. If a status path is set, the status is read from the message instead; a"
            + " status that is missing or is not a whole number from 200 to 599 also leaves by the"
            + " error output, and the request is not answered. A 1xx status is never a final"
            + " answer, so it is refused.")
public class HttpResponse implements ProcessNode<HttpResponse.Config> {

  /** The body used when none is configured: the whole payload. */
  static final String DEFAULT_BODY = "{{payload}}";

  public record Config(
      @Field(
              label = "Status",
              kind = FieldKind.NUMBER,
              defaultValue = "200",
              help = "The HTTP status code, 200 to 599.")
          Integer status,
      @Field(
              label = "Headers",
              kind = FieldKind.KEY_VALUE,
              templates = true,
              help = "Reply headers. Values may use {{path}}.")
          Map<String, String> headers,
      @Field(
              label = "Body",
              kind = FieldKind.MULTILINE,
              defaultValue = "\"{{payload}}\"",
              templates = true,
              help =
                  "The reply body. May use {{path}}. If left out, the whole payload is sent as"
                      + " JSON. A Content-Type header is added if you do not set one: JSON when the"
                      + " body looks like JSON, otherwise plain text.")
          String body,
      @Field(
              label = "Status path",
              kind = FieldKind.PATH,
              help =
                  "Optional. A path to the status in the message, such as payload.status. When set,"
                      + " its value (a whole number from 200 to 599, or text holding one) is used"
                      + " instead of Status. Anything else goes to the error output.")
          String statusPath) {

    /** A config with no status path: the status is the fixed Status. */
    public Config(Integer status, Map<String, String> headers, String body) {
      this(status, headers, body, null);
    }
  }

  /**
   * The lowest status of a final answer. A 1xx status is informational: sent as the only answer
   * (a bare "HTTP/1.1 101", say) it can let a request smuggle past a proxy.
   */
  static final int MIN_STATUS = 200;

  static final int MAX_STATUS = 599;

  static boolean isFinalStatus(int status) {
    return status >= MIN_STATUS && status <= MAX_STATUS;
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config config = host.config();
    int status =
        config.statusPath() == null || config.statusPath().isBlank()
            ? (config.status() == null ? 200 : config.status())
            : statusFromMessage(config.statusPath(), in);
    if (!isFinalStatus(status)) {
      // A configured status is refused by validate; this guards a configuration that skipped it.
      throw new NodeError("The status " + status + " is not a number from 200 to 599");
    }
    String template = config.body() == null ? DEFAULT_BODY : config.body();
    String body;
    Map<String, String> headers = new LinkedHashMap<>();
    try {
      body = Path.render(template, in);
      if (config.headers() != null) {
        config.headers().forEach((k, v) -> headers.put(k, Path.render(v, in)));
      }
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage(), e);
    }
    boolean hasType = headers.keySet().stream().anyMatch(k -> k.equalsIgnoreCase("content-type"));
    if (!hasType && !body.isEmpty()) {
      String t = body.strip();
      boolean json = t.startsWith("{") || t.startsWith("[");
      headers.put("Content-Type", json ? "application/json" : "text/plain; charset=utf-8");
    }
    host.reply(in, new HttpReply(status, headers, body.getBytes(StandardCharsets.UTF_8)));
    return Outputs.to("out", in);
  }

  /** The status found at the path in the message; an error if it is not a whole number 200-599. */
  private static int statusFromMessage(String statusPath, Message in) throws NodeError {
    Path path = Path.parse(statusPath);
    JsonNode value = path.read(in);
    Integer status = null;
    if (value != null && value.isIntegralNumber() && value.canConvertToInt()) {
      status = value.intValue();
    } else if (value != null && value.isString()) {
      try {
        status = Integer.parseInt(value.asString().strip());
      } catch (NumberFormatException e) {
        // not a number: reported below
      }
    }
    if (status == null || !isFinalStatus(status)) {
      String shown = value == null ? "missing" : value.toString();
      if (shown.length() > 100) {
        shown = shown.substring(0, 100) + "…";
      }
      throw new NodeError(
          "The status at " + path + " is " + shown + ", not a number from 200 to 599");
    }
    return status;
  }

  @Override
  public List<Problem> validate(Config config, com.modcron.node.DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (config.status() != null && !isFinalStatus(config.status())) {
      problems.add(
          Problem.error(
              "status",
              "The status is a number from 200 to 599; "
                  + config.status()
                  + " is not a final answer."));
    }
    if (config.statusPath() != null && !config.statusPath().isBlank()) {
      Paths.checkPath("statusPath", config.statusPath(), problems);
    }
    Paths.checkTemplate("body", config.body(), problems);
    if (config.headers() != null) {
      config.headers().values().forEach(v -> Paths.checkTemplate("headers", v, problems));
    }
    if (!draft.reachableUpstream("http-in")) {
      problems.add(
          Problem.error(null, "No HTTP In node is upstream, so there is no request to answer."));
    }
    return problems;
  }
}
