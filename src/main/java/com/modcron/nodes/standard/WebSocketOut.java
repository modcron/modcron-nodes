// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.PalettePart;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.WebSocketSender;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "websocket-out",
    name = "WebSocket Out",
    category = "web",
    palettePart = PalettePart.OUTPUT,
    icon = "plug-connected",
    simulateSafe = false,
    description =
        """
        Sends a WebSocket message. The body is the value at the body path, or the bytes of a \
        named attachment; the message then passes on by 'out' unchanged.

        ## What it does

        - 'connection' mode answers one connection: the one whose id is at the connection id \
        path (WebSocket In puts it at `payload.connectionId`).
        - 'path' mode sends to every open connection on a path of this namespace (a path a \
        WebSocket In listens on, or a URL one connects to).

        Text goes out as a text frame, any other value as a text frame of JSON, and an \
        attachment as a binary frame.

        ## Limits

        A client that falls too far behind is closed (1013). A send never waits for a client \
        to read: the frame is queued.

        ## Errors

        These go to the error output with the message unchanged:

        - connection mode with no connection id, or a connection that is not open (closed, or \
        in another namespace, or closed because its client did not read what was sent to it);
        - a missing body value or attachment.

        In path mode nobody being connected is not an error, nor is a connection dropped that \
        way; the node log says how many were sent to and dropped.

        ## Good to know

        The frame really goes out even when simulated, so this node is not safe to simulate.""")
public class WebSocketOut implements ProcessNode<WebSocketOut.Config> {

  public record Config(
      @Field(
              label = "Send to",
              kind = FieldKind.SELECT,
              options = {"connection", "path"},
              defaultValue = "\"connection\"",
              help =
                  "connection: the one connection the message came from. path: every connection on"
                      + " a path.")
          String target,
      @Field(
              label = "Connection id path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.connectionId\"",
              showWhen = "target=connection",
              help = "Where the connection id is in the message. WebSocket In writes it there.")
          String connectionIdPath,
      @Field(
              label = "Path",
              kind = FieldKind.TEXT,
              showWhen = "target=path",
              templates = true,
              help =
                  "The path to send to, for example /chat (a path of a WebSocket In in this"
                      + " namespace), or the URL a WebSocket In connects to. May use {{path}}.")
          String path,
      @Field(
              label = "Body path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.payload\"",
              help =
                  "Where the value to send is in the message. WebSocket In puts the frame at"
                      + " payload.payload. Not used when an attachment name is set.")
          String bodyPath,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              help =
                  "Send this attachment as a binary frame instead of a value. Leave empty for"
                      + " none.")
          String attachmentName) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    boolean toPath = "path".equals(c.target());
    boolean binary = c.attachmentName() != null && !c.attachmentName().isBlank();
    byte[] bytes = null;
    String text = null;
    if (binary) {
      Attachment a = in.attachments().get(c.attachmentName());
      if (a == null) {
        throw new NodeError("The message has no attachment named " + c.attachmentName());
      }
      bytes = a.copyBytes();
    } else {
      String path =
          c.bodyPath() == null || c.bodyPath().isBlank() ? "payload.payload" : c.bodyPath();
      JsonNode v;
      try {
        v = Path.parse(path).read(in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Bad body path: " + e.getMessage(), e);
      }
      if ((v == null || v.isNull()) && in.attachments().containsKey("payload")) {
        // A binary frame from WebSocket In has no value, only the attachment payload.
        bytes = in.attachments().get("payload").copyBytes();
        binary = true;
      } else if (v == null || v.isNull()) {
        throw new NodeError("There is no value at " + path);
      } else {
        text = v.isString() ? v.asString() : v.toString();
      }
    }

    if (toPath) {
      String path;
      try {
        path = Path.render(c.path() == null ? "" : c.path(), in).strip();
      } catch (IllegalArgumentException e) {
        throw new NodeError("Bad path: " + e.getMessage(), e);
      }
      if (path.isEmpty()) {
        throw new NodeError("There is no path to send to");
      }
      if (!path.contains("://")) {
        path = HttpIn.normalise(path);
      }
      // Never waits for a client to read: the frame is queued for each connection, and one whose
      // client fell too far behind is dropped (closed 1013) and named in the node log by the
      // engine.
      WebSocketSender.Broadcast sent =
          binary
              ? host.webSockets().broadcast(path, bytes)
              : host.webSockets().broadcast(path, text);
      host.log()
          .debug(
              "Sent to "
                  + sent.queued()
                  + " connection(s) on "
                  + Paths.shown(c.path(), in, path)
                  + (sent.dropped() > 0 ? "; " + sent.dropped() + " dropped" : ""));
    } else {
      String idPath =
          c.connectionIdPath() == null || c.connectionIdPath().isBlank()
              ? "payload.connectionId"
              : c.connectionIdPath();
      JsonNode id;
      try {
        id = Path.parse(idPath).read(in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Bad connection id path: " + e.getMessage(), e);
      }
      if (id == null || !id.isString() || id.asString().isBlank()) {
        throw new NodeError("There is no connection id at " + idPath);
      }
      boolean ok =
          binary
              ? host.webSockets().send(id.asString(), bytes)
              : host.webSockets().send(id.asString(), text);
      if (!ok) {
        throw new NodeError(
            "The connection "
                + id.asString()
                + " is not open (closed, or closed because its client did not read what was"
                + " sent to it)");
      }
    }
    return Outputs.to("out", in);
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String target = c.target() == null ? "connection" : c.target();
    if (!List.of("connection", "path").contains(target)) {
      problems.add(Problem.error("target", "Choose connection or path."));
    } else if (target.equals("path")) {
      if (c.path() == null || c.path().isBlank()) {
        problems.add(Problem.error("path", "A path is required."));
      }
      Paths.checkTemplate("path", c.path(), problems);
    } else if (c.connectionIdPath() != null && !c.connectionIdPath().isBlank()) {
      Paths.checkPath("connectionIdPath", c.connectionIdPath(), problems);
    }
    if (c.bodyPath() != null && !c.bodyPath().isBlank()) {
      Paths.checkPath("bodyPath", c.bodyPath(), problems);
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.callsOut());
  }
}
