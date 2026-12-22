// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Framing;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.SocketHandler;
import com.modcron.node.SocketOptions;
import com.modcron.node.SocketPeer;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "tcp-in",
    name = "TCP In",
    category = "network",
    icon = "plug-connected",
    takesOutsideInput = true,
    outputsNote =
        "'out' for each frame received, plus 'opened' and 'closed' when Report connections is on.",
    description =
        """
        Receives frames over TCP on a socket the server's operator has named, and sends each \
        one into the flow by 'out'. You pick the socket; the operator chose its port, which \
        devices and flows then use, and which namespaces may listen on it. One node at a time \
        listens on a socket.

        ## What it does

        The stream of each connection is cut into frames as Framing says (lines, delimiter, \
        fixed length, length prefix or whatever arrives), and each frame is one message.

        A connection stays open until the sender closes it, has been silent for Idle close (5 \
        minutes by default) or the node stops; when the node stops, is disabled or is replaced \
        (as in a deploy), all its connections close.

        When the flow cannot take more, the node stops reading that connection until it can: \
        the sender is slowed and nothing is lost.

        ## Output

        The payload is `{payload, peer: {address, port}, connection, sequence}`: payload is \
        the frame as text in Encoding, or, if As bytes is on, an attachment named payload (and \
        the payload has size instead of the text). connection names the connection the frame \
        came in on; sequence counts the frames of that connection from 1. The message is \
        tagged `tcp-in`.

        Bytes that do not fit Encoding are replaced by � and logged.

        ## Limits

        - The largest frame is Max frame size (64 KB by default): a sender that sends more \
        without ending a frame is cut off and its connection closed.
        - How many connections may be open at once is Max connections (16 by default): one \
        past it is closed as soon as it is accepted and counted, and the server's status shows \
        the count.

        These two settings and Idle close can only tighten what the socket's own settings (the \
        operator's) allow.

        ## Good to know

        A simulated run does not run a trigger: nothing is listened on.""")
public class TcpIn implements TriggerNode<TcpIn.Config> {

  /** The tag on every message. */
  static final String TAG = "tcp-in";

  static final int DEFAULT_MAX_CONNECTIONS = 16;
  static final double DEFAULT_IDLE_MINUTES = 5;

  public record Config(
      @Field(
              label = "Socket",
              kind = FieldKind.SOCKET,
              protocol = "tcp",
              required = true,
              help =
                  "The server socket to listen on, by the name the server's operator gave it (a TCP"
                      + " socket; only those are offered). The port and the addresses it accepts"
                      + " connections from are the operator's settings of that socket, not this"
                      + " node's.")
          String socket,
      @Field(
              label = "Framing",
              kind = FieldKind.SELECT,
              options = {"lines", "delimiter", "fixed length", "length prefix", "whatever arrives"},
              defaultValue = "\"lines\"",
              help =
                  "How each connection's stream is cut into frames. The frame "
                  + "never includes the framing's own end or length.\n\n"
                  + "- lines: each line is a frame (LF ends it; a CR before it is "
                  + "dropped).\n"
                  + "- delimiter: frames ending in chosen bytes, such as hex 03 "
                  + "(ETX).\n"
                  + "- fixed length: every frame the same size.\n"
                  + "- length prefix: each frame starts with its length in 1, 2 or 4 "
                  + "bytes (big-endian).\n"
                  + "- whatever arrives: for a stream with no framing of its own, "
                  + "one frame is a burst of bytes, ended when the sender has been "
                  + "quiet for Quiet time.")
          String framing,
      @Field(
              label = "Delimiter",
              kind = FieldKind.TEXT,
              showWhen = "framing=delimiter",
              help =
                  "The bytes that end a frame, for example ETX. Not part of the "
                  + "frame.\n\n"
                  + "As text: \\r, \\n, \\t, \\0 and \\\\ stand for themselves, and the "
                  + "text is encoded in Encoding. As hex: pairs of digits, such as "
                  + "03 or 0d 0a.")
          String delimiter,
      @Field(
              label = "Delimiter is",
              kind = FieldKind.SELECT,
              options = {"text", "hex"},
              defaultValue = "\"text\"",
              showWhen = "framing=delimiter",
              help = NetworkNodes.DELIMITER_AS_HELP)
          String delimiterAs,
      @Field(
              label = "Frame length",
              kind = FieldKind.NUMBER,
              showWhen = "framing=fixed length",
              help = NetworkNodes.FIXED_HELP)
          Integer fixedBytes,
      @Field(
              label = "Length takes (bytes)",
              kind = FieldKind.SELECT,
              options = {"1", "2", "4"},
              defaultValue = "\"2\"",
              showWhen = "framing=length prefix",
              help = NetworkNodes.PREFIX_BYTES_HELP)
          String prefixBytes,
      @Field(
              label = "Length counts itself",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "framing=length prefix",
              help = NetworkNodes.PREFIX_INCLUDES_HELP)
          Boolean prefixIncludesHeader,
      @Field(
              label = "Quiet time (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "0.5",
              showWhen = "framing=whatever arrives",
              help = NetworkNodes.QUIET_HELP)
          Double quietSeconds,
      @Field(
              label = "Encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "ISO-8859-1", "Windows-1252", "US-ASCII", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              help =
                  "How the bytes of a frame become text: UTF-8, ISO-8859-1, Windows-1252, US-ASCII"
                      + " or UTF-16 (big-endian, no byte order mark). Bytes that are not valid in"
                      + " it become \uFFFD and are logged. Not used for As bytes, except to read a"
                      + " text Delimiter.")
          String encoding,
      @Field(
              label = "As bytes",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Give each frame as an attachment named payload, with its raw bytes, instead of"
                      + " as text. For a binary protocol.")
          Boolean asBytes,
      @Field(
              label = "Report connections",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Add the outputs 'opened' and 'closed': one message each time a connection opens"
                      + " or closes, with {event, connection, peer: {address, port}}. When the flow"
                      + " is too busy to take such a message, it is left out.")
          Boolean reportConnections,
      @Field(
              label = "Max frame size (KB)",
              kind = FieldKind.NUMBER,
              defaultValue = "64",
              help =
                  "The largest frame, in KB: 64 by default. A sender that sends "
                  + "more without ending a frame is cut off, its connection closed, "
                  + "counted and said in the node's log.\n\n"
                  + "This can only tighten the socket's own limit (the operator's "
                  + "max-frame-bytes for it, 64 KB unless raised, at most 1 MB), "
                  + "never raise it: a value above it stops the node from starting, "
                  + "and the message says what the socket allows.")
          Integer maxFrameKib,
      @Field(
              label = "Max connections",
              kind = FieldKind.NUMBER,
              defaultValue = "16",
              help =
                  "The most connections open at once on this node: 16 by default. "
                  + "One past it is closed as soon as it is accepted and counted, "
                  + "and the server's status shows the count.\n\n"
                  + "This can only tighten the socket's own limit (the operator's "
                  + "max-connections for it, 100 unless changed), and the server may "
                  + "refuse a connection sooner when its memory for connections has "
                  + "run out, each open connection being charged 32 KB and the "
                  + "frame size. A value above the socket's stops the node from "
                  + "starting, and the message says what the socket allows.")
          Integer maxConnections,
      @Field(
              label = "Idle close (minutes)",
              kind = FieldKind.NUMBER,
              defaultValue = "5",
              help =
                  "Close a connection that has sent nothing for this long: 5 minutes by default."
                      + " 0 never closes an idle connection. The socket has no idle limit of its"
                      + " own, so this one is not bound by it.")
          Double idleCloseMinutes) {

    NetworkNodes.Tcp tcp() {
      return new NetworkNodes.Tcp(
          null,
          null,
          null,
          null,
          encoding,
          framing,
          delimiter,
          delimiterAs,
          fixedBytes,
          prefixBytes,
          prefixIncludesHeader,
          quietSeconds,
          maxFrameKib,
          null,
          null,
          null);
    }

    boolean bytes() {
      return Boolean.TRUE.equals(asBytes);
    }

    /** What this node asks of its socket: only ever tighter than the socket's own. */
    SocketOptions socketOptions() {
      int frame = maxFrameKib == null ? NetworkNodes.SOCKET_FRAME_KIB : maxFrameKib;
      int connections = maxConnections == null ? DEFAULT_MAX_CONNECTIONS : maxConnections;
      double idle = idleCloseMinutes == null ? DEFAULT_IDLE_MINUTES : idleCloseMinutes;
      return new SocketOptions(
          frame * 1024,
          idle <= 0 ? null : Duration.ofMillis(Math.max(1, Math.round(idle * 60_000))),
          connections);
    }

    boolean report() {
      return Boolean.TRUE.equals(reportConnections);
    }
  }

  private volatile Registration registration;
  private final Map<String, AtomicLong> sequences = new ConcurrentHashMap<>();
  private final Object emitting = new Object();
  private final FlowBusy busy = new FlowBusy();
  private final SocketIn.Warner warner = new SocketIn.Warner();

  @Override
  public List<String> outputs(Config c) {
    if (c != null && c.report()) return List.of("out", "opened", "closed");
    return List.of("out");
  }

  @Override
  public void start(TriggerHost<Config> host) throws Exception {
    Config c = host.config();
    Framing framing;
    try {
      framing = c.tcp().framingValue();
    } catch (IllegalArgumentException e) {
      throw new NodeError("The settings cannot be used: " + e.getMessage(), e);
    }
    sequences.clear();
    registration = host.sockets().listen(c.socket(), framing, c.socketOptions(), handler(host));
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    Registration r = registration;
    registration = null;
    if (r != null) r.close();
    sequences.clear();
  }

  private SocketHandler handler(TriggerHost<Config> host) {
    return new SocketHandler() {
      @Override
      public void received(SocketPeer from, byte[] frame) {
        Config c = host.config();
        AtomicLong counter = sequences.computeIfAbsent(from.id(), k -> new AtomicLong());
        long sequence = counter.get() + 1;
        // One frame at a time is turned into a message: a flow that is behind has every connection
        // offering its frame again every 100 ms, and each try makes a copy of the frame as text.
        synchronized (emitting) {
          try {
            host.emit(
                "out",
                SocketIn.message(
                    host, from, frame, c.encoding(), c.bytes(), sequence, TAG, warner));
          } catch (Overloaded e) {
            Refusal.note(busy, host.log(), e, 0);
            throw e; // the engine offers the same frame again after a pause, and reads no more
          }
        }
        counter.set(sequence); // only a frame taken counts; one offered again keeps its number
      }

      @Override
      public void opened(SocketPeer peer) {
        sequences.put(peer.id(), new AtomicLong());
        event(host, "opened", peer);
      }

      @Override
      public void closed(SocketPeer peer) {
        sequences.remove(peer.id());
        event(host, "closed", peer);
      }
    };
  }

  private static void event(TriggerHost<Config> host, String name, SocketPeer peer) {
    if (!host.config().report()) return;
    ObjectNode p = host.json().objectNode();
    p.put("event", name);
    p.put("connection", peer.id());
    ObjectNode who = p.putObject("peer");
    who.put("address", peer.address());
    who.put("port", peer.port());
    try {
      host.emit(name, host.newMessage(p).withTags(Set.of(TAG)));
    } catch (TriggerDisabled e) {
      // busy or stopping: a report of a connection is left out, never waited for
    }
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.socket() == null || c.socket().isBlank()) {
      problems.add(Problem.error("socket", "Choose the socket to listen on."));
    }
    c.tcp().checkFraming(problems, true);
    if (c.maxFrameKib() != null && c.maxFrameKib() > 1024) {
      problems.add(
          Problem.error(
              "maxFrameKib",
              "A socket's frames are at most 1024 KB (1 MB), whatever the operator sets."));
    }
    if (c.maxConnections() != null && c.maxConnections() < 1) {
      problems.add(Problem.error("maxConnections", "At least 1 connection must be allowed."));
    }
    if (c.idleCloseMinutes() != null && c.idleCloseMinutes() < 0) {
      problems.add(
          Problem.error("idleCloseMinutes", "Idle close is 0 (never) or a number of minutes."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.addsTag(TAG));
  }
}
