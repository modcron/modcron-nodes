// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Framing;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.SocketHandler;
import com.modcron.node.SocketPeer;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.util.ArrayList;
import java.util.List;

@NodeType(
    id = "udp-in",
    name = "UDP In",
    category = "network",
    icon = "antenna-bars-5",
    takesOutsideInput = true,
    description =
        """
        Receives UDP datagrams on a socket the server's operator has named, and sends each one \
        into the flow by 'out' as one message. You pick the socket; the operator chose its \
        port and which namespaces may listen on it. One node at a time listens on a socket.

        ## Output

        The payload is `{payload, peer: {address, port}, connection}`: payload is the datagram \
        as text in Encoding, or, if As bytes is on, an attachment named payload (and the \
        payload has size instead of the text). connection names the sender. The message is \
        tagged `udp-in`.

        Bytes that do not fit Encoding are replaced by � and logged.

        ## Limits

        UDP has no way to slow a sender, so datagrams that arrive while the flow has no room \
        are dropped. They are counted, and the node's alarm says so; it ends a minute after \
        the last drop. The count is in the server's status.

        ## Good to know

        A simulated run does not run a trigger: nothing is listened on.""")
public class UdpIn implements TriggerNode<UdpIn.Config> {

  /** The tag on every message. */
  static final String TAG = "udp-in";

  public record Config(
      @Field(
              label = "Socket",
              kind = FieldKind.SOCKET,
              protocol = "udp",
              required = true,
              help =
                  "The server socket to listen on, by the name the server's operator gave it (a UDP"
                      + " socket; only those are offered). The port and the addresses it accepts"
                      + " datagrams from are the operator's settings of that socket, not this"
                      + " node's.")
          String socket,
      @Field(
              label = "Encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "ISO-8859-1", "Windows-1252", "US-ASCII", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              help =
                  "How the bytes of a datagram become text: UTF-8, ISO-8859-1, Windows-1252,"
                      + " US-ASCII or UTF-16 (big-endian, no byte order mark). Bytes that are not"
                      + " valid in it become \uFFFD and are logged.")
          String encoding,
      @Field(
              label = "As bytes",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Give each datagram as an attachment named payload, with its raw bytes, instead"
                      + " of as text. For a binary protocol.")
          Boolean asBytes) {

    boolean bytes() {
      return Boolean.TRUE.equals(asBytes);
    }
  }

  private volatile Registration registration;
  private final FlowBusy busy = new FlowBusy();
  private final SocketIn.Warner warner = new SocketIn.Warner();

  @Override
  public void start(TriggerHost<Config> host) throws Exception {
    registration =
        host.sockets()
            .listen(
                host.config().socket(),
                Framing.lines(), // not used for UDP: one datagram is one message
                new SocketHandler() {
                  @Override
                  public void received(SocketPeer from, byte[] datagram) {
                    Config c = host.config();
                    try {
                      host.emit(
                          "out",
                          SocketIn.message(
                              host, from, datagram, c.encoding(), c.bytes(), null, TAG, warner));
                    } catch (Overloaded e) {
                      Refusal.note(busy, host.log(), e, 0);
                      throw e; // the engine drops the datagram, counts it and raises the alarm
                    }
                  }
                });
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    Registration r = registration;
    registration = null;
    if (r != null) r.close();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.socket() == null || c.socket().isBlank()) {
      problems.add(Problem.error("socket", "Choose the socket to listen on."));
    }
    String e = NetworkNodes.encodingProblem(c.encoding());
    if (e != null) problems.add(Problem.error("encoding", e));
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.addsTag(TAG));
  }
}
