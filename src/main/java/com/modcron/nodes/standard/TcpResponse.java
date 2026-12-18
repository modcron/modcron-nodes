// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.NotWhenSimulating;
import com.modcron.node.Outputs;
import com.modcron.node.PalettePart;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.SocketPeer;
import java.util.ArrayList;
import java.util.List;

@NodeType(
    id = "tcp-response",
    name = "TCP Response",
    category = "network",
    palettePart = PalettePart.OUTPUT,
    icon = "corner-up-left",
    simulateSafe = true,
    description =
        """
        Answers a sender that TCP In or UDP In received a message from, on the same \
        connection. It sends the value at Send (text in Encoding or raw bytes) on the \
        connection named by Connection, which is the 'connection' of the message TCP In or UDP \
        In made (`{{payload.connection}}` by default), and the message goes on by 'out'.

        ## What it does

        On a TCP connection the data is framed as Framing says (use the same framing as the \
        TCP In node, or the one the device expects); a UDP sender gets one datagram, with no \
        framing.

        With Close after reply on, the TCP connection is closed once the answer is written.

        ## Errors

        These go to the error output with the message unchanged:

        - no connection named;
        - a connection that is closed or gone (when TCP In stops, on a redeploy, its \
        connections close; a message kept from before a server restart names none that is \
        still open);
        - a UDP sender not heard from in the last 10 minutes;
        - data not fitting the framing;
        - a missing value or attachment;
        - a peer too slow to take the data.

        ## Good to know

        A simulated run sends nothing and closes nothing: the message goes on unchanged and \
        the log says what would have been sent, and on which connection.""")
public class TcpResponse implements ProcessNode<TcpResponse.Config> {

  public record Config(
      @Field(
              label = "Connection",
              kind = FieldKind.TEXT,
              templates = true,
              defaultValue = "\"{{payload.connection}}\"",
              help =
                  "The connection to answer on: the id TCP In or UDP In put in the message as"
                      + " connection. May use {{path}}.")
          String connection,
      @Field(
              label = "Send",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = NetworkNodes.SEND_HELP)
          String send,
      @Field(
              label = "Encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "ISO-8859-1", "Windows-1252", "US-ASCII", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              help = NetworkNodes.ENCODING_HELP)
          String encoding,
      @Field(
              label = "Framing",
              kind = FieldKind.SELECT,
              options = {"lines", "delimiter", "fixed length", "length prefix", "whatever arrives"},
              defaultValue = "\"lines\"",
              help =
                  "How the answer is framed on a TCP connection: "
                      + "lines adds LF, delimiter adds"
                      + " its bytes, length prefix puts the length in front, fixed length and"
                      + " whatever arrives add nothing. Not used for a UDP sender.")
          String framing,
      @Field(
              label = "Delimiter",
              kind = FieldKind.TEXT,
              showWhen = "framing=delimiter",
              help = NetworkNodes.DELIMITER_HELP)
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
              label = "Close after reply",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Close the TCP connection once the answer is written, for a device that expects"
                      + " one answer and then a closed connection. Off: the connection stays open"
                      + " for the next frame. Has no effect on a UDP sender. Later messages for"
                      + " that connection go to the error output as closed.")
          Boolean closeAfterReply) {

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
          null,
          null,
          null,
          null,
          null);
    }

    String connectionTemplate() {
      return connection == null || connection.isBlank() ? "{{payload.connection}}" : connection;
    }
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String id;
    try {
      id = Path.render(c.connectionTemplate(), in).strip();
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage(), e);
    }
    if (id.isEmpty()) {
      throw new NodeError(
          "This message names no connection to answer on. It must come from TCP In or UDP In, or"
              + " Connection must say which.");
    }
    NetworkNodes.Outgoing data = NetworkNodes.outgoing(in, c.send(), c.encoding());
    SocketPeer peer;
    try {
      peer = host.network().peer(id);
    } catch (NotWhenSimulating e) {
      var p =
          NetworkNodes.preview(
              data.bytes(), NetworkNodes.charset(c.encoding()), NetworkNodes.secretAt(c.send()));
      host.log()
          .info(
              NetworkNodes.wouldSend(
                  "TCP Response would answer on connection "
                      + Paths.shown(c.connectionTemplate(), in, id)
                      + ":",
                  p));
      if (Boolean.TRUE.equals(c.closeAfterReply())) {
        host.log().info("It would then close the connection (Close after reply).");
      }
      return Outputs.to("out", in);
    }
    byte[] bytes = peer.tcp() ? c.tcp().frame(data.bytes()) : data.bytes();
    peer.send(bytes);
    if (Boolean.TRUE.equals(c.closeAfterReply()) && peer.tcp()) peer.close();
    return Outputs.to("out", in);
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    c.tcp().checkFraming(problems, false);
    NetworkNodes.checkSend(c.send(), problems);
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
