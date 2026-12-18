// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.ConnectionNeed;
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
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import java.util.ArrayList;
import java.util.List;

@NodeType(
    id = "tcp-out",
    name = "TCP Out",
    category = "network",
    palettePart = PalettePart.OUTPUT,
    icon = "plug-connected",
    simulateSafe = true,
    description =
        """
        Sends the data of a message to a device over TCP, then passes the message on by 'out' \
        unchanged. The data is the value at Send: text in Encoding, or the raw bytes of an \
        attachment or of `{bytes: base64}`. The framing adds its own end (a line end, the \
        delimiter or the length in front).

        ## What it does

        It only writes: nothing is read back (use TCP Request for a question and its answer).

        One connection per node is kept open between messages and made again on the next \
        message after it is lost (or after each message, if so set). Before a message that \
        follows a pause of 0.2 seconds or more the node looks at the kept connection and \
        connects again if the device has closed it. The look sees nothing once the device has \
        sent this node any data (this node reads none; use TCP Request for a device that \
        answers).

        ## Limits

        A message written just after the device closed can be reported sent and never arrive, \
        and none is sent again. The look narrows the gap but does not close it: TCP only tells \
        a sender that the device closed its end when a message is written after it.

        Where each message must be known to have arrived, set it to close after each message, \
        or ask with TCP Request.

        ## Errors

        These go to the error output with the message unchanged:

        - a refused or lost connection;
        - a name that does not resolve;
        - a time limit passed;
        - TLS that does not trust the device's certificate (in words naming both ways out);
        - data larger than the largest frame or not fitting the framing;
        - a missing value or attachment;
        - a connection the server has no room for.

        ## Good to know

        When simulated it connects to nothing and sends nothing: it logs the device, TLS, the \
        framing and the first 200 bytes it would send, so this node is safe to simulate.""")
public class TcpOut implements ProcessNode<TcpOut.Config> {

  public record Config(
      @Field(
              label = "Host",
              kind = FieldKind.TEXT,
              required = true,
              help = NetworkNodes.HOST_HELP)
          String host,
      @Field(
              label = "Port",
              kind = FieldKind.NUMBER,
              required = true,
              help = NetworkNodes.PORT_HELP)
          Integer port,
      @Field(
              label = "TLS",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = NetworkNodes.TLS_HELP)
          Boolean tls,
      @Field(
              label = "Don't check the server's certificate",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "tls=true",
              help = NetworkNodes.SKIP_TLS_HELP)
          Boolean skipTlsChecks,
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
              options = {
                "lines",
                "delimiter",
                "fixed length",
                "length prefix",
                "whatever arrives"
              },
              defaultValue = "\"lines\"",
              help = NetworkNodes.FRAMING_HELP)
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
              label = "Max frame size (KB)",
              kind = FieldKind.NUMBER,
              defaultValue = "1024",
              help = NetworkNodes.MAX_FRAME_HELP)
          Integer maxFrameKib,
      @Field(
              label = "Close after each message",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = NetworkNodes.CLOSE_HELP)
          Boolean closeAfterEach,
      @Field(
              label = "Connect limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "10",
              help = NetworkNodes.CONNECT_HELP)
          Double connectSeconds,
      @Field(
              label = "Write limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help = NetworkNodes.WRITE_HELP)
          Double writeSeconds) {

    NetworkNodes.Tcp tcp() {
      return new NetworkNodes.Tcp(
          host,
          port,
          tls,
          skipTlsChecks,
          encoding,
          framing,
          delimiter,
          delimiterAs,
          fixedBytes,
          prefixBytes,
          prefixIncludesHeader,
          null,
          maxFrameKib,
          connectSeconds,
          null,
          writeSeconds);
    }
  }

  private NetworkNodes.Link link;

  @Override
  public void start(NodeHost<Config> host) throws Exception {
    // The connection is made by the first message, not here: an idle node holds none.
  }

  @Override
  public void stop(NodeHost<Config> host) {
    NetworkNodes.Link l = link;
    link = null;
    if (l != null) l.close();
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    NetworkNodes.Tcp t = c.tcp();
    NetworkNodes.Outgoing data = NetworkNodes.outgoing(in, c.send(), c.encoding());
    byte[] frame = t.frame(data.bytes());
    if (link == null) {
      link =
          new NetworkNodes.Link(
              host, NetworkNodes.hostOf(c.host()), c.port(), t.options(), t.trust());
    }
    try {
      try {
        link.get(true).write(frame); // looks for a close by the device first: nothing reads this connection
      } catch (NotWhenSimulating e) {
        var p = NetworkNodes.preview(frame, NetworkNodes.charset(c.encoding()), NetworkNodes.secretAt(c.send()));
        host.log()
            .info(
                NetworkNodes.wouldSend(
                    "TCP Out would send to "
                        + NetworkNodes.target(c.host(), c.port())
                        + t.tlsWords()
                        + ", framing "
                        + t.describeFraming()
                        + ":",
                    p));
      } catch (NodeError e) {
        link.drop(); // a failed write leaves the next message a new connection
        throw e;
      }
    } finally {
      if (Boolean.TRUE.equals(c.closeAfterEach())) link.drop();
    }
    return Outputs.to("out", in);
  }

  /** Whether the device's certificate is not checked: the option, with TLS. */
  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    return c.tcp().trust() == com.modcron.node.TlsTrust.UNVERIFIED;
  }

  @Override
  public List<ConnectionNeed> connections(Config c, ServiceView services) {
    return c.tcp().needs();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    c.tcp().check(problems, false);
    NetworkNodes.checkSend(c.send(), problems);
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.callsOut());
  }
}
