// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.Network;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.NotWhenSimulating;
import com.modcron.node.Outputs;
import com.modcron.node.PalettePart;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.util.ArrayList;
import java.util.List;

@NodeType(
    id = "udp-out",
    name = "UDP Out",
    category = "network",
    palettePart = PalettePart.OUTPUT,
    icon = "send",
    simulateSafe = true,
    description =
        """
        Sends the data of a message to a device as one UDP datagram, then passes the message \
        on by 'out' unchanged. The data is the value at Send: text in Encoding, or the raw \
        bytes of an attachment or of `{bytes: base64}`; exactly those bytes are sent, nothing \
        is added.

        ## Output

        UDP gives no answer and no word of delivery: 'out' means the datagram was handed to \
        the network.

        ## Errors

        These go to the error output with the message unchanged:

        - a datagram over 65,507 bytes;
        - a name that does not resolve;
        - an address the server does not allow;
        - a missing value or attachment.

        ## Good to know

        When simulated it sends nothing: it logs the device and the first 200 bytes it would \
        send, so this node is safe to simulate.""")
public class UdpOut implements ProcessNode<UdpOut.Config> {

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
              help = NetworkNodes.UDP_PORT_HELP)
          Integer port,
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
          String encoding) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    byte[] bytes = NetworkNodes.outgoing(in, c.send(), c.encoding()).bytes();
    if (bytes.length > Network.MAX_DATAGRAM_BYTES) {
      throw new NodeError(
          "A UDP datagram holds at most "
              + Sizes.count(Network.MAX_DATAGRAM_BYTES)
              + " bytes; this one has "
              + Sizes.count(bytes.length)
              + ".");
    }
    try {
      host.network().sendUdp(NetworkNodes.hostOf(c.host()), c.port(), bytes);
    } catch (NotWhenSimulating e) {
      var p = NetworkNodes.preview(bytes, NetworkNodes.charset(c.encoding()), NetworkNodes.secretAt(c.send()));
      host.log()
          .info(
              NetworkNodes.wouldSend(
                  "UDP Out would send to " + NetworkNodes.target(c.host(), c.port()) + ":", p));
    }
    return Outputs.to("out", in);
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    NetworkNodes.checkHost(c.host(), problems);
    NetworkNodes.checkPort(c.port(), problems);
    String e = NetworkNodes.encodingProblem(c.encoding());
    if (e != null) problems.add(Problem.error("encoding", e));
    NetworkNodes.checkSend(c.send(), problems);
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.callsOut());
  }
}
