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
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "tcp-request",
    name = "TCP Request",
    category = "network",
    icon = "plug-connected-x",
    simulateSafe = true,
    description =
        """
        Asks a device a question over TCP and puts its answer in the message, which goes on by \
        'out'. It writes one frame (the value at Send, text in Encoding or raw bytes, with the \
        framing's own end), then reads one frame within the read time limit.

        ## Output

        The answer is text in Encoding written to Result path, or, if Answer as is Bytes, an \
        attachment of raw bytes.

        ## What it does

        One connection per node is kept open between messages and made again on the next \
        message after it is lost (or after each message, if so set).

        A request is never tried again after the connection is lost, because the device may \
        have acted on it.

        ## Errors

        These go to the error output with the message unchanged:

        - a refused connection;
        - a name that does not resolve;
        - a time limit passed;
        - a connection lost or closed by the device before the whole answer came;
        - an answer larger than the largest frame;
        - TLS that does not trust the device's certificate (in words naming both ways out);
        - data not fitting the framing;
        - a missing value or attachment;
        - a connection the server has no room for.

        ## Good to know

        When simulated it connects to nothing and sends nothing: Result path gets `{simulated, \
        the device, TLS, the framing and the first 200 bytes it would send}`, so this node is \
        safe to simulate.""")
public class TcpRequest implements ProcessNode<TcpRequest.Config> {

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
              label = "Quiet time (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "0.5",
              showWhen = "framing=whatever arrives",
              help = NetworkNodes.QUIET_HELP)
          Double quietSeconds,
      @Field(
              label = "Max frame size (KB)",
              kind = FieldKind.NUMBER,
              defaultValue = "1024",
              help = NetworkNodes.MAX_FRAME_HELP)
          Integer maxFrameKib,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the answer goes: as text in Encoding. Used when simulated, too, whatever"
                      + " Answer as is. Not used for an answer as Bytes.")
          String resultPath,
      @Field(
              label = "Answer as",
              kind = FieldKind.SELECT,
              options = {"Text", "Bytes"},
              defaultValue = "\"Text\"",
              help =
                  "Text: the answer is text in Encoding at Result path (bytes that are not valid in"
                      + " the encoding become � and are logged). Bytes: the answer is an"
                      + " attachment of raw bytes, for a binary protocol.")
          String answerAs,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              defaultValue = "\"answer\"",
              showWhen = "answerAs=Bytes",
              help = "The name of the attachment that holds the answer's bytes.")
          String attachmentName,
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
              label = "Read limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help = NetworkNodes.READ_HELP)
          Double readSeconds,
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
          quietSeconds,
          maxFrameKib,
          connectSeconds,
          readSeconds,
          writeSeconds);
    }

    boolean bytes() {
      return "Bytes".equals(answerAs);
    }
  }

  private NetworkNodes.Link link;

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
    String resultPath = c.resultPath() == null || c.resultPath().isBlank() ? "payload" : c.resultPath();
    if (link == null) {
      link =
          new NetworkNodes.Link(
              host, NetworkNodes.hostOf(c.host()), c.port(), t.options(), t.trust());
    }
    byte[] answer;
    try {
      try {
        answer = link.get().request(frame);
      } catch (NotWhenSimulating e) {
        return Outputs.to("out", simulated(in, host, c, t, frame, resultPath));
      } catch (NodeError e) {
        link.drop(); // never tried again: the device may have acted; the next message starts afresh
        throw e;
      }
    } finally {
      if (Boolean.TRUE.equals(c.closeAfterEach())) link.drop();
    }
    if (c.bytes()) {
      String name =
          c.attachmentName() == null || c.attachmentName().isBlank() ? "answer" : c.attachmentName();
      return Outputs.to("out", keep(in, host.memory(), name, answer));
    }
    int[] replaced = new int[1];
    String text = NetworkNodes.decode(answer, c.encoding(), replaced);
    if (replaced[0] > 0) {
      host.log()
          .warn(
              NetworkNodes.target(c.host(), c.port())
                  + " answered with "
                  + replaced[0]
                  + " character"
                  + (replaced[0] == 1 ? "" : "s")
                  + " that are not valid in "
                  + (c.encoding() == null ? NetworkNodes.ENCODING_UTF_8 : c.encoding())
                  + "; they were replaced.");
    }
    return Outputs.to("out", write(in, resultPath, host.json().textNode(text)));
  }

  /**
   * The message with the device's answer as an attachment: the answer is counted from here and
   * becomes the attachment without a copy. With no room it is refused in words that say the
   * request was sent.
   */
  static Message keep(
      Message in, com.modcron.node.NodeMemory memory, String name, byte[] answer)
      throws NodeError {
    com.modcron.node.MemoryLease lease;
    try {
      lease = memory.reserve(com.modcron.node.MemoryEstimate.bytes(answer.length));
    } catch (com.modcron.node.Overloaded noRoom) {
      throw new NodeError(
          "The device answered "
              + Sizes.words(answer.length)
              + ", and there is no working memory to keep it now: "
              + noRoom.getMessage()
              + " The request was sent and may have been carried out: check before sending it"
              + " again.");
    }
    try (lease) {
      try {
        return in.withAttachment(lease.attachment(name, "application/octet-stream", answer));
      } catch (UnsupportedOperationException noServer) {
        return in.withAttachment(name, "application/octet-stream", answer);
      }
    }
  }

  private static Message write(Message in, String path, tools.jackson.databind.JsonNode value)
      throws NodeError {
    try {
      return Path.parse(path).write(in, value);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the answer at " + path + ": " + e.getMessage(), e);
    }
  }

  private static Message simulated(
      Message in,
      NodeHost<Config> host,
      Config c,
      NetworkNodes.Tcp t,
      byte[] frame,
      String resultPath)
      throws NodeError {
    var p = NetworkNodes.preview(frame, NetworkNodes.charset(c.encoding()), NetworkNodes.secretAt(c.send()));
    ObjectNode r = host.json().objectNode();
    r.put("simulated", true);
    r.put("target", NetworkNodes.target(c.host(), c.port()));
    r.put("tls", t.tlsOn());
    r.put("framing", t.describeFraming());
    ObjectNode sends = r.putObject("sends");
    sends.put("bytes", p.bytes());
    sends.put("as", p.as());
    sends.put("start", p.start());
    sends.put("cut", p.cut());
    host.log()
        .info(
            NetworkNodes.wouldSend(
                "TCP Request would send to "
                    + NetworkNodes.target(c.host(), c.port())
                    + t.tlsWords()
                    + ", framing "
                    + t.describeFraming()
                    + ":",
                p));
    return write(in, resultPath, r);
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
    c.tcp().check(problems, true);
    NetworkNodes.checkSend(c.send(), problems);
    if (c.answerAs() != null && !List.of("Text", "Bytes").contains(c.answerAs())) {
      problems.add(Problem.error("answerAs", "Choose Text or Bytes."));
    }
    Paths.checkPath(
        "resultPath",
        c.resultPath() == null || c.resultPath().isBlank() ? "payload" : c.resultPath(),
        problems);
    if (c.bytes() && c.attachmentName() != null && c.attachmentName().isBlank()) {
      problems.add(Problem.error("attachmentName", "An attachment name is required."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.callsOut());
  }
}
