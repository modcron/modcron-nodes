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
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.StreamInfo;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Stream: a message in, a stream out. (Named StreamNodeType in code, since the Node API has a
 * StreamNode interface.)
 */
@NodeType(
    id = "stream",
    name = "Stream",
    category = "general",
    icon = "arrow-bar-right",
    outputs = {},
    streamOutputs = {"stream"},
    simulateSafe = true,
    description =
        "Sends a message's content as a stream on its stream output 'stream', for a node that takes"
            + " a stream, such as File Write's stream input: an attachment of the message (its bytes"
            + " as they are, the stream named after it with its content type), or text at a path"
            + " (encoded in Encoding; any other value as its JSON text). The stream starts from the"
            + " message, so a File Write behind it fills its File from this message. When the"
            + " stream has ended, 'ended' says how, with the bytes. A missing attachment or text, or"
            + " a character the encoding cannot encode, goes to the error output in words, and no"
            + " stream is opened. The content is already in the message, so the stream is as large"
            + " as a message may be; for a file of any size use File Read's Read as: stream. It"
            + " changes nothing outside, so it is safe to simulate; simulating opens no stream, and"
            + " the node log shows the size and the first 200 bytes.")
public class StreamNodeType implements ProcessNode<StreamNodeType.Config> {
  public record Config(
      @Field(
              label = "Content from",
              kind = FieldKind.SELECT,
              options = {"payload-text", "attachment"},
              defaultValue = "\"payload-text\"",
              help =
                  "payload-text: the value at Text path: text as it is, any other value as JSON."
                      + " attachment: the bytes of an attachment of the message.")
          String contentFrom,
      @Field(
              label = "Text path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "contentFrom=payload-text",
              help = "Where the text is, such as payload or payload.csv.")
          String textPath,
      @Field(
              label = "Encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "Windows-1252", "ISO-8859-1", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              showWhen = "contentFrom=payload-text",
              help =
                  "The character encoding the text is sent in. A character the encoding cannot"
                      + " encode (€ in ISO-8859-1, say) sends the message to the error output, and no"
                      + " stream is opened.")
          String encoding,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              showWhen = "contentFrom=attachment",
              help =
                  "Which attachment to send. Empty: the message's only attachment (a message with"
                      + " several goes to the error output).")
          String attachmentName,
      @Field(
              label = "Stream name",
              kind = FieldKind.TEXT,
              templates = true,
              help =
                  "Optional: the name the stream carries, such as report.csv (a node behind may"
                      + " use it, such as Stream Buffer for an attachment's name). Empty: the"
                      + " attachment's name, or none for text. May contain {{path}} templates.")
          String streamName) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    boolean text = !"attachment".equals(c.contentFrom());
    FileWrite.Content content =
        FileWrite.content(
            in, text ? "payload-text" : "attachment", c.attachmentName(), c.textPath(), false, c.encoding(), "send");
    byte[] bytes = content.bytes();
    String name = null;
    if (c.streamName() != null && !c.streamName().isBlank()) {
      try {
        name = com.modcron.node.Path.render(c.streamName(), in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Stream name: " + e.getMessage(), e);
      }
    } else if (content.attachment() != null) {
      name = content.attachment().name();
    }
    String type =
        content.attachment() != null
            ? content.attachment().contentType()
            : "text/plain; charset=" + TextDecoding.charset(c.encoding()).name();
    if (host.simulating()) { // simulating opens no stream: what it would carry is shown
      var preview =
          NetworkNodes.preview(
              Arrays.copyOf(bytes, Math.min(bytes.length, NetworkNodes.PREVIEW_BYTES)),
              text ? TextDecoding.charset(c.encoding()) : java.nio.charset.StandardCharsets.UTF_8);
      host.log()
          .info(
              "Stream"
                  + (name == null ? "" : " " + name)
                  + " on 'stream': "
                  + Sizes.bytes(bytes.length)
                  + "; "
                  + (bytes.length > NetworkNodes.PREVIEW_BYTES
                      ? "the first " + NetworkNodes.PREVIEW_BYTES + " bytes"
                      : "all of it")
                  + " as "
                  + preview.as()
                  + ": "
                  + preview.start());
    }
    return Outputs.none()
        .andStream("stream", in, new StreamInfo(name, type, bytes.length), out -> out.write(bytes));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.contentFrom() != null && !List.of("attachment", "payload-text").contains(c.contentFrom()))
      problems.add(Problem.error("contentFrom", "Choose payload-text or attachment."));
    if (!"attachment".equals(c.contentFrom()) && c.textPath() != null && !c.textPath().isBlank())
      Paths.checkPath("textPath", c.textPath(), problems);
    if (c.streamName() != null) Paths.checkTemplate("streamName", c.streamName(), problems);
    String enc = TextDecoding.problem(c.encoding());
    if (enc != null) problems.add(Problem.error("encoding", enc));
    return problems;
  }
}
