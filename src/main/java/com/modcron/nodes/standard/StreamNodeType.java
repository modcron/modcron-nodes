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
    category = "files",
    icon = "arrow-bar-right",
    outputs = {},
    streamOutputs = {"stream"},
    simulateSafe = true,
    oneWorker = true,
    description =
        """
        Sends a message's content as a stream on its stream output 'stream', for a node that \
        takes a stream, such as File Write's stream input. The stream starts from the message, \
        so a File Write after it fills its File from this message. When the stream has ended, \
        'ended' says how, with the bytes.

        ## What it does

        The content is an attachment of the message (its bytes as they are, the stream named \
        after it with its content type), or text at a path (encoded in Encoding; any other \
        value as its JSON text).

        ## Limits

        The content is already in the message, so the stream is as large as a message may be; \
        for a file of any size use File Read's Read as: stream.

        ## Errors

        A missing attachment or text, or a character the encoding cannot encode, goes to the \
        error output in words, and no stream is opened.

        With no room for another stream, the message that would open it goes to the error \
        output, and so do the rest of its group; running streams carry on. On a server too \
        busy to start a stream within 10 seconds, a collected stream may fail; it says so in \
        words.

        ## Collecting

        Streams: collect gathers many messages into one stream: the first message of a group \
        (by default, of one run) opens it, the next ones add their content with a separator \
        between them, and it is closed cleanly by the first rule ticked: a message with the \
        end tag, no message for a time, or a count of messages. The node log says which rule \
        closed each stream, after how many messages and bytes.

        So File Read (stream) → Stream Buffer → a function → Stream (collect, Text path \
        `payload.text`) → File Write changes each line of a file of any size: Stream Buffer \
        tags its last piece end-of-stream.

        The rule: you can empty a message (it adds nothing), but do not drop it. A node that \
        drops the tagged last message loses the end: the stream then closes by the idle rule, \
        or fails at the stream's idle time and leaves no file.

        ## Good to know

        It changes nothing outside, so it is safe to simulate; simulating opens no stream, and \
        the node log shows the size and the first 200 bytes.

        Stream runs one worker.""")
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
              intoMessage = true,
              label = "Stream name",
              kind = FieldKind.TEXT,
              templates = true,
              help =
                  "Optional: the name the stream carries, such as report.csv (a node after it may"
                      + " use it, such as Stream Buffer for an attachment's name). Empty: the"
                      + " attachment's name, or none for text. May contain {{path}} templates.")
          String streamName,
      @Field(
              label = "Streams",
              kind = FieldKind.SELECT,
              options = {"one-per-message", "collect"},
              defaultValue = "\"one-per-message\"",
              help =
                  "How messages become streams.\n\n"
                  + "- one-per-message: each message is a stream of its own.\n"
                  + "- collect: collect messages into one stream, the first message "
                  + "opening it and a rule below closing it, such as the "
                  + "end-of-stream tag Stream Buffer puts on its last piece.\n\n"
                  + "To drop a line, empty the message (its text missing or null, or "
                  + "no attachment): it writes nothing, not even a separator; never "
                  + "drop the message itself.")
          String streams,
      @Field(
              label = "Between messages",
              kind = FieldKind.SELECT,
              options = {"new-line", "nothing", "other"},
              defaultValue = "\"new-line\"",
              showWhen = "streams=collect",
              help =
                  "What is written between the content of two messages: a new line (\\n, the"
                      + " default), nothing, or other text. Not before the first nor after the"
                      + " last.")
          String between,
      @Field(
              label = "Other text",
              kind = FieldKind.TEXT,
              showWhen = "between=other",
              help =
                  "The text written between messages, in Encoding: \\r, \\n, \\t, \\0 and"
                      + " \\\\ stand for themselves, such as \\r\\n or ,.")
          String betweenText,
      @Field(
              label = "Close on the end tag",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              showWhen = "streams=collect",
              help =
                  "Closes the stream when a message with the end tag arrives (on by default). Its"
                      + " content is written first; a message with no content (its text missing or"
                      + " null, or no attachment) just closes it.")
          Boolean closeOnTag,
      @Field(
              label = "End tag",
              kind = FieldKind.TEXT,
              defaultValue = "\"end-of-stream\"",
              showWhen = "streams=collect",
              help =
                  "The tag that closes the stream, when Close on the end tag is on. Stream Buffer"
                      + " puts end-of-stream on its last piece.")
          String endTag,
      @Field(
              label = "Close when idle",
              kind = FieldKind.BOOLEAN,
              showWhen = "streams=collect",
              help = "Closes the stream when no message has come for Idle seconds.")
          Boolean closeOnIdle,
      @Field(
              label = "Idle seconds",
              kind = FieldKind.NUMBER,
              defaultValue = "10",
              showWhen = "streams=collect",
              help =
                  "With Close when idle: the seconds without a message after which the stream is"
                      + " closed (1 to 3600). Keep it below the stream's idle time (120 s unless"
                      + " the engine setting says otherwise), at which a stream is failed.")
          Integer idleSeconds,
      @Field(
              label = "Close after a count",
              kind = FieldKind.BOOLEAN,
              showWhen = "streams=collect",
              help = "Closes the stream when Messages per stream messages have been written.")
          Boolean closeOnCount,
      @Field(
              label = "Messages per stream",
              kind = FieldKind.NUMBER,
              defaultValue = "1000",
              showWhen = "streams=collect",
              help = "With Close after a count: the messages a stream takes (at least 1).")
          Long count,
      @Field(
              label = "Keep apart by",
              kind = FieldKind.SELECT,
              options = {"run", "value", "nothing"},
              defaultValue = "\"run\"",
              showWhen = "streams=collect",
              help =
                  "Which messages go into the same stream.\n\n"
                  + "- run (the default): those of one run (one trace), so two files "
                  + "read at once make two streams.\n"
                  + "- value: those with the same Value, one open stream per value.\n"
                  + "- nothing: one stream for everything.")
          String keepApartBy,
      @Field(
              label = "Value",
              kind = FieldKind.TEXT,
              templates = true,
              showWhen = "keepApartBy=value",
              help = "With Keep apart by value: the value, such as {{payload.device}}.")
          String keepApartValue) {
    boolean collecting() {
      return "collect".equals(streams);
    }
  }

  /** The open streams in Collect mode (this node runs one worker). */
  private final StreamCollect collect = new StreamCollect();

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    if (c.collecting()) return collect(in, host, c);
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
              text ? TextDecoding.charset(c.encoding()) : java.nio.charset.StandardCharsets.UTF_8,
              text ? NetworkNodes.secretAt(c.textPath()) : null);
      host.log()
          .info(
              "Stream"
                  + (name == null ? "" : " " + Paths.shown(c.streamName(), in, name))
                  + " on 'stream': "
                  + Sizes.words(bytes.length)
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

  /** Collect mode: the message's content into the stream of its group. */
  private Outputs collect(Message in, NodeHost<Config> host, Config c) throws NodeError {
    boolean text = !"attachment".equals(c.contentFrom());
    StreamCollect.Content content =
        (m, closing) -> {
          if (emptied(m, c, text)) return null; // a message emptied on the way writes nothing
          return FileWrite.content(
                  m, text ? "payload-text" : "attachment", c.attachmentName(), c.textPath(), false, c.encoding(), "send")
              .bytes();
        };
    String name = null;
    if (c.streamName() != null && !c.streamName().isBlank()) {
      try {
        name = com.modcron.node.Path.render(c.streamName(), in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Stream name: " + e.getMessage(), e);
      }
    } else if (!text && in.attachments().size() == 1) {
      name = in.attachments().values().iterator().next().name();
    }
    String type =
        text
            ? "text/plain; charset=" + TextDecoding.charset(c.encoding()).name()
            : in.attachments().size() == 1
                ? in.attachments().values().iterator().next().contentType()
                : "application/octet-stream";
    return collect.collect(in, host, rules(c), content, new StreamInfo(name, type, -1));
  }

  /**
   * Whether a message has no content: its text missing or null, or no attachment. In Collect mode
   * it writes nothing (nor a separator), and closes the stream if it is the closing message.
   */
  private static boolean emptied(Message m, Config c, boolean text) {
    if (!text) return m.attachments().isEmpty();
    String path = c.textPath() == null || c.textPath().isBlank() ? "payload" : c.textPath();
    try {
      return StreamCollect.emptied(com.modcron.node.Path.parse(path).read(m));
    } catch (IllegalArgumentException e) {
      return false; // the content's own words say what is wrong
    }
  }

  static StreamCollect.Rules rules(Config c) {
    boolean onTag = c.closeOnTag() == null || c.closeOnTag();
    String tag = c.endTag() == null || c.endTag().isBlank() ? StreamBuffer.END_TAG : c.endTag().trim();
    long idle =
        Boolean.TRUE.equals(c.closeOnIdle())
            ? java.util.concurrent.TimeUnit.SECONDS.toNanos(c.idleSeconds() == null ? 10 : c.idleSeconds())
            : 0;
    long count = Boolean.TRUE.equals(c.closeOnCount()) ? (c.count() == null ? 1000 : c.count()) : 0;
    return new StreamCollect.Rules(
        onTag, tag, idle, count, c.keepApartBy(), c.keepApartValue(), between(c));
  }

  /** The bytes written between two messages' content. */
  static byte[] between(Config c) {
    String b = c.between() == null ? "new-line" : c.between();
    String t =
        switch (b) {
          case "nothing" -> "";
          case "other" -> c.betweenText() == null ? "" : NetworkNodes.unescape(c.betweenText());
          default -> "\n";
        };
    return t.getBytes(TextDecoding.charset(c.encoding()));
  }

  @Override
  public void stop(NodeHost<Config> host) {
    collect.stop();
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
    if (c.streams() != null && !List.of("one-per-message", "collect").contains(c.streams()))
      problems.add(Problem.error("streams", "Choose one-per-message or collect."));
    if (c.collecting()) validateCollect(c, problems);
    return problems;
  }

  private static void validateCollect(Config c, List<Problem> problems) {
    if (c.between() != null && !List.of("new-line", "nothing", "other").contains(c.between()))
      problems.add(Problem.error("between", "Choose new-line, nothing or other."));
    if ("other".equals(c.between())) {
      try {
        NetworkNodes.unescape(c.betweenText() == null ? "" : c.betweenText());
      } catch (IllegalArgumentException e) {
        problems.add(Problem.error("betweenText", e.getMessage()));
      }
    }
    boolean onTag = c.closeOnTag() == null || c.closeOnTag();
    boolean onIdle = Boolean.TRUE.equals(c.closeOnIdle());
    boolean onCount = Boolean.TRUE.equals(c.closeOnCount());
    if (!onTag && !onIdle && !onCount)
      problems.add(
          Problem.error(
              "closeOnTag",
              "Tick at least one rule that closes the stream: the end tag, idle, or a count."
                  + " Without one, every stream would fail at the stream's idle time and leave no"
                  + " file."));
    if (onTag && c.endTag() != null && c.endTag().isBlank())
      problems.add(Problem.error("endTag", "Give the tag that closes the stream, such as end-of-stream."));
    if (onIdle && c.idleSeconds() != null && (c.idleSeconds() < 1 || c.idleSeconds() > 3600))
      problems.add(Problem.error("idleSeconds", "Idle seconds are 1 to 3600."));
    else if (onIdle && c.idleSeconds() != null && c.idleSeconds() >= 120)
      problems.add(
          Problem.warning(
              "idleSeconds",
              "A stream on which nothing moves for its idle time (120 s unless the engine setting"
                  + " streamIdleSeconds says otherwise) is failed, and leaves no file: keep Idle"
                  + " seconds below it, or raise the setting."));
    if (onCount && c.count() != null && c.count() < 1)
      problems.add(Problem.error("count", "Messages per stream is at least 1."));
    if ("value".equals(c.keepApartBy())) {
      if (c.keepApartValue() == null || c.keepApartValue().isBlank())
        problems.add(Problem.error("keepApartValue", "Give the value, such as {{payload.device}}."));
      else Paths.checkTemplate("keepApartValue", c.keepApartValue(), problems);
    } else if (c.keepApartBy() != null && !List.of("run", "nothing").contains(c.keepApartBy()))
      problems.add(Problem.error("keepApartBy", "Choose run, value or nothing."));
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    if (!"collect".equals(c.streams())) return com.modcron.node.Facts.of(com.modcron.node.Fact.streamPerMessage());
    // a collecting Stream needs messages in order; it needs the end tag only when that tag is the
    // one way it closes (with an idle time or a count set, it can close without it)
    boolean onlyTag =
        !Boolean.FALSE.equals(c.closeOnTag())
            && !Boolean.TRUE.equals(c.closeOnIdle())
            && !Boolean.TRUE.equals(c.closeOnCount());
    String tag = c.endTag() == null || c.endTag().isBlank() ? StreamBuffer.END_TAG : c.endTag().trim();
    return onlyTag
        ? com.modcron.node.Facts.of(com.modcron.node.Fact.needsTag(tag), com.modcron.node.Fact.needsOrder())
        : com.modcron.node.Facts.of(com.modcron.node.Fact.needsOrder());
  }
}
