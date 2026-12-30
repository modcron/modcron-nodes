// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.FileRef;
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
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamNode;
import com.modcron.node.StreamOuts;
import com.modcron.node.WriteMode;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "file-write",
    name = "File Write",
    category = "files",
    palettePart = PalettePart.OUTPUT,
    icon = "file-export",
    streamInputs = {"stream"},
    simulateSafe = true,
    description =
        
        """
        Writes a file named by an area and a path, such as `files:out/a.csv`, or by a whole path \
        from the root, such as `/mnt/x/a.csv`, where the server allows any path, from an \
        attachment of the message (the default) or from text in its payload. The message goes on \
        by `out` once the file is in place. Its stream input `stream` writes a stream of any size.\
         Simulate writes nothing, so it is safe to simulate.

        ## Input

        Write chooses how the file is written:

        - 'replace' writes a new file and puts it in place in one step, so a reader never sees \
        half of it, and a write that fails part-way leaves the old file as it was;
        - 'append' adds to the end (for logs, or CSV rows one message at a time), making the file \
        if needed, and a failed append may leave part of what it was adding at the end;
        - 'create-new' refuses a file that exists.

        The stream input `stream` writes a stream of any size, such as File Read's (Read as: \
        stream), at the pace of the disk. File is filled in from the message the stream started \
        from (File Read's sets `payload.file` to the file it reads, so give File a name of its \
        own), and Write applies as above.

        - With replace and create-new the file is put in place only when the whole stream has been\
         written: a stream that fails part-way, or is stopped, leaves no file (and the old one, \
        for replace, as it was).
        - With append a failed stream may leave part of what it was adding at the end.
        - Content from, Text path, Add a newline and Encoding are for messages only: a stream is \
        written as its bytes.

        ## Output

        The message goes on by `out` with `payload.file` = `{area, path, size, written}` (a whole \
        path has no area: `{path, size, written}`): the file's size after the write and the bytes \
        written (a payload that is not an object becomes `{file}`).

        For a stream, once the file is in place, a message (the one the stream started from) goes \
        on by `out` with `payload.file` as above, and 'ended' says how the stream ended.

        ## Errors

        Every failure goes to the error output in words, naming the file:

        - a path leading out of the area;
        - no attachment or text to write;
        - a file that exists for create-new;
        - a missing folder when 'Make folders' is off;
        - a character the encoding cannot encode;
        - the area's disk below the free space the server keeps.

        Any failure of a stream fails the stream, in words, to the error output. While a stream \
        writes a file, no other stream or message may write it: they fail to the error output, \
        naming who is writing.

        ## Good to know

        - Simulate writes nothing: the message goes on with `payload.file` saying what would be \
        written (`simulated: true`, the target, mode and size, and the start of the content in \
        `contentStart`).
        - Messages appending to one file take turns. With several workers, append writes whole \
        messages in no set order.""")
public class FileWrite implements ProcessNode<FileWrite.Config>, StreamNode<FileWrite.Config> {
  /** How much of the content simulate shows. */
  static final int SHOWN_LINES = 10;

  static final int SHOWN_CHARS = 1_000;
  static final int SHOWN_BYTES = 64;

  public record Config(
      @Field(
              intoMessage = true,
              label = "File",
              kind = FieldKind.FILE,
              required = true,
              templates = true,
              help =
                  """
                  The file: an area and a path, such as files:out/report.csv; a whole path from \
                  the root, such as /mnt/x/report.csv, where the server allows any path.

                  The path may contain {{path}} templates, such as files:out/{{payload.date}}.csv;\
                   the area is written as it is.

                  A path from the message is checked when it is written: one leading out of the \
                  area (or, where the server does not allow any path, a whole path) goes to the \
                  error output.

                  Refused: a value from the message that brings a .. into the path, or that leaves \
                  the end of the path empty. {{vars.x}} and {{secrets.x}} are not checked. A value \
                  such as C:/a or //host/a after other text stays inside the folder.""")
          String file,
      @Field(
              label = "Write",
              kind = FieldKind.SELECT,
              options = {"replace", "append", "create-new"},
              defaultValue = "\"replace\"",
              help =
                  """
                  - replace: the file as a whole, put in place in one step (a reader never sees \
                  half; a failed write leaves the old file as it was).
                  - append: added to the end; the file is made if it does not exist; a failed \
                  append may leave part of what it was adding at the end.
                  - create-new: a new file; one that exists goes to the error output.""")
          String write,
      @Field(
              label = "Content from",
              kind = FieldKind.SELECT,
              options = {"attachment", "payload-text"},
              defaultValue = "\"attachment\"",
              help =
                  """
                  - attachment: the bytes of an attachment of the message.
                  - payload-text: the value at Text path: text as it is, any other value as JSON.""")
          String contentFrom,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              showWhen = "contentFrom=attachment",
              help =
                  "Which attachment to write. Empty: the message's only attachment (a message with"
                      + " several goes to the error output).")
          String attachmentName,
      @Field(
              label = "Text path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "contentFrom=payload-text",
              help = "Where the text is, such as payload or payload.csv.")
          String textPath,
      @Field(
              label = "Add a newline",
              kind = FieldKind.BOOLEAN,
              showWhen = "contentFrom=payload-text",
              help =
                  "Ends the text with a line end (LF) unless it ends with one already, for writing"
                      + " a log or CSV rows one message at a time. Empty: on for append, off"
                      + " otherwise.")
          Boolean addNewline,
      @Field(
              label = "Encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "Windows-1252", "ISO-8859-1", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              showWhen = "contentFrom=payload-text",
              help =
                  "The character encoding the text is written in. A character the encoding cannot"
                      + " encode (€ in ISO-8859-1, say) sends the message to the error output and"
                      + " nothing is written.")
          String encoding,
      @Field(
              label = "Make folders",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              help =
                  "Makes the folders on the path that do not exist. Off: a missing folder sends the"
                      + " message to the error output.")
          Boolean makeFolders) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    FileRef f = FileNodes.file(host, "File", c.file(), in);
    if (f.path().isEmpty())
      throw new NodeError("File names the area " + f.area() + " itself: name a file in it.");
    String mode = c.write() == null ? "replace" : c.write();
    WriteMode wm =
        switch (mode) {
          case "append" -> WriteMode.APPEND;
          case "create-new" -> WriteMode.CREATE_NEW;
          default -> WriteMode.REPLACE;
        };
    Content content = content(in, c, mode);
    checkFolder(host, c, f);
    if (f.isDirectory()) throw new NodeError(f.text() + " is a folder, not a file.");
    ObjectNode result = host.json().objectNode();
    FileNodes.where(result, f);
    try {
      // put in place only if the whole content was written
      f.write(wm, content::writeTo);
    } catch (NotWhenSimulating e) {
      result.put("simulated", true);
      result.put("mode", mode);
      result.put("size", content.length());
      result.put("written", 0);
      String secret =
          "attachment".equals(c.contentFrom()) ? null : NetworkNodes.secretAt(c.textPath());
      // a secret's value is never shown in part (a cut start is not the value the engine blanks)
      result.put("contentStart", secret != null ? com.modcron.node.Path.shownSecret(secret) : contentStart(content));
      host.log()
          .info(
              "Simulated: would "
                  + mode
                  + " "
                  + f.text()
                  + " with "
                  + Sizes.words(content.length())
                  + ".");
      return Outputs.to("out", withFile(in, result, host));
    }
    result.put("size", f.size());
    result.put("written", content.length());
    return Outputs.to("out", withFile(in, result, host));
  }

  /**
   * A stream to the file: the target from the message the stream started from, written through
   * {@link FileRef#write}, which puts it in place (replace, create-new) only when the body returns.
   */
  @Override
  public void onStream(StreamIn in, StreamOuts outs, StreamHost<Config> host) throws Exception {
    Config c = host.config();
    Message origin = in.origin();
    FileRef f = FileNodes.file(host, "File", c.file(), origin);
    if (f.path().isEmpty())
      throw new NodeError("File names the area " + f.area() + " itself: name a file in it.");
    String mode = c.write() == null ? "replace" : c.write();
    WriteMode wm =
        switch (mode) {
          case "append" -> WriteMode.APPEND;
          case "create-new" -> WriteMode.CREATE_NEW;
          default -> WriteMode.REPLACE;
        };
    checkFolder(host, c, f);
    if (f.isDirectory()) throw new NodeError(f.text() + " is a folder, not a file.");
    // refused before a byte is read, rather than after the whole stream (the write checks again)
    if (wm == WriteMode.CREATE_NEW && f.exists())
      throw new NodeError(
          "File " + f.text() + " exists, and Write is create-new: nothing was written.");
    long[] written = {0};
    f.write(
        wm,
        out -> {
          byte[] b = new byte[64 * 1024];
          InputStream body = in.body();
          for (int n; (n = body.read(b)) >= 0; ) {
            out.write(b, 0, n);
            written[0] += n;
          }
        });
    ObjectNode result = host.json().objectNode();
    FileNodes.where(result, f);
    result.put("size", f.size());
    result.put("written", written[0]);
    host.send("out", withFile(origin, result, host));
  }

  private static void checkFolder(NodeHost<Config> host, Config c, FileRef f) throws NodeError {
    if (!Boolean.FALSE.equals(c.makeFolders())) return;
    String parent = FileNodes.parentFolder(f);
    if (parent == null) return;
    FileRef folder = host.files().file(f.area(), parent);
    if (!folder.isDirectory())
      throw new NodeError(
          "There is no folder " + folder.text() + " to write " + f.text() + " in, and Make folders is off.");
  }

  /**
   * What is written (or sent): an attachment's bytes, or a text (and a line feed after it, when
   * one is added) in its encoding, written a piece at a time with no copy of it; and whether it is
   * text (for what simulate shows), and the attachment it came from, if any.
   */
  record Content(byte[] given, String text, String[] texts, Charset charset, long length, Attachment attachment) {
    Content(Attachment a) {
      this(a.bytesDoNotModify(), null, null, null, a.size(), a);
    }

    Content(byte[] given) {
      this(given, null, null, null, given.length, null);
    }

    /** Writes it: a text is turned into bytes as it goes. */
    void writeTo(java.io.OutputStream out) throws IOException {
      if (given != null) out.write(given);
      else LargeText.write(texts, charset, true, out);
    }

    /** Its bytes: a text's in one array of exactly their size. */
    byte[] bytes() throws NodeError {
      if (given != null) return given;
      try {
        return LargeText.encode(texts, charset, true, length);
      } catch (IOException e) {
        throw new NodeError("The text could not be turned into bytes: " + FileNodes.words(e), e);
      }
    }
  }

  private static Content content(Message in, Config c, String mode) throws NodeError {
    boolean newline = c.addNewline() == null ? "append".equals(mode) : c.addNewline();
    return content(
        in, c.contentFrom(), c.attachmentName(), c.textPath(), newline, c.encoding(), "write");
  }

  /**
   * The content a message gives for Content from (attachment or payload-text), refused in words.
   *
   * @param verb what is done with it, for the words: "write" or "send"
   */
  static Content content(
      Message in,
      String contentFrom,
      String attachmentName,
      String textPath,
      boolean newline,
      String encoding,
      String verb)
      throws NodeError {
    if ("payload-text".equals(contentFrom)) {
      String path = textPath == null || textPath.isBlank() ? "payload" : textPath;
      JsonNode v;
      try {
        v = Path.parse(path).read(in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Text path: " + e.getMessage(), e);
      }
      if (v == null || v.isMissingNode())
        throw new NodeError("There is no text to " + verb + " at " + path + ".");
      String text = v.isString() ? v.asString() : v.toString();
      String[] texts = newline && !text.endsWith("\n") && !text.endsWith("\r") ? new String[] {text, "\n"} : new String[] {text};
      Charset cs = TextDecoding.charset(encoding);
      return new Content(null, text, texts, cs, encodedLength(texts, cs, encoding, verb), null);
    }
    Map<String, Attachment> all = in.attachments();
    Attachment a;
    if (attachmentName == null || attachmentName.isBlank()) {
      if (all.isEmpty())
        throw new NodeError(
            "The message has no attachment to "
                + verb
                + ": Content from is attachment. Choose payload-text to "
                + verb
                + " text from the payload.");
      if (all.size() > 1)
        throw new NodeError(
            "The message has "
                + all.size()
                + " attachments ("
                + String.join(", ", all.keySet())
                + "): name the one to "
                + verb
                + " in Attachment name.");
      a = all.values().iterator().next();
    } else {
      a = all.get(attachmentName);
      if (a == null)
        throw new NodeError(
            "The message has no attachment named '"
                + attachmentName
                + "'"
                + (all.isEmpty() ? "; it has none." : "; it has " + String.join(", ", all.keySet()) + "."));
    }
    return new Content(a);
  }

  /**
   * The text's length in bytes in the encoding, found by encoding it without keeping the bytes, so
   * a character the encoding cannot hold is refused before anything is written.
   */
  private static long encodedLength(String[] texts, Charset cs, String name, String verb) throws NodeError {
    String text = texts[0];
    try {
      return LargeText.encodedLength(texts, cs, true);
    } catch (CharacterCodingException e) {
      int at = 0;
      CharsetEncoder probe = TextDecoding.strictEncoder(cs);
      while (at < text.length()) {
        int cp = text.codePointAt(at);
        if (!probe.canEncode(new String(Character.toChars(cp)))) break;
        at += Character.charCount(cp);
      }
      String ch = at < text.length() ? new String(Character.toChars(text.codePointAt(at))) : "?";
      throw new NodeError(
          "The text has '"
              + ch
              + "' (character "
              + Sizes.count(at + 1)
              + "), which "
              + (name == null || name.isBlank() ? "UTF-8" : name)
              + " cannot encode: choose UTF-8 or UTF-16. Nothing was "
              + (verb.equals("write") ? "written" : "sent")
              + ".");
    } catch (IOException e) {
      throw new NodeError("The text could not be turned into bytes: " + FileNodes.words(e), e);
    }
  }

  /** The start of the content: its first lines if it is text, else its first bytes in hex. */
  static String contentStart(Content c) {
    String text = c.text();
    // the line feed added after a short text is shown with it (a long one is cut before its end)
    if (text != null && c.texts().length > 1 && text.length() < SHOWN_CHARS) text = text + c.texts()[1];
    if (text == null) {
      var dec =
          StandardCharsets.UTF_8
              .newDecoder()
              .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
              .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT);
      byte[] b = c.given();
      int n = Math.min(b.length, SHOWN_CHARS * 4);
      try {
        // a cut in the middle of a character at the end is not a reason to call it binary
        text = dec.decode(ByteBuffer.wrap(b, 0, Math.max(0, n - (n < b.length ? 3 : 0)))).toString();
        for (int i = 0; i < text.length(); i++) {
          char ch = text.charAt(i);
          if (ch < 32 && ch != '\n' && ch != '\r' && ch != '\t') {
            text = null;
            break;
          }
        }
      } catch (CharacterCodingException e) {
        text = null;
      }
      if (text == null) {
        StringBuilder hex = new StringBuilder();
        for (int i = 0; i < Math.min(b.length, SHOWN_BYTES); i++) {
          if (i > 0) hex.append(' ');
          hex.append(String.format("%02x", b[i]));
        }
        if (b.length > SHOWN_BYTES) hex.append(" …");
        return hex.toString();
      }
    }
    int end = 0;
    int lines = 0;
    while (end < text.length() && end < SHOWN_CHARS && lines < SHOWN_LINES) {
      if (text.charAt(end) == '\n') lines++;
      end++;
    }
    return end < text.length() ? text.substring(0, end) + "…" : text;
  }

  private static Message withFile(Message in, ObjectNode file, NodeHost<?> host) {
    ObjectNode p =
        in.payload() != null && in.payload().isObject()
            ? (ObjectNode) in.payload().deepCopy()
            : host.json().objectNode();
    p.set("file", file);
    return in.withPayload(p);
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.file() != null) Paths.checkTemplate("file", c.file(), problems);
    if (c.write() != null && !List.of("replace", "append", "create-new").contains(c.write()))
      problems.add(Problem.error("write", "Choose replace, append or create-new."));
    if (c.contentFrom() != null && !List.of("attachment", "payload-text").contains(c.contentFrom()))
      problems.add(Problem.error("contentFrom", "Choose attachment or payload-text."));
    if ("payload-text".equals(c.contentFrom()) && c.textPath() != null && !c.textPath().isBlank())
      Paths.checkPath("textPath", c.textPath(), problems);
    String enc = TextDecoding.problem(c.encoding());
    if (enc != null) problems.add(Problem.error("encoding", enc));
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    String mode = c.write() == null ? "replace" : c.write();
    if ("append".equals(mode)) return com.modcron.node.Facts.of(com.modcron.node.Fact.needsOrder());
    // replace with one fixed file: of several streams only the last one's content stays; a path
    // taken from the message may be a different file each time, so nothing is said then
    if ("replace".equals(mode) && c.file() != null && !c.file().isBlank() && !c.file().contains("{{"))
      return com.modcron.node.Facts.of(com.modcron.node.Fact.keepsLastStreamOnly());
    return com.modcron.node.Facts.none();
  }
}
