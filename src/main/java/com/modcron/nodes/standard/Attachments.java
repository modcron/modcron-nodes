// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.nio.charset.CharacterCodingException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "attachments",
    name = "Attachments",
    category = "basics",
    icon = "paperclip",
    simulateSafe = true,
    summary =
        "Renames, removes, lists or splits a message's attachments, or moves data between an"
            + " attachment and the payload.",
    description =
        """
        Works on the attachments of a message, one operation per node: rename one (or set its content \
        type), remove some, make one from a value in the payload, put one into the payload, list \
        them, or send one message for each. It does not change what is in an attachment: Zip, \
        Compress and Encrypt do that.

        ## What it does

        - 'rename' gives the attachment From the name To, and the Content type if you set one. \
        With To the same as From, only the content type changes.
        - 'remove' takes attachments off the message: the ones named, all of them, or all except \
        the ones named.
        - 'to-attachment' makes an attachment of the value at Value at: a text, any value as JSON, \
        or the data that a base64 text stands for. The value stays in the payload.
        - 'to-payload' writes an attachment into the payload as text, as the value its JSON holds, \
        or as base64 text. The attachment stays on the message.
        - 'list' writes a list of the attachments into the payload: `[{name, contentType, size, \
        checksum}]`, the size in bytes and the checksum as SHA-256 in hex.
        - 'split' sends one message for each attachment. Each carries that one attachment and is \
        otherwise a copy of the message.

        ## Output

        One message by 'out'; 'split' sends one for each attachment, in the order the message has \
        them. They are marked as Split marks its parts (the tag \
        `split:<depth>:<index>:<count>:<kind>:<group>`), so a Join in split mode knows when it has \
        them all. Join puts the payloads together, not the attachments.

        When 'split' finds no attachment to send, nothing is sent and the node log says so, or the \
        message goes to the error output if you choose that.

        ## Limits

        'to-payload' refuses an attachment larger than its size limit. Text, JSON and base64 are \
        read and written as UTF-8. As text an attachment takes up to 2 bytes of memory a \
        character, as base64 about 1.33 times its size, and as a JSON value many times its size.

        'rename' makes one copy of the attachment, so it needs as much working memory as the \
        attachment is large. 'remove', 'list' and 'split' copy no attachment.

        On a server where Java gives the server 512 MB for its data (`-Xmx512m`) and little else \
        is running:

        - 'rename' takes an attachment of 60 MB, or two of 16 MB at once; one of 100 MB goes to \
        the error output.
        - 'to-payload' takes 16 MB as text or as base64. As JSON it takes a list of small records \
        of 4 MB; one of 16 MB goes to the error output. When two of these sizes arrive at once, \
        one waits for the other.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        These leave by the error output, with the message unchanged:

        - the attachment to rename or to put into the payload is not there;
        - the new name is empty, has a control character (such as a line break, also at its end) \
        or is longer than 255 bytes in UTF-8;
        - a {{path}} template in Names gives nothing for this message;
        - another attachment has the new name, and If the name exists is error;
        - a name in Names matches no attachment, if you choose that this is an error;
        - there is no value at the path, or it is not text where text is needed;
        - the data is not valid: bad base64, an attachment that is not UTF-8 text or not JSON;
        - the attachment is larger than the size limit;
        - the result cannot be written at the path;
        - the server has no working memory for the work now (the words say how much it needs).

        ## Good to know

        A new name may hold any other character, / and \\ included: they are part of the name, not \
        folders. Before you use such a name as a file's name, check it.

        The message's history shows an attachment that was renamed, removed or replaced as removed \
        or replaced by this node, and no longer holds its data.

        It is safe to simulate.""")
public class Attachments implements ProcessNode<Attachments.Config> {
  static final List<String> OPERATIONS =
      List.of("rename", "remove", "to-attachment", "to-payload", "list", "split");
  static final int DEFAULT_SIZE_MIB = 16;
  static final int MAX_SIZE_MIB = 256;

  /** The longest new name, in UTF-8: what file systems take for one file's name. */
  static final int MAX_NAME_BYTES = 255;

  private static final String CONTROL_CHARACTER =
      "it has a control character, such as a line break";

  static final String DEFAULT_CONTENT_PATH = "payload.content";
  static final String DEFAULT_LIST_PATH = "payload.attachments";

  /** After the server's words, when a wait for working memory ran out. */
  static final String HINT = "A smaller attachment asks for less.";

  /** What one entry of the list takes beside its name and type, with the copies made as it is sent. */
  private static final long LIST_ENTRY_BYTES = 1_000;

  /** How many characters an error shows of a new name that is too long. */
  private static final int NAME_START = 40;

  /** The most names an error lists. */
  private static final int NAMES_SHOWN = 10;

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              required = true,
              options = {"rename", "remove", "to-attachment", "to-payload", "list", "split"},
              defaultValue = "\"rename\"",
              help =
                  """
                  - rename: give one attachment another name, another content type, or both.
                  - remove: take attachments off the message.
                  - to-attachment: make an attachment of a value in the payload.
                  - to-payload: put an attachment into the payload.
                  - list: write the attachments' names, content types, sizes and checksums into \
                  the payload.
                  - split: send one message for each attachment.""")
          String operation,
      @Field(
              label = "From",
              kind = FieldKind.TEXT,
              templates = true,
              showWhen = "operation=rename",
              help =
                  "The name of the attachment to rename, such as response. It may contain {{path}}"
                      + " templates. Empty: the message's only attachment.")
          String from,
      @Field(
              label = "To",
              kind = FieldKind.TEXT,
              templates = true,
              intoMessage = true,
              showWhen = "operation=rename",
              help =
                  "The new name, such as {{payload.fileName}} or invoice.pdf. Empty, or the same"
                      + " as From: the name stays and only the content type changes.")
          String to,
      @Field(
              label = "Remove",
              kind = FieldKind.SELECT,
              options = {"names", "all", "all-except"},
              defaultValue = "\"names\"",
              showWhen = "operation=remove",
              help =
                  """
                  - names: the attachments listed in Names.
                  - all: every attachment; Names is not used.
                  - all-except: every attachment but those listed in Names.""")
          String which,
      @Field(
              label = "Names",
              kind = FieldKind.LIST,
              templates = true,
              showWhen = "operation=remove|split",
              help =
                  """
                  Names of attachments. * stands for any characters, so *.wav is every name that \
                  ends in .wav; upper and lower case are different. A name may contain {{path}} \
                  templates; a * that comes from the message is an ordinary character. When a \
                  template gives nothing, the message goes to the error output.

                  For split, empty means every attachment.""")
          List<String> names,
      @Field(
              label = "If a name is missing",
              kind = FieldKind.SELECT,
              options = {"ignore", "error"},
              defaultValue = "\"ignore\"",
              showWhen = "operation=remove|split",
              help =
                  """
                  What happens when a name in Names matches no attachment, or when split has no \
                  attachment to send.

                  - ignore: the node carries on with the others.
                  - error: the message goes to the error output, unchanged.""")
          String ifMissing,
      @Field(
              label = "Value at",
              kind = FieldKind.PATH,
              intoMessage = true,
              defaultValue = "\"payload\"",
              showWhen = "operation=to-attachment",
              help = "Where the value is that becomes the attachment, such as payload.text.")
          String valueAt,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              templates = true,
              intoMessage = true,
              showWhen = "operation=to-attachment|to-payload",
              help =
                  """
                  The attachment's name. It may contain {{path}} templates, such as \
                  {{payload.id}}.json.

                  - to-attachment: the name of the new attachment; required.
                  - to-payload: the attachment to read. Empty: the message's only attachment.""")
          String name,
      @Field(
              label = "As",
              kind = FieldKind.SELECT,
              options = {"text", "json", "base64"},
              defaultValue = "\"text\"",
              showWhen = "operation=to-attachment|to-payload",
              help =
                  """
                  - text: text, in UTF-8.
                  - json: any value, written as JSON text in the attachment.
                  - base64: base64 text in the payload, the data itself in the attachment. Use it \
                  for anything that is not text, such as a picture or a PDF.""")
          String as,
      @Field(
              label = "Content type",
              kind = FieldKind.TEXT,
              templates = true,
              intoMessage = true,
              showWhen = "operation=rename|to-attachment",
              help =
                  """
                  Such as message/rfc822 or application/pdf.

                  - rename: empty keeps the content type the attachment has.
                  - to-attachment: empty means text/plain for text, application/json for json, and \
                  for base64 the type that goes with the name's extension.""")
          String contentType,
      @Field(
              label = "If the name exists",
              kind = FieldKind.SELECT,
              options = {"error", "replace"},
              defaultValue = "\"error\"",
              showWhen = "operation=rename|to-attachment",
              help =
                  """
                  What happens when another attachment of the message already has the new name.

                  - error: the message goes to the error output, unchanged.
                  - replace: the renamed or new attachment takes its place.""")
          String ifNameExists,
      @Field(
              label = "Into",
              kind = FieldKind.PATH,
              showWhen = "operation=to-payload|list",
              help =
                  "Where the result is written. Must be under payload, or the payload itself."
                      + " Empty: "
                      + DEFAULT_CONTENT_PATH
                      + " for to-payload, "
                      + DEFAULT_LIST_PATH
                      + " for list.")
          String into,
      @Field(
              label = "Size limit (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "16",
              showWhen = "operation=to-payload",
              help =
                  "The largest attachment put into the payload, in MB (1 to 256, default 16). A"
                      + " larger one goes to the error output.")
          Integer sizeLimitMib) {}

  private final NumberText.KeptLog keptLog = new NumberText.KeptLog();

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = blank(c.operation()) ? "rename" : c.operation();
    try {
      return switch (op) {
        case "rename" -> rename(in, c, host);
        case "remove" -> remove(in, c);
        case "to-attachment" -> toAttachment(in, c, host);
        case "to-payload" -> toPayload(in, c, host);
        case "list" -> list(in, c, host);
        case "split" -> split(in, c, host);
        default -> throw new NodeError("Unknown operation: " + op);
      };
    } catch (IllegalArgumentException e) {
      throw new NodeError("The operation " + op + " failed: " + Why.of(e), e);
    }
  }

  // rename

  /**
   * The name a renamed or new attachment gets: the field filled in for this message, checked, and
   * free unless it may be replaced.
   *
   * @param own the name of the attachment being renamed, which it may keep; null for a new one
   */
  private static String newName(String field, Message in, String own, Config c) throws NodeError {
    String given = Path.render(field, in);
    String name = given.strip();
    if (name.equals(own)) return own;
    // shown as it was given, or a line break at its end would be refused but not seen
    boolean control = !name.isEmpty() && hasControl(given);
    String shown = shownName(Paths.shown(field, in, control ? given : name));
    // a control character is looked for in the name as given: taking the spaces off takes a line
    // break off too; the length is that of the name the attachment gets
    String bad = control ? CONTROL_CHARACTER : badName(name);
    if (bad != null)
      throw new NodeError(
          "The new name '"
              + (control ? shown : start(shown))
              + "' (from "
              + field.strip()
              + ") cannot be used: "
              + bad
              + ".");
    if (in.attachments().containsKey(name) && !"replace".equals(c.ifNameExists()))
      throw new NodeError(
          "The message already has an attachment named '"
              + shown
              + "': set If the name exists to replace, or choose another name.");
    return name;
  }

  /** A name as this node's words show it: a line break as one sign, not as its code. */
  private static String shownName(String name) {
    return Unpacking.shown(name.replaceAll("\\r\\n|\\r|\\n", "⏎"));
  }

  private static boolean hasControl(String name) {
    return name.chars().anyMatch(Character::isISOControl);
  }

  /** The start of a name that is too long; the error goes on to say how many bytes it is. */
  private static String start(String shown) {
    if (shown.codePointCount(0, shown.length()) <= NAME_START) return shown;
    return shown.substring(0, shown.offsetByCodePoints(0, NAME_START)) + "…";
  }

  /**
   * Why a new attachment cannot have this name, or null when it can. The Node API states no rule for
   * attachment names, so this node keeps its own; / and \ are plain characters in a name.
   */
  static String badName(String name) {
    if (name.isEmpty()) return "it is empty";
    if (hasControl(name)) return CONTROL_CHARACTER;
    long bytes = Transform.utf8Length(name);
    if (bytes > MAX_NAME_BYTES)
      return "it is " + Sizes.count(bytes) + " bytes in UTF-8, more than " + MAX_NAME_BYTES;
    return null;
  }

  private static Outputs rename(Message in, Config c, NodeHost<Config> host) throws NodeError {
    Attachment a = one(in, c.from(), "From", "rename");
    String to = blank(c.to()) ? a.name() : newName(c.to(), in, a.name(), c);
    String type = blank(c.contentType()) ? "" : Path.render(c.contentType(), in).strip();
    if (type.isEmpty()) type = a.contentType();
    boolean sameName = to.equals(a.name());
    if (sameName && type.equals(a.contentType())) return Outputs.to("out", in);
    return Outputs.to("out", renamed(sameName ? in : in.withoutAttachment(a.name()), a, to, type, host));
  }

  /**
   * The message with the attachment's data under another name and content type. An attachment's name is fixed when it
   * is made and the Node API has no way to give the same data another, so this is a copy, counted in
   * working memory; the lease is left open for the engine to take back once the message is sent.
   */
  private static Message renamed(
      Message in, Attachment a, String name, String type, NodeHost<Config> host) throws NodeError {
    MemoryLease lease = reserve(host, "rename " + about(a), MemoryEstimate.bytes(a.size()));
    try {
      return in.withAttachment(lease.attachment(name, type, a.copyBytes()));
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  // remove

  private static Outputs remove(Message in, Config c) throws NodeError {
    String which = blank(c.which()) ? "names" : c.which();
    if (which.equals("all")) {
      return Outputs.to("out", without(in, List.copyOf(in.attachments().keySet())));
    }
    if (!which.equals("names") && !which.equals("all-except"))
      throw new NodeError("Unknown choice for Remove: " + which);
    List<Pattern> patterns = patterns(c, in);
    if (patterns.isEmpty())
      throw new NodeError("Names is empty: list the attachments to " + (which.equals("names") ? "remove." : "keep."));
    checkMissing(in, c, patterns);
    boolean removeMatched = which.equals("names");
    List<String> gone = new ArrayList<>();
    for (String n : in.attachments().keySet()) if (matches(patterns, n) == removeMatched) gone.add(n);
    return Outputs.to("out", without(in, gone));
  }

  private static Message without(Message in, List<String> names) {
    Message out = in;
    for (String n : names) out = out.withoutAttachment(n);
    return out;
  }

  // to-attachment

  private static Outputs toAttachment(Message in, Config c, NodeHost<Config> host)
      throws NodeError {
    if (blank(c.name())) throw new NodeError("Attachment name is empty: the new attachment needs a name.");
    String name = newName(c.name(), in, null, c);
    String at = blank(c.valueAt()) ? "payload" : c.valueAt().strip();
    JsonNode value = Path.parse(at).read(in);
    if (value == null || value.isMissingNode() || value.isNull())
      throw new NodeError("There is no value at " + at + ".");
    String as = as(c);
    if (!as.equals("json") && !value.isString())
      throw new NodeError(
          "The value at "
              + at
              + " is not text (it is "
              + value.getNodeType().name().toLowerCase(java.util.Locale.ROOT)
              + "): choose As json to make an attachment of any value.");
    String type = blank(c.contentType()) ? "" : Path.render(c.contentType(), in).strip();
    if (type.isEmpty())
      type =
          switch (as) {
            case "json" -> "application/json";
            case "base64" -> FileNodes.contentType(name);
            default -> "text/plain; charset=utf-8";
          };
    if (as.equals("json")) return jsonToAttachment(in, value, at, name, type, host);
    String s = value.asString();
    AttachmentData.Room room = bytes -> reserve(host, "make an attachment of " + text(at, s), bytes);
    if (as.equals("text"))
      return Outputs.to("out", AttachmentData.fromText(in, s, name, type, room));
    try {
      return Outputs.to("out", AttachmentData.fromBase64(in, s, name, type, room));
    } catch (IllegalArgumentException e) {
      throw new NodeError("The text at " + at + " is not base64: " + Why.of(e), e);
    }
  }

  /** The length is found first by writing the JSON to nothing, so what is reserved is what is built. */
  private static Outputs jsonToAttachment(
      Message in, JsonNode value, String at, String name, String type, NodeHost<Config> host)
      throws NodeError {
    Transform.Counting counted = new Transform.Counting();
    Json.MAPPER.writeValue(counted, value);
    long n = counted.count;
    if (n > Transform.MAX_ARRAY) throw tooLong(at, n);
    MemoryLease lease =
        reserve(
            host,
            "make an attachment of the value at " + at + " (" + Sizes.words(n) + " as JSON)",
            MemoryEstimate.bytes(n));
    try {
      byte[] bytes = new byte[(int) n];
      Json.MAPPER.writeValue(new Transform.Filling(bytes), value);
      return Outputs.to("out", AttachmentData.attach(in, lease, name, type, bytes));
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  private static NodeError tooLong(String at, long bytes) {
    return new NodeError(
        "The value at " + at + " is " + Sizes.words(bytes) + ", more than one attachment can hold.");
  }

  // to-payload

  private Outputs toPayload(Message in, Config c, NodeHost<Config> host) throws NodeError {
    Attachment a = one(in, c.name(), "Attachment name", "put into the payload");
    long limit = (c.sizeLimitMib() == null ? DEFAULT_SIZE_MIB : c.sizeLimitMib()) * Sizes.MIB;
    if (a.size() > limit)
      throw new NodeError(
          "The attachment '"
              + shownName(a.name())
              + "' is "
              + Sizes.words(a.size())
              + ", over this node's size limit of "
              + Sizes.words(limit)
              + ": raise Size limit (MB) (at most "
              + MAX_SIZE_MIB
              + "), or leave it as an attachment.");
    String into = blank(c.into()) ? DEFAULT_CONTENT_PATH : c.into().strip();
    try {
      return switch (as(c)) {
        case "json" -> jsonToPayload(in, a, Path.parse(into), host);
        case "base64" ->
            Outputs.to(
                "out",
                AttachmentData.toBase64(
                    in,
                    a,
                    into,
                    bytes -> reserve(host, "put " + about(a) + " into the payload as base64", bytes)));
        default ->
            Outputs.to(
                "out",
                AttachmentData.toText(
                    in,
                    a,
                    into,
                    bytes -> reserve(host, "put " + about(a) + " into the payload", bytes)));
      };
    } catch (CharacterCodingException e) {
      throw new NodeError(
          "The attachment '"
              + shownName(a.name())
              + "' is not UTF-8 text: choose As base64 to put any data into the payload.",
          e);
    }
  }

  private Outputs jsonToPayload(
      Message in, Attachment a, Path into, NodeHost<Config> host)
      throws NodeError, CharacterCodingException {
    byte[] bytes = a.bytesDoNotModify();
    AttachmentData.measure(bytes); // refuses what is not UTF-8, which the count below relies on
    boolean mark =
        bytes.length >= 3
            && bytes[0] == (byte) 0xEF
            && bytes[1] == (byte) 0xBB
            && bytes[2] == (byte) 0xBF;
    int from = mark ? 3 : 0;
    int length = bytes.length - from;
    // the mapper would take a zero byte at the start for UTF-16 or UTF-32, and read other text
    // than was counted
    for (int i = from; i < Math.min(bytes.length, from + 4); i++)
      if (bytes[i] == 0) throw notJson(a, "it is not text in UTF-8", null);
    if (length == 0) throw notJson(a, "it is empty", null);
    Json.Estimate e = Json.estimateUtf8(bytes, from, length);
    MemoryLease lease =
        reserve(
            host,
            "put " + about(a) + " into the payload as a JSON value",
            e.tree() + Json.parseTransient(e));
    try {
      JsonNode value =
          JsonNumbers.logged(keptLog, host.log(), host::now, () -> Json.MAPPER.readTree(bytes, from, length));
      if (value == null || value.isMissingNode()) {
        lease.close();
        throw notJson(a, "it is empty", null);
      }
      return Outputs.to("out", into.write(in, value));
    } catch (tools.jackson.core.JacksonException ex) {
      lease.close();
      throw notJson(a, Json.isTooDeep(ex) ? "it is " + Json.TOO_DEEP_TEXT : ex.getOriginalMessage(), ex);
    } catch (RuntimeException ex) {
      lease.close();
      throw ex;
    }
  }

  private static NodeError notJson(Attachment a, String why, Throwable cause) {
    return new NodeError(
        "The attachment '" + shownName(a.name()) + "' is not valid JSON: " + why, cause);
  }

  // list

  private static Outputs list(Message in, Config c, NodeHost<Config> host) throws NodeError {
    Path into = Path.parse(blank(c.into()) ? DEFAULT_LIST_PATH : c.into().strip());
    long needs = 0;
    for (Attachment a : in.attachments().values())
      needs += LIST_ENTRY_BYTES + MemoryEstimate.text(a.name().length());
    MemoryLease lease =
        reserve(host, "list " + Sizes.count(in.attachments().size()) + " attachments", needs);
    try {
      ArrayNode list = host.json().arrayNode();
      for (Attachment a : in.attachments().values()) {
        ObjectNode o = list.addObject();
        o.put("name", a.name());
        o.put("contentType", a.contentType());
        o.put("size", a.size());
        o.put("checksum", a.checksum());
      }
      return Outputs.to("out", into.write(in, list));
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  // split

  private static Outputs split(Message in, Config c, NodeHost<Config> host) throws NodeError {
    List<Pattern> patterns = patterns(c, in);
    checkMissing(in, c, patterns);
    List<Attachment> chosen = new ArrayList<>();
    for (Attachment a : in.attachments().values())
      if (patterns.isEmpty() || matches(patterns, a.name())) chosen.add(a);
    if (chosen.isEmpty()) {
      if ("error".equals(c.ifMissing())) throw new NodeError("The message has no attachment to split.");
      host.log().info("No attachment to split: nothing sent.");
      return Outputs.none();
    }
    // all taken off once, then one put back for each part: taking the others off part by part
    // would take time by the square of their number
    Message bare = without(in, List.copyOf(in.attachments().keySet()));
    List<Message> parts = new ArrayList<>(chosen.size());
    for (int i = 0; i < chosen.size(); i++)
      parts.add(
          SplitParts.mark(
              bare.withAttachment(chosen.get(i)), in.id(), i, chosen.size(), "array", null));
    return Outputs.toAllAsRoomAllows("out", parts);
  }

  // names

  /** One entry of Names: the pieces between its wildcards, and how an error shows it. */
  record Pattern(List<String> pieces, String shown) {
    boolean matches(String name) {
      String first = pieces.getFirst();
      if (pieces.size() == 1) return name.equals(first);
      String last = pieces.getLast();
      if (name.length() < first.length() + last.length()
          || !name.startsWith(first)
          || !name.endsWith(last)) return false;
      int at = first.length();
      int end = name.length() - last.length();
      for (String p : pieces.subList(1, pieces.size() - 1)) {
        int found = name.indexOf(p, at);
        if (found < 0 || found + p.length() > end) return false;
        at = found + p.length();
      }
      return true;
    }
  }

  private static List<Pattern> patterns(Config c, Message in) throws NodeError {
    List<Pattern> out = new ArrayList<>();
    if (c.names() == null) return out;
    for (String entry : c.names()) if (!blank(entry)) out.add(pattern(entry.strip(), in));
    return out;
  }

  /**
   * One entry of Names for this message. Only a {@code *} written in the entry itself, outside its
   * templates, is a wildcard: one in a value from the message matches only itself, and one in a
   * path ({@code payload["a*b"]}) belongs to the path. A template ends where {@link Path#render}
   * ends it, at the first closing braces.
   */
  private static Pattern pattern(String entry, Message in) throws NodeError {
    List<String> pieces = new ArrayList<>();
    StringBuilder piece = new StringBuilder();
    boolean nothing = false;
    for (int i = 0; i < entry.length(); ) {
      int end = i + 1;
      if (entry.startsWith("\\{{", i)) end = i + 3;
      else if (entry.startsWith("{{", i)) {
        String close = entry.startsWith("{{{", i) ? "}}}" : "}}";
        int at = entry.indexOf(close, i + close.length());
        end = at < 0 ? entry.length() : at + close.length();
      } else if (entry.charAt(i) == '*') {
        pieces.add(piece.toString());
        piece.setLength(0);
        i++;
        continue;
      }
      String text = Path.render(entry.substring(i, end), in);
      nothing |= text.isEmpty();
      piece.append(text);
      i = end;
    }
    pieces.add(piece.toString());
    // with no id in the message, report-{{payload.id}}* would match every report, and a name to
    // keep would match none
    if (nothing)
      throw new NodeError(
          "The name '" + entry + "' in Names has a part that is empty for this message: nothing was done.");
    return new Pattern(pieces, Paths.shown(entry, in, String.join("*", pieces)));
  }

  private static boolean matches(List<Pattern> patterns, String name) {
    for (Pattern p : patterns) if (p.matches(name)) return true;
    return false;
  }

  private static void checkMissing(Message in, Config c, List<Pattern> patterns) throws NodeError {
    if (!"error".equals(c.ifMissing())) return;
    for (Pattern p : patterns) {
      boolean found = false;
      for (String n : in.attachments().keySet()) if (found = p.matches(n)) break;
      if (!found) throw missing(in, p.shown());
    }
  }

  /** The attachment a field names, or the message's only one when the field is empty. */
  private static Attachment one(Message in, String field, String label, String work)
      throws NodeError {
    Map<String, Attachment> all = in.attachments();
    if (!blank(field)) {
      String name = Path.render(field, in).strip();
      if (name.isEmpty())
        throw new NodeError(
            label + " is '" + field.strip() + "', which gives nothing for this message.");
      Attachment a = all.get(name);
      if (a == null) throw missing(in, Paths.shown(field, in, name));
      return a;
    }
    if (all.isEmpty()) throw new NodeError("The message has no attachment to " + work + ".");
    if (all.size() > 1)
      throw new NodeError(
          "The message has " + all.size() + " attachments (" + names(all) + "): name one in " + label + ".");
    return all.values().iterator().next();
  }

  private static NodeError missing(Message in, String name) {
    Map<String, Attachment> all = in.attachments();
    return new NodeError(
        "The message has no attachment named '"
            + shownName(name)
            + "' ("
            + (all.isEmpty() ? "it has none" : "it has: " + names(all))
            + ").");
  }

  private static String names(Map<String, Attachment> all) {
    List<String> shown = all.keySet().stream().limit(NAMES_SHOWN).map(Attachments::shownName).toList();
    int more = all.size() - shown.size();
    return String.join(", ", shown) + (more > 0 ? " and " + Sizes.count(more) + " more" : "");
  }

  // shared

  /** Reserves the working memory of one message's work, waiting for it; refused in words. */
  private static MemoryLease reserve(NodeHost<Config> host, String work, long bytes)
      throws NodeError {
    try {
      return WorkWait.reserve(host.memory(), bytes, HINT);
    } catch (Overloaded e) {
      throw new NodeError(
          "Attachments cannot "
              + work
              + " now: it needs "
              + Sizes.words(bytes)
              + " of working memory. "
              + e.getMessage(),
          e);
    }
  }

  private static String about(Attachment a) {
    return "'" + shownName(a.name()) + "' (" + Sizes.words(a.size()) + ")";
  }

  private static String text(String at, String s) {
    return "the text at " + at + " (" + Sizes.count(s.length()) + " characters)";
  }

  private static String as(Config c) throws NodeError {
    String as = blank(c.as()) ? "text" : c.as();
    if (!List.of("text", "json", "base64").contains(as)) throw new NodeError("Unknown choice for As: " + as);
    return as;
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String op = blank(c.operation()) ? "rename" : c.operation();
    switch (op) {
      case "rename" -> {
        if (blank(c.to()) && blank(c.contentType()))
          problems.add(Problem.error("to", "Give a new name in To, a Content type, or both."));
        template("from", c.from(), problems);
        template("to", c.to(), problems);
        template("contentType", c.contentType(), problems);
        fixedName("to", c.to(), problems);
        choice("ifNameExists", c.ifNameExists(), List.of("error", "replace"), problems);
      }
      case "remove" -> {
        choice("which", c.which(), List.of("names", "all", "all-except"), problems);
        if (!"all".equals(c.which()) && (c.names() == null || c.names().stream().allMatch(Attachments::blank)))
          problems.add(Problem.error("names", "List at least one name, or set Remove to all."));
        names(c, problems);
      }
      case "to-attachment" -> {
        if (!blank(c.valueAt())) Paths.checkPath("valueAt", c.valueAt(), problems);
        if (blank(c.name())) problems.add(Problem.error("name", "The new attachment needs a name."));
        fixedName("name", c.name(), problems);
        choice("ifNameExists", c.ifNameExists(), List.of("error", "replace"), problems);
        template("name", c.name(), problems);
        template("contentType", c.contentType(), problems);
        choice("as", c.as(), List.of("text", "json", "base64"), problems);
      }
      case "to-payload" -> {
        template("name", c.name(), problems);
        choice("as", c.as(), List.of("text", "json", "base64"), problems);
        into(c, problems);
        if (c.sizeLimitMib() != null && (c.sizeLimitMib() < 1 || c.sizeLimitMib() > MAX_SIZE_MIB))
          problems.add(Problem.error("sizeLimitMib", "The size limit is 1 to 256 MB."));
        else
          Capacity.check(
              problems, draft, "sizeLimitMib", "The size limit",
              (c.sizeLimitMib() == null ? DEFAULT_SIZE_MIB : c.sizeLimitMib()) * Sizes.MIB);
      }
      case "list" -> into(c, problems);
      case "split" -> names(c, problems);
      default ->
          problems.add(Problem.error("operation", "Choose " + String.join(", ", OPERATIONS) + "."));
    }
    return problems;
  }

  private static void names(Config c, List<Problem> problems) {
    if (c.names() != null) for (String n : c.names()) template("names", n, problems);
    choice("ifMissing", c.ifMissing(), List.of("ignore", "error"), problems);
  }

  private static void into(Config c, List<Problem> problems) {
    if (blank(c.into())) return;
    Paths.checkPath("into", c.into(), problems);
    if (Path.isValid(c.into()) && !Path.parse(c.into()).root().equals("payload"))
      problems.add(Problem.error("into", "The result can only be written under payload."));
  }

  private static void template(String field, String text, List<Problem> problems) {
    if (text != null) Paths.checkTemplate(field, text, problems);
  }

  /** A new name with no template is the same for every message, so it is checked here too. */
  private static void fixedName(String field, String name, List<Problem> problems) {
    if (blank(name) || name.contains("{{")) return;
    String bad = badName(name);
    if (bad != null) problems.add(Problem.error(field, "This name cannot be used: " + bad + "."));
  }

  private static void choice(String field, String value, List<String> allowed, List<Problem> problems) {
    if (!blank(value) && !allowed.contains(value))
      problems.add(Problem.error(field, "Choose " + String.join(" or ", allowed) + "."));
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
