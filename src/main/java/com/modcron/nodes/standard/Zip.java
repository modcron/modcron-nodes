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
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.PatternSyntaxException;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "zip",
    name = "Zip",
    category = "general",
    icon = "file-zip",
    simulateSafe = true,
    description =
        """
        Packs and unpacks zip and gzip data, in memory, with no files written.

        ## What it does

        - 'zip' packs the attachments named in Files (all of them when empty), or the text at \
        Property, into one zip attachment called Archive name; Compression is 0 (stored) to 9.
        - 'unzip' turns a zip attachment into one attachment per entry (a folder shows only in \
        the names of the entries in it: nothing is written to disk, File Write does that), and \
        sets `payload.entries` to `[{name, size, modified}]`; Only entries matching is a glob.
        - 'gzip' and 'gunzip' take one attachment or text and give one (a gzip of several \
        members is read as one stream).

        ## Limits

        An archive past a limit is refused, and nothing is emitted. The limits: at most 10,000 \
        entries, 64 MiB for one entry, 32 MiB unpacked in all (Max unpacked size raises it to \
        256 MiB), and an entry may unpack to at most 100 times its packed size.

        What is unpacked counts against the server's memory for messages like any attachment: \
        a result the inboxes have no room for goes to the error output with the engine's words \
        (on a small server, two large results at once may not both fit in the inboxes: the \
        second is refused in words).

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        Anything past a limit goes to the error output in words, naming the entry and the \
        limit, and nothing is emitted.

        A name with '..', an absolute path or a drive letter, and an encrypted entry (there is \
        no password setting) are refused.

        ## Good to know

        It changes nothing outside the message, so it is safe to simulate.""")
public class Zip implements ProcessNode<Zip.Config> {
  static final String ZIP_TYPE = "application/zip";
  static final String GZIP_TYPE = "application/gzip";
  static final List<String> OPERATIONS = List.of("zip", "unzip", "gzip", "gunzip");
  static final int DEFAULT_LEVEL = 6;

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {"zip", "unzip", "gzip", "gunzip"},
              defaultValue = "\"zip\"",
              help =
                  "zip: pack attachments or text into one zip. unzip: a zip attachment becomes one"
                      + " attachment per entry. gzip: pack one attachment or text as gzip."
                      + " gunzip: unpack one gzip attachment.")
          String operation,
      @Field(
              label = "Files",
              kind = FieldKind.LIST,
              help =
                  "The names of the attachments to use.\n\n"
                  + "- zip: the ones to pack; empty (the default) packs all of the "
                  + "message's attachments (unless Property is set).\n"
                  + "- The others: the one attachment to read; empty takes the "
                  + "message's only attachment, and a message with several needs its "
                  + "name here.")
          List<String> files,
      @Field(
              label = "Property",
              kind = FieldKind.PATH,
              showWhen = "operation=zip|gzip|gunzip",
              help =
                  "A path in the payload, such as payload.text.\n\n"
                  + "- zip and gzip: the text there is packed (as UTF-8) instead of "
                  + "attachments.\n"
                  + "- gunzip: the result is put there as text (it must be valid "
                  + "UTF-8) instead of as an attachment.\n\n"
                  + "Empty (the default): attachments only.")
          String property,
      @Field(
              label = "Archive name",
              kind = FieldKind.TEXT,
              showWhen = "operation=zip",
              defaultValue = "\"archive.zip\"",
              help = "The name of the zip attachment made. Default archive.zip.")
          String archiveName,
      @Field(
              label = "Name for text",
              kind = FieldKind.TEXT,
              showWhen = "operation=zip|gzip",
              defaultValue = "\"data.txt\"",
              help =
                  "When the text at Property is packed: zip names the entry this, gzip names the"
                      + " attachment this followed by .gz. Default data.txt.")
          String textName,
      @Field(
              label = "Compression",
              kind = FieldKind.NUMBER,
              showWhen = "operation=zip|gzip",
              defaultValue = "6",
              help = "0 (stored, no compression) to 9 (smallest, slowest). Default 6.")
          Integer compression,
      @Field(
              label = "Only entries matching",
              kind = FieldKind.TEXT,
              showWhen = "operation=unzip",
              help =
                  "A glob on the entry names, such as *.csv or reports/**/*.pdf. A "
                  + "glob without a '/' matches the file name in any folder, so "
                  + "*.csv takes a.csv and in/b.csv.\n\n"
                  + "Empty (the default): every entry. Entries it leaves out still "
                  + "count against the limits.")
          String entriesMatching,
      @Field(
              label = "Max unpacked size (MiB)",
              kind = FieldKind.NUMBER,
              showWhen = "operation=unzip|gunzip",
              defaultValue = "32",
              help =
                  "The most everything unpacked may add up to, in MiB: 1 to 256, "
                  + "default 32. An archive that unpacks to more goes to the error "
                  + "output, naming this setting.\n\n"
                  + "The result is held in memory: on a 128 MB server a result over "
                  + "about 28 MiB is refused (in words), and the limit grows with "
                  + "the server's memory. One entry may not pass 64 MiB (and a small "
                  + "server's memory may refuse less: the error says so), and may "
                  + "not unpack to more than 100 times its packed size, whatever "
                  + "this is.")
          Integer maxUnpackedMib) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = c.operation() == null ? "zip" : c.operation();
    // What is built here is asked for first (working memory). The lease is left open: the result's
    // bytes stay counted until the engine has sent the message, then it gives the lease back.
    MemoryLease lease =
        new FirstReserve(host.memory(), "A lower Max unpacked size (MiB) asks for less.");
    return Outputs.to(
        "out",
        switch (op) {
          case "unzip" -> unzip(in, c, host, lease);
          case "gzip" -> gzip(in, c, lease);
          case "gunzip" -> gunzip(in, c, host, lease);
          default -> zip(in, c, host, lease);
        });
  }

  // ---------------------------------------------------------------- zip

  private static Message zip(Message in, Config c, NodeHost<Config> host, MemoryLease lease)
      throws NodeError {
    boolean text = !blank(c.property());
    LinkedHashMap<String, byte[]> items = new LinkedHashMap<>();
    List<String> used = new ArrayList<>();
    if (text) {
      items.put(blank(c.textName()) ? "data.txt" : c.textName().strip(), textAt(in, c.property()));
    } else {
      Map<String, Attachment> all = in.attachments();
      List<String> names = names(c);
      if (all.isEmpty())
        throw new NodeError(
            "The message has no attachment to zip. Read a file with File Read (as attachment)"
                + " first, or set Property to pack text.");
      if (names.isEmpty()) names = new ArrayList<>(all.keySet());
      for (String n : names) {
        Attachment a = all.get(n);
        if (a == null)
          throw new NodeError(
              "The message has no attachment named '"
                  + n
                  + "' ("
                  + "it has: "
                  + String.join(", ", all.keySet())
                  + ").");
        items.put(n, a.bytesDoNotModify());
        used.add(n);
      }
    }
    long input = 0;
    for (byte[] b : items.values()) input += b.length;
    long bound = packedBound(input, items.size());
    // the text as bytes (made above), the packed bytes while they are made, and the copy that
    // leaves, at the most: asked for in one go, so the server can give it alone
    lease.grow(
        (text ? MemoryEstimate.bytes(input) : 0) + Packing.copies(bound) * MemoryEstimate.bytes(bound));
    for (String n : items.keySet()) {
      String bad = Unpacking.badName(n);
      if (bad != null)
        throw new NodeError("'" + n + "' cannot be an entry name in a zip because " + bad + ".");
    }
    FileTime time = FileTime.from(host.now());
    int level = level(c);
    byte[] packed;
    try {
      packed =
          Packing.pack(
              bound,
              out -> {
                try (ZipOutputStream z = new ZipOutputStream(out, StandardCharsets.UTF_8)) {
                  z.setLevel(level);
                  for (var e : items.entrySet()) {
                    ZipEntry entry = new ZipEntry(e.getKey());
                    entry.setLastModifiedTime(time);
                    z.putNextEntry(entry);
                    z.write(e.getValue());
                    z.closeEntry();
                  }
                }
              });
    } catch (IOException e) {
      throw new NodeError("The zip could not be made: " + FileNodes.words(e), e);
    }
    String name = blank(c.archiveName()) ? "archive.zip" : c.archiveName().strip();
    Message out = in;
    for (String n : used) out = out.withoutAttachment(n);
    return out.withAttachment(lease.attachment(name, ZIP_TYPE, packed));
  }

  // ---------------------------------------------------------------- unzip

  private static Message unzip(
      Message in, Config c, NodeHost<Config> host, MemoryLease lease) throws NodeError {
    Attachment a = source(in, c, "unzip");
    ArrayNode list = host.json().arrayNode();
    Message[] out = {in.withoutAttachment(a.name())};
    try {
      Unpacking.unzip(
          a.bytesDoNotModify(),
          c.entriesMatching(),
          totalLimit(c),
          lease,
          host.memory().share(),
          e -> {
            if (out[0].attachments().containsKey(e.name()))
              throw new NodeError(
                  "The message already has an attachment named '"
                      + Unpacking.shown(e.name())
                      + "', as the zip has an entry: remove or rename one of them.");
            out[0] = out[0].withAttachment(e.attachment());
            ObjectNode o = list.addObject();
            o.put("name", e.name());
            o.put("size", e.size());
            if (e.modified() == null) o.putNull("modified");
            else o.put("modified", e.modified().toString());
          });
    } catch (NodeError e) {
      throw new NodeError(e.getMessage() + " (attachment " + Unpacking.shown(a.name()) + ")", e);
    }
    JsonNode p = in.payload();
    ObjectNode payload =
        p != null && p.isObject() ? ((ObjectNode) p).deepCopy() : list.objectNode();
    payload.set("entries", list);
    return out[0].withPayload(payload);
  }

  // ---------------------------------------------------------------- gzip

  private static Message gzip(Message in, Config c, MemoryLease lease) throws NodeError {
    byte[] data;
    String name;
    Message out = in;
    if (!blank(c.property())) {
      data = textAt(in, c.property());
      name = (blank(c.textName()) ? "data.txt" : c.textName().strip()) + ".gz";
    } else {
      Attachment a = source(in, c, "gzip");
      data = a.bytesDoNotModify();
      name = a.name() + ".gz";
      out = out.withoutAttachment(a.name());
    }
    long bound = packedBound(data.length, 1);
    // the text as bytes (made above), the packed bytes and the copy that leaves, in one go
    lease.grow(
        (blank(c.property()) ? 0 : MemoryEstimate.bytes(data.length))
            + Packing.copies(bound) * MemoryEstimate.bytes(bound));
    int level = level(c);
    byte[] packed;
    try {
      packed =
          Packing.pack(
              bound,
              sink -> {
                try (GZIPOutputStream z =
                    new GZIPOutputStream(sink) {
                      {
                        def.setLevel(level);
                      }
                    }) {
                  z.write(data);
                }
              });
    } catch (IOException e) {
      throw new NodeError("The gzip could not be made: " + FileNodes.words(e), e);
    }
    return out.withAttachment(lease.attachment(name, GZIP_TYPE, packed));
  }

  private static Message gunzip(
      Message in, Config c, NodeHost<Config> host, MemoryLease lease) throws NodeError {
    Attachment a = source(in, c, "gunzip");
    byte[] data;
    try {
      data = Unpacking.gunzip(a.bytesDoNotModify(), totalLimit(c), lease);
    } catch (NodeError e) {
      throw new NodeError(e.getMessage() + " (attachment " + a.name() + ")", e);
    }
    Message out = in.withoutAttachment(a.name());
    if (!blank(c.property())) {
      String text;
      lease.grow(MemoryEstimate.text(data.length));
      try {
        text =
            StandardCharsets.UTF_8
                .newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(data))
                .toString();
      } catch (CharacterCodingException e) {
        throw new NodeError(
            "The unpacked data of " + a.name() + " is not valid UTF-8 text, so it cannot be put at "
                + c.property().strip()
                + ": leave Property empty to get it as an attachment.",
            e);
      }
      return out.withValueAt(c.property().strip(), host.json().stringNode(text));
    }
    String name = a.name();
    name = name.endsWith(".gz") && name.length() > 3 ? name.substring(0, name.length() - 3)
        : name.endsWith(".gzip") && name.length() > 5 ? name.substring(0, name.length() - 5)
        : name + ".out";
    return out.withAttachment(lease.attachment(name, FileNodes.contentType(name), data));
  }

  // ---------------------------------------------------------------- shared

  /** The most that packing {@code input} bytes in {@code parts} pieces can give (deflate adds a little). */
  static long packedBound(long input, int parts) {
    return input + input / 1000 + 1024L * (parts + 1);
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  private static List<String> names(Config c) {
    List<String> out = new ArrayList<>();
    if (c.files() != null)
      for (String f : c.files()) if (!blank(f)) out.add(f.strip());
    return out;
  }

  /** The one attachment unzip, gzip and gunzip read: the one Files names, or the only one. */
  private static Attachment source(Message in, Config c, String op) throws NodeError {
    Map<String, Attachment> all = in.attachments();
    List<String> names = names(c);
    if (names.size() > 1)
      throw new NodeError(op + " reads one attachment, but Files names " + names.size() + ".");
    if (all.isEmpty())
      throw new NodeError(
          "The message has no attachment to "
              + op
              + ". Read a file with File Read (as attachment) first.");
    if (names.isEmpty()) {
      if (all.size() > 1)
        throw new NodeError(
            "The message has "
                + all.size()
                + " attachments ("
                + String.join(", ", all.keySet())
                + "): name the one to "
                + op
                + " in Files.");
      return all.values().iterator().next();
    }
    Attachment a = all.get(names.getFirst());
    if (a == null)
      throw new NodeError(
          "The message has no attachment named '"
              + names.getFirst()
              + "' (it has: "
              + String.join(", ", all.keySet())
              + ").");
    return a;
  }

  private static byte[] textAt(Message in, String property) throws NodeError {
    JsonNode v = in.valueAt(property.strip());
    if (v == null || v.isMissingNode() || v.isNull())
      throw new NodeError("There is no text at " + property.strip() + " in the message.");
    if (!v.isString())
      throw new NodeError(
          property.strip() + " is not text (it is " + v.getNodeType().name().toLowerCase() + ").");
    return v.asString().getBytes(StandardCharsets.UTF_8);
  }

  private static int level(Config c) {
    return c.compression() == null ? DEFAULT_LEVEL : c.compression();
  }

  static long totalLimit(Config c) {
    return (c.maxUnpackedMib() == null ? Unpacking.DEFAULT_TOTAL_MIB : c.maxUnpackedMib())
        * Sizes.MIB;
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.operation() != null && !OPERATIONS.contains(c.operation()))
      problems.add(Problem.error("operation", "Choose zip, unzip, gzip or gunzip."));
    if (!"zip".equals(c.operation() == null ? "zip" : c.operation()) && names(c).size() > 1)
      problems.add(Problem.error("files", "This operation reads one attachment: name at most one."));
    if (!blank(c.property())) {
      Paths.checkPath("property", c.property(), problems);
      if (!c.property().strip().equals("payload") && !c.property().strip().startsWith("payload."))
        problems.add(Problem.error("property", "Property is a path in the payload, such as payload.text."));
    }
    if (c.compression() != null && (c.compression() < 0 || c.compression() > 9))
      problems.add(Problem.error("compression", "Compression is 0 to 9."));
    if (c.maxUnpackedMib() != null
        && (c.maxUnpackedMib() < 1 || c.maxUnpackedMib() > Unpacking.MAX_TOTAL_MIB))
      problems.add(
          Problem.error("maxUnpackedMib", "Max unpacked size is 1 to " + Unpacking.MAX_TOTAL_MIB + " MiB."));
    else
      Capacity.check(
          problems, draft, "maxUnpackedMib", "Max unpacked size",
          (c.maxUnpackedMib() == null ? Unpacking.DEFAULT_TOTAL_MIB : c.maxUnpackedMib()) * Sizes.MIB);
    if (!blank(c.archiveName())) {
      String bad = Unpacking.badName(c.archiveName().strip());
      if (bad != null)
        problems.add(Problem.error("archiveName", "The archive name is refused because " + bad + "."));
    }
    if (!blank(c.textName())) {
      String bad = Unpacking.badName(c.textName().strip());
      if (bad != null)
        problems.add(Problem.error("textName", "The name is refused because " + bad + "."));
    }
    if (!blank(c.entriesMatching())) {
      try {
        Unpacking.glob(c.entriesMatching());
      } catch (PatternSyntaxException | UnsupportedOperationException e) {
        problems.add(Problem.error("entriesMatching", "This is not a valid glob: " + e.getMessage()));
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
