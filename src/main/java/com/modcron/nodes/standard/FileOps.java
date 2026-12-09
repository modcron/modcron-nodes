// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.FilePage;
import com.modcron.node.FileRef;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.NotWhenSimulating;
import com.modcron.node.Outputs;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "file",
    name = "File",
    category = "general",
    icon = "file",
    simulateSafe = true,
    description =
        "Renames, moves, copies or deletes a file, or lists a folder, in the server's file areas."
            + " Files are named by an area and a path, such as files:in/a.csv, or by a whole path"
            + " from the root where the server allows any path; a path may come from the message"
            + " with {{...}} and is checked when it is used: one leading out of its area with '..',"
            + " an absolute path where the server does not allow it, and a link that leads out are"
            + " refused in words. 'move' renames a file or moves it to another folder or area"
            + " (a folder moves with what is in it, within one disk); 'copy' makes a second file,"
            + " reading and writing in pieces, so a file of any size is copied in little memory (a"
            + " folder is not copied); 'delete' removes one file or one empty folder, never a folder"
            + " with things in it; 'list' lists a folder's names, sizes and times, at most 'Most"
            + " entries' (up to 1,000) from 'After'. If the target exists: 'fail' (the default)"
            + " changes nothing and goes to the error output, saying so; 'number' keeps both,"
            + " naming the new file 'a (1).csv', 'a (2).csv'; 'replace' puts the new file in place of the old"
            + " (the old one is moved aside first and comes back if it fails; see its help), never"
            + " onto the same file."
            + " A folder is not copied. A file a stream is writing cannot be moved, copied or deleted, and"
            + " nothing is copied onto it: it fails in words, naming the writer; wait for the"
            + " writer's 'ended'. A copy is whole or not at all. The message goes on by 'out'"
            + " with payload.file = {area, path, size, operation, from}: the file as it is"
            + " afterwards (for delete, the one removed), operation 'moved', 'copied' or 'deleted'"
            + " and, for move and copy, 'from' the file it was; for list, payload.list = {area,"
            + " path, entries: [{name, kind, size, modified}], next} where 'next' is the name to"
            + " give 'After' for the next page (null at the end). Simulate changes nothing: the"
            + " message goes on with"
            + " payload.file.simulated = true and operation 'move', 'copy' or 'delete', after"
            + " the same checks, naming the path it would use; list lists as usual. Every failure"
            + " goes to the error output in words, naming the file.")
public class FileOps implements ProcessNode<FileOps.Config> {
  static final int MAX_ENTRIES = 1_000;
  static final int DEFAULT_ENTRIES = 100;
  static final int NUMBER_TRIES = 1_000;
  private static final List<String> OPERATIONS = List.of("move", "copy", "delete", "list");
  private static final List<String> IF_EXISTS = List.of("fail", "number", "replace");

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {"move", "copy", "delete", "list"},
              defaultValue = "\"move\"",
              help =
                  "move: rename a file or move it to another folder or area. copy: make a second"
                      + " file. delete: remove a file or an empty folder (never one with things in"
                      + " it). list: the names, sizes and times in a folder.")
          String operation,
      @Field(
              label = "File",
              kind = FieldKind.FILE,
              required = true,
              templates = true,
              help =
                  "The file or folder to work on: an area and a path, such as files:in/a.csv; a"
                      + " whole path from the root, such as /mnt/x/a.csv, where the server allows"
                      + " any path. For list, the folder. The path may contain {{path}} templates,"
                      + " such as files:in/{{payload.name}}; it is checked when it is used, and one"
                      + " leading out of the area goes to the error output.")
          String file,
      @Field(
              label = "To",
              kind = FieldKind.FILE,
              templates = true,
              showWhen = "operation=move|copy",
              help =
                  "Where it goes, the whole new name: files:archive/a.csv. To rename a file, give"
                      + " the same folder and a new name. A file may go to another area this flow"
                      + " may use. It must name a file, not a folder.")
          String to,
      @Field(
              label = "If the target exists",
              kind = FieldKind.SELECT,
              options = {"fail", "number", "replace"},
              defaultValue = "\"fail\"",
              showWhen = "operation=move|copy",
              help =
                  "fail: nothing is changed and the message goes to the error output. number:"
                      + " keep both; the new file is called 'a (1).csv', or the next number free."
                      + " The payload says the path used. replace: the file there is replaced by"
                      + " the new one. The old file is moved aside first, then the new one comes in;"
                      + " if that fails the old one is put back. For a moment there is no file at"
                      + " the name, so a reader then finds none; if something takes the name in that"
                      + " moment, or the server stops, the old file is kept beside it as"
                      + " '.name.(number).replaced' (a failure names it). Never onto the same file,"
                      + " a folder or a file a stream is writing, and a folder never replaces a"
                      + " file.")
          String ifExists,
      @Field(
              label = "Make folders",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              showWhen = "operation=move|copy",
              help =
                  "Makes the folders of the target that do not exist. Off: a missing folder sends"
                      + " the message to the error output.")
          Boolean makeFolders,
      @Field(
              label = "Most entries",
              kind = FieldKind.NUMBER,
              defaultValue = "100",
              showWhen = "operation=list",
              help =
                  "The most names one list gives (1 to 1,000). More are left for 'After': 'next' in"
                      + " the payload says where to go on.")
          Integer maxEntries,
      @Field(
              label = "After",
              kind = FieldKind.TEXT,
              templates = true,
              showWhen = "operation=list",
              help =
                  "List the names after this one, in name order (the 'next' of an earlier list)."
                      + " Empty: from the start.")
          String after) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = c.operation() == null ? "move" : c.operation();
    FileRef src = FileNodes.file(host, c.file(), in);
    return switch (op) {
      case "list" -> list(in, host, c, src);
      case "delete" -> delete(in, host, src);
      case "copy" -> transfer(in, host, c, src, false);
      default -> transfer(in, host, c, src, true);
    };
  }

  // ---------------------------------------------------------------- delete

  private Outputs delete(Message in, NodeHost<Config> host, FileRef f) throws NodeError {
    if (f.path().isEmpty()) throw new NodeError("The area " + f.area() + " itself is not deleted.");
    if (!f.exists()) throw new NodeError("There is no file " + f.text() + " to delete.");
    long size = f.size();
    if (f.isDirectory()) {
      FilePage page = f.list(null, 1);
      if (!page.entries().isEmpty())
        throw new NodeError(
            "The folder "
                + f.text()
                + " is not empty, so it is not deleted: this node deletes a file or an empty"
                + " folder, never a folder with things in it.");
    }
    ObjectNode result = host.json().objectNode();
    FileNodes.where(result, f);
    result.put("size", size);
    try {
      f.delete();
      result.put("operation", "deleted");
    } catch (NotWhenSimulating e) {
      result.put("operation", "delete");
      result.put("simulated", true);
      host.log().info("Simulated: would delete " + f.text() + ".");
    }
    return Outputs.to("out", withKey(in, "file", result, host));
  }

  // ---------------------------------------------------------------- move and copy

  private Outputs transfer(Message in, NodeHost<Config> host, Config c, FileRef src, boolean move)
      throws NodeError {
    String verb = move ? "move" : "copy";
    String ifExists = c.ifExists() == null ? "fail" : c.ifExists();
    if (src.path().isEmpty())
      throw new NodeError("The area " + src.area() + " itself is not " + verb + (move ? "d." : "ied."));
    if (c.to() == null || c.to().isBlank())
      throw new NodeError("No target given: To names where the file " + verb + "s to.");
    FileRef to = FileNodes.file(host, c.to(), in);
    if (to.path().isEmpty())
      throw new NodeError("To names the area " + to.area() + " itself: name a file in it.");
    if (!src.exists()) throw new NodeError("There is no file " + src.text() + " to " + verb + ".");
    boolean folder = src.isDirectory();
    if (!move && folder)
      throw new NodeError(
          src.text()
              + " is a folder: this node copies files, not folders. Copy its files one by one"
              + " (list the folder first), or move the folder.");
    boolean same = src.sameFile(to); // also through a link, or areas that overlap
    if (same && !(!move && "number".equals(ifExists)))
      throw new NodeError(
          "From and To are the same file, " + src.text() + ": it is not " + verb + (move ? "d" : "ied")
              + " onto itself. Nothing was changed.");
    if (move && folder && to.text().startsWith(src.text() + "/"))
      throw new NodeError("The folder " + src.text() + " is not moved into itself (" + to.text() + ").");
    if (Boolean.FALSE.equals(c.makeFolders())) checkFolder(host, to);
    long size = src.size();

    // the name to use, and whether it takes the place of a file
    FileRef target = to;
    boolean replace = false;
    if (to.exists()) {
      if ("number".equals(ifExists)) target = nextFree(host, to);
      else if ("replace".equals(ifExists)) {
        if (to.isDirectory())
          throw new NodeError(
              to.text() + " is a folder, so " + src.text() + " cannot replace it. Nothing was changed.");
        if (folder)
          throw new NodeError(
              "The folder "
                  + src.text()
                  + " does not replace "
                  + to.text()
                  + ", which is a file. Nothing was changed.");
        replace = true;
      } else
        throw new NodeError(
            "A file named "
                + to.text()
                + " exists already, so "
                + src.text()
                + " is not "
                + verb
                + (move ? "d" : "ied")
                + " there; choose another name, add a number (If the target exists) or delete it"
                + " first. Nothing was changed.");
    }

    ObjectNode result = host.json().objectNode();
    ObjectNode from = host.json().objectNode();
    FileNodes.where(from, src);
    try {
      if (replace) {
        replaceTarget(host, src, to, move);
      } else if (move) {
        FileRef used = doMove(host, src, target, to, "number".equals(ifExists));
        target = used;
      } else {
        target = doCopy(host, src, target, to, "number".equals(ifExists));
      }
      result.put("operation", move ? "moved" : "copied");
    } catch (NotWhenSimulating e) {
      result.put("operation", verb);
      result.put("simulated", true);
      host.log()
          .info(
              "Simulated: would "
                  + verb
                  + " "
                  + src.text()
                  + " to "
                  + target.text()
                  + ".");
    }
    FileNodes.where(result, target);
    result.put("size", size);
    result.set("from", from);
    return Outputs.to("out", withKey(in, "file", result, host));
  }

  /**
   * Puts src in place of the file at to, whole or not at all: the old file is moved aside first
   * (refused in words while a stream writes it), the new one moved or copied in, and the old one
   * put back if that fails. Simulating stops at the first step, before anything is changed.
   */
  private static void replaceTarget(
      NodeHost<Config> host, FileRef src, FileRef to, boolean move) throws NodeError {
    String path = to.path();
    int slash = path.lastIndexOf('/');
    String folder = slash < 0 ? "" : path.substring(0, slash + 1);
    FileRef aside =
        host.files()
            .file(
                to.area(),
                folder + "." + path.substring(slash + 1) + "." + Long.toHexString(System.nanoTime())
                    + ".replaced");
    to.moveTo(aside); // refused while a stream writes the old file; NotWhenSimulating stops here
    try {
      if (move) src.moveTo(to);
      else src.copyTo(to);
    } catch (NodeError e) {
      try {
        aside.moveTo(to);
      } catch (NodeError back) {
        throw new NodeError(
            e.getMessage()
                + " The file that was at "
                + to.text()
                + " could not be put back ("
                + back.getMessage()
                + "); it is kept as "
                + aside.text()
                + ".");
      }
      throw new NodeError(e.getMessage() + " The old file is as it was.");
    }
    try {
      aside.delete();
    } catch (NodeError e) {
      host.log().warn("The replaced file is kept as " + aside.text() + ": " + e.getMessage());
    }
  }

  private static FileRef doMove(
      NodeHost<Config> host,
      FileRef src,
      FileRef to,
      FileRef named,
      boolean number)
      throws NodeError {
    if (!number) {
      src.moveTo(to);
      return to;
    }
    FileRef at = to;
    for (int i = 0; i < NUMBER_TRIES; i++) {
      try {
        src.moveTo(at);
        return at;
      } catch (NotWhenSimulating e) {
        throw e;
      } catch (NodeError e) {
        if (!at.exists()) throw e; // not because the name was taken (meanwhile): say what it was
        at = numbered(host, named, i + 1);
      }
    }
    throw tooMany(to);
  }

  private static FileRef doCopy(
      NodeHost<Config> host, FileRef src, FileRef to, FileRef named, boolean number)
      throws NodeError {
    if (!number) {
      src.copyTo(to);
      return to;
    }
    FileRef at = to;
    for (int i = 0; i < NUMBER_TRIES; i++) {
      try {
        src.copyTo(at);
        return at;
      } catch (NotWhenSimulating e) {
        throw e;
      } catch (NodeError e) {
        if (!at.exists()) throw e;
        at = numbered(host, named, i + 1);
      }
    }
    throw tooMany(to);
  }

  private static FileRef nextFree(NodeHost<Config> host, FileRef to) throws NodeError {
    for (int i = 1; i <= NUMBER_TRIES; i++) {
      FileRef at = numbered(host, to, i);
      if (!at.exists()) return at;
    }
    throw tooMany(to);
  }

  private static NodeError tooMany(FileRef to) {
    return new NodeError(
        "There are files " + to.text() + " and its numbered names up to (" + NUMBER_TRIES
            + ") already: nothing was done. Clear some out, or choose another name.");
  }

  /** a.csv, 2 → a (2).csv; a name with no extension, or only a leading dot, gets it at the end. */
  private static FileRef numbered(NodeHost<?> host, FileRef to, int n) throws NodeError {
    String path = to.path();
    int slash = path.lastIndexOf('/');
    String folder = slash < 0 ? "" : path.substring(0, slash + 1);
    String name = path.substring(slash + 1);
    int dot = name.lastIndexOf('.');
    String numbered =
        dot > 0 ? name.substring(0, dot) + " (" + n + ")" + name.substring(dot) : name + " (" + n + ")";
    return host.files().file(to.area(), folder + numbered);
  }

  private static void checkFolder(NodeHost<Config> host, FileRef to) throws NodeError {
    String parent = FileNodes.parentFolder(to);
    if (parent == null) return;
    FileRef folder = host.files().file(to.area(), parent);
    if (!folder.isDirectory())
      throw new NodeError(
          "There is no folder "
              + folder.text()
              + " to put "
              + to.text()
              + " in, and Make folders is off.");
  }

  // ---------------------------------------------------------------- list

  private Outputs list(Message in, NodeHost<Config> host, Config c, FileRef folder)
      throws NodeError {
    int max = c.maxEntries() == null ? DEFAULT_ENTRIES : c.maxEntries();
    if (max < 1 || max > MAX_ENTRIES)
      throw new NodeError(
          "Most entries is 1 to " + Sizes.count(MAX_ENTRIES) + ", not " + max + ".");
    if (!folder.exists()) throw new NodeError("There is no folder " + folder.text() + " to list.");
    if (!folder.isDirectory()) throw new NodeError(folder.text() + " is a file, not a folder.");
    String after = null;
    if (c.after() != null && !c.after().isEmpty()) {
      try {
        after = com.modcron.node.Path.render(c.after(), in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("After: " + e.getMessage(), e);
      }
      if (after.isEmpty()) after = null;
    }
    FilePage page = folder.list(after, max);
    ArrayNode entries = host.json().arrayNode();
    for (FileRef e : page.entries()) {
      ObjectNode o = host.json().objectNode();
      boolean dir = e.isDirectory();
      o.put("name", FileNodes.name(e));
      o.put("kind", dir ? "folder" : "file");
      o.put("size", dir ? 0 : e.size());
      Instant m = e.modified();
      if (m == null) o.putNull("modified");
      else o.put("modified", m.toString());
      entries.add(o);
    }
    ObjectNode result = host.json().objectNode();
    FileNodes.where(result, folder);
    result.set("entries", entries);
    if (page.next() == null) result.putNull("next");
    else result.put("next", page.next());
    return Outputs.to("out", withKey(in, "list", result, host));
  }

  private static Message withKey(Message in, String key, ObjectNode value, NodeHost<?> host) {
    if (in.payload() == null || !in.payload().isObject())
      return in.withPayload(host.json().objectNode().set(key, value));
    return com.modcron.node.Path.parse("payload." + key).write(in, value);
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.file() != null) Paths.checkTemplate("file", c.file(), problems);
    if (c.to() != null) Paths.checkTemplate("to", c.to(), problems);
    if (c.after() != null) Paths.checkTemplate("after", c.after(), problems);
    String op = c.operation() == null ? "move" : c.operation();
    if (!OPERATIONS.contains(op))
      problems.add(Problem.error("operation", "Choose move, copy, delete or list."));
    if ((op.equals("move") || op.equals("copy")) && (c.to() == null || c.to().isBlank()))
      problems.add(Problem.error("to", "Say where the file goes."));
    if (c.ifExists() != null && !IF_EXISTS.contains(c.ifExists()))
      problems.add(Problem.error("ifExists", "Choose fail, number or replace."));
    if (c.maxEntries() != null && (c.maxEntries() < 1 || c.maxEntries() > MAX_ENTRIES))
      problems.add(
          Problem.error("maxEntries", "Most entries is 1 to " + Sizes.count(MAX_ENTRIES) + "."));
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
