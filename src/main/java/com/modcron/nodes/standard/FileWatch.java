// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.FileChange;
import com.modcron.node.FileRef;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.WatchOptions;
import java.nio.file.FileSystems;
import java.nio.file.PathMatcher;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.PatternSyntaxException;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "file-watch",
    name = "File Watch",
    category = "triggers",
    icon = "folder-open",
    description =
        
        """
        Sends a message for each new, changed or deleted file in a folder named by an area and a \
        path, such as `files:in`, or by a whole path from the root, such as `/mnt/x/in`, where the\
         server allows any path. Each change is one message, in the order the changes were seen, \
        never merged. To read the file, wire this node to File Read: its File defaults to \
        `{{payload.file}}`, so with no settings it reads the file of each change.

        ## Output

        Each change is one message with the payload `{area, path, file, kind, size, modified, at}`:

        - `file` is the reference to read it by (`area:path`, or the whole path, which has no \
        area: then the payload has no area and `path` is the whole path);
        - `kind` is new, changed or deleted (also the message's tag);
        - `size` and `modified` are the file's when the change was seen (empty for a deleted file);
        - `at` is when the change was seen.

        A deleted file has nothing to read, so a flow that reports deleted files tells them apart \
        by the tag (Router).

        A new or changed file is reported once it has stopped changing for the settle time, so a \
        big copy or an upload is not reported half-written; a deleted file is reported at once.

        ## Settings

        Name pattern (a glob such as `*.csv`, matched on the file name, upper and lower case being\
         different) keeps only matching files; Include subfolders watches the whole tree. Only \
        files are reported, not folders; symbolic links are not followed.

        ## Limits

        - A folder with more than 100,000 files is watched only as far as its first 100,000, and \
        the node's log says so.
        - A change that comes while the flow is backed up is dropped, not sent later: the node's \
        log and alarm say so.

        ## Errors

        A folder that does not exist or is not a folder is an error in the draft check where the \
        area is wrong, and otherwise the node's alarm says so when it starts, and nothing is \
        watched until it is deployed again.

        If the folder itself is removed, nothing more is reported until it exists again and the \
        node is restarted (disable and enable).

        ## Good to know

        - What is in the folder when the node starts is not reported. Changes made while the node \
        is disabled or being deployed, or while the server is stopped, are not reported either: \
        after an enable or a start, only what happens from then on is.
        - The system tells the node of changes where it can; where it cannot (the system's limit \
        of watches is reached, or a network drive such as NFS or SMB, where changes made on \
        another machine are not told), the folder is looked at every Poll every seconds instead, \
        which is slower, and the node's log says so once, naming the reason.
        - The watch ends when the trigger stops (disable, deploy, shutdown), which closes it; \
        nothing is left running.""")
public class FileWatch implements TriggerNode<FileWatch.Config> {

  /** What the settle and poll settings mean, as the window shows it. */
  static final String SETTLE_HELP =
      "How long a new or changed file must stay unchanged (size and time) before it is reported,"
          + " in seconds (at least 0.1, default 2). A file being written or copied is reported"
          + " once, after it stops changing; raise it for slow uploads.";

  static final String POLL_HELP =
      "Only where the system cannot tell of changes (its limit of watches reached, or a network"
          + " drive such as NFS or SMB): the folder is looked at this often, in seconds (at least"
          + " 1, default 10), so a change can take this long to be seen. The node's log says when"
          + " that is so.";

  public record Config(
      @Field(
              label = "Folder",
              kind = FieldKind.FILE,
              required = true,
              help =
                  """
                  The folder to watch: an area and a path, such as files:in; a whole path from the\
                   root, such as /mnt/x/in, where the server allows any path.

                  A folder, not a file. It must exist when the node starts; if it does not, or is \
                  a file, the node's alarm says so and nothing is watched.

                  Only one folder; no templates (a trigger has no message).""")
          String folder,
      @Field(
              label = "Report new files",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              help =
                  "A file that appears (created, or moved or copied in) is reported once it has"
                      + " settled, as kind new.")
          Boolean reportNew,
      @Field(
              label = "Report changed files",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              help =
                  "A file whose content or time changed is reported once it has settled, as kind"
                      + " changed.")
          Boolean reportChanged,
      @Field(
              label = "Report deleted files",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "A file that is gone is reported at once, as kind deleted, with no size or"
                      + " modified time. A file moved out counts as deleted.")
          Boolean reportDeleted,
      @Field(
              label = "Include subfolders",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "On: the files in all the folders below it too (path is then the file's path"
                      + " from the area, subfolders included). Off: only the folder itself.")
          Boolean recursive,
      @Field(
              label = "Name pattern",
              kind = FieldKind.TEXT,
              help =
                  "Optional. A glob matched on the file's name (not its folder): *.csv,"
                      + " report-?.txt, *.{csv,tsv}. Upper and lower case are different. Empty: every file.")
          String pattern,
      @Field(
              label = "Settle (s)",
              kind = FieldKind.NUMBER,
              defaultValue = "2",
              help =
                  """
                  How long a new or changed file must stay unchanged (size and time) before it is \
                  reported, in seconds (at least 0.1, default 2).

                  A file being written or copied is reported once, after it stops changing; raise \
                  it for slow uploads.""")
          Double settleSeconds,
      @Field(
              label = "Poll every (s)",
              kind = FieldKind.NUMBER,
              defaultValue = "10",
              help =
                  """
                  Only where the system cannot tell of changes (its limit of watches reached, or a\
                   network drive such as NFS or SMB): the folder is looked at this often, in \
                  seconds (at least 1, default 10), so a change can take this long to be seen.

                  The node's log says when that is so.""")
          Double pollSeconds) {}

  static final String NEW = "new";
  static final String CHANGED = "changed";
  static final String DELETED = "deleted";

  private Registration registration;

  @Override
  public void start(TriggerHost<Config> host) throws NodeError {
    Config c = host.config();
    FileRef folder = host.files().file(c.folder());
    String problem = folderProblem(folder);
    if (problem != null) {
      host.log().warn(problem);
      host.alarm(problem);
      return;
    }
    Set<String> kinds = reported(c);
    PathMatcher glob = matcher(c.pattern());
    WatchOptions options =
        new WatchOptions(
            Boolean.TRUE.equals(c.recursive()),
            seconds(c.settleSeconds(), 2),
            seconds(c.pollSeconds(), 10));
    registration = host.fileWatch().watch(folder, options, change -> on(host, change, kinds, glob));
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    Registration r = registration;
    registration = null;
    if (r != null) r.close();
  }

  /** Why the folder cannot be watched, in words; null if it can. */
  private static String folderProblem(FileRef folder) throws NodeError {
    if (!folder.exists())
      return "There is no folder "
          + folder.text()
          + ", so nothing is watched. Create it, then disable and enable this node.";
    if (!folder.isDirectory())
      return folder.text() + " is a file, not a folder, so nothing is watched.";
    return null;
  }

  private void on(
      TriggerHost<Config> host, FileChange change, Set<String> kinds, PathMatcher glob) {
    String kind = kindOf(change.kind());
    if (!kinds.contains(kind)) return;
    if (glob != null && !glob.matches(java.nio.file.Path.of(FileNodes.name(change.file())))) return;
    ObjectNode p = host.json().objectNode();
    FileRef f = change.file();
    FileNodes.where(p, f);
    p.put("file", f.text());
    p.put("kind", kind);
    if (change.kind() == FileChange.Kind.DELETED) {
      p.putNull("size");
      p.putNull("modified");
    } else {
      try {
        var modified = f.modified();
        p.put("size", f.size());
        if (modified == null) p.putNull("modified");
        else p.put("modified", modified.toString());
      } catch (NodeError e) {
        // gone or unreadable by now: the change is still told; a deleted change follows if it
        // was deleted
        p.putNull("size");
        p.putNull("modified");
      }
    }
    p.put("at", change.at().toString());
    try {
      host.emit("out", host.newMessage(p).withTags(Set.of(kind)));
    } catch (TriggerDisabled e) {
      // a disabled trigger reports nothing
    }
  }

  static String kindOf(FileChange.Kind k) {
    return switch (k) {
      case CREATED -> NEW;
      case CHANGED -> CHANGED;
      case DELETED -> DELETED;
    };
  }

  static Set<String> reported(Config c) {
    Set<String> kinds = new java.util.HashSet<>();
    if (c.reportNew() == null || c.reportNew()) kinds.add(NEW);
    if (c.reportChanged() == null || c.reportChanged()) kinds.add(CHANGED);
    if (Boolean.TRUE.equals(c.reportDeleted())) kinds.add(DELETED);
    return kinds;
  }

  private static PathMatcher matcher(String pattern) {
    if (pattern == null || pattern.isBlank()) return null;
    return FileSystems.getDefault().getPathMatcher("glob:" + pattern.strip());
  }

  private static Duration seconds(Double s, double fallback) {
    return Duration.ofMillis(Math.round((s == null ? fallback : s) * 1000));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.folder() != null && !c.folder().isBlank()) {
      if (c.folder().contains("{{"))
        problems.add(
            Problem.error("folder", "The folder has no templates: write it as area:path."));
      else if (c.folder().indexOf(':') <= 0 && !FileNodes.wholePath(c.folder()))
        problems.add(
            Problem.error(
                "folder",
                "'" + c.folder() + "' does not name a file area: write it as area:path, such as"
                    + " files:in."));
    }
    if (reported(c).isEmpty())
      problems.add(
          Problem.error(
              "reportNew", "Choose at least one of new, changed and deleted files to report."));
    if (c.pattern() != null && !c.pattern().isBlank()) {
      String p = c.pattern().strip();
      if (p.contains("/"))
        problems.add(
            Problem.error(
                "pattern",
                "The name pattern is matched on the file's name, so it has no /: write *.csv, not"
                    + " in/*.csv."));
      else {
        try {
          matcher(p);
        } catch (PatternSyntaxException | UnsupportedOperationException e) {
          problems.add(
              Problem.error(
                  "pattern",
                  "Not a glob pattern (" + e.getMessage() + "). Examples: *.csv, report-?.txt,"
                      + " *.{csv,tsv}."));
        }
      }
    }
    if (c.settleSeconds() != null && !(c.settleSeconds() >= 0.1))
      problems.add(Problem.error("settleSeconds", "Settle is at least 0.1 seconds."));
    if (c.pollSeconds() != null && !(c.pollSeconds() >= 1))
      problems.add(Problem.error("pollSeconds", "Poll every is at least 1 second."));
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    // each message carries the kind of change it tells of, among those reported
    java.util.List<com.modcron.node.Fact> adds = new java.util.ArrayList<>();
    for (String kind : reported(c)) adds.add(com.modcron.node.Fact.addsTag(kind));
    return com.modcron.node.Facts.of(adds);
  }
}
