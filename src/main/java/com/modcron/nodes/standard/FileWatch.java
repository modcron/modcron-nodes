// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.FileChange;
import com.modcron.node.FileRef;
import com.modcron.node.NodeError;
import com.modcron.node.NodeInfo;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.WatchOptions;
import java.nio.file.FileSystems;
import java.nio.file.PathMatcher;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.PatternSyntaxException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "file-watch",
    name = "File Watch",
    category = "files",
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
        - When the flow is backed up, the server either makes File Watch wait for room (the \
        node after it holds as many messages as its inbox limit allows) or refuses a change, \
        which is then offered again every second; either way the changes wait and are sent \
        once the flow takes messages again, in order and once, and the node's alarm says how \
        many wait. At most 10,000 changes wait: past that a change is \
        dropped, and the node's log and alarm say so. A stop does not wait for the flow: a change \
        being handed to it at that moment may not arrive (the node's log says so), and the \
        changes still waiting (a deploy, disabling the node, a restart of the server) are kept \
        in the node's context, at most 1,000 changes or 256 KB, and sent first when it starts \
        again. Changes that are not kept are counted in the server log at the stop, and, when \
        the node's context has room for that count, the node's log and alarm say how many at the \
        next start; that alarm ends once a change seen since then is sent. A server that stops uncleanly (it crashes or is killed) keeps none.

        ## Errors

        A folder that does not exist or is not a folder is an error in the draft check where the \
        area is wrong, and otherwise the node's alarm says so when it starts, and nothing is \
        watched until it is deployed again.

        If the folder itself is removed, nothing more is reported until it exists again and the \
        node is restarted (disable and enable).

        ## Good to know

        - What is in the folder when the node starts is not reported. Changes made while the node \
        is disabled or being deployed, or while the server is stopped, are not reported either: \
        after an enable or a start, only what happens from then on is, after the changes that \
        were still waiting for the flow (see Limits).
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
    synchronized (lock) {
      stopping = false;
      paused = false;
      notKeptAlarm = null;
    }
    restore(host, kinds, glob);
    tryAgain = host.schedule().every(TRY_AGAIN, run -> tryAgain(host));
    Thread t = Thread.ofVirtual().name("file-watch-sender").unstarted(() -> sendAll(host));
    synchronized (lock) {
      sender = t;
    }
    t.start();
    registration = host.fileWatch().watch(folder, options, change -> on(host, change, kinds, glob));
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    Registration r = registration;
    registration = null;
    if (r != null) r.close();
    Registration t = tryAgain;
    tryAgain = null;
    if (t != null) t.close();
    Thread s;
    synchronized (lock) {
      stopping = true;
      s = sender;
      lock.notifyAll();
    }
    // A sender inside an emit waits for room in the flow (an inbox at its limit) for as long as
    // the flow is held: the interrupt ends that wait, and the engine then takes the message.
    if (s != null && s != Thread.currentThread()) {
      s.interrupt();
      try {
        s.join(STOP_WAIT.toMillis());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    synchronized (lock) {
      sender = null; // one still inside its emit leaves the rest alone when it returns
      List<Unsent> keep = new ArrayList<>(waiting);
      Unsent stuck = inFlight;
      if (stuck != null && !keep.isEmpty() && keep.get(0) == stuck) {
        // still inside its emit: the engine may yet take it, so it is not kept twice
        keep.remove(0);
        try {
          host.log()
              .warn(
                  "A change to "
                      + stuck.file().text()
                      + " was still being handed to the flow when the node stopped: it is not"
                      + " kept, and may not arrive.");
        } catch (RuntimeException stale) {
          // a stale host refuses: the node was replaced
        }
      }
      if (!keep.isEmpty()) save(host, keep);
      waiting.clear();
      inFlight = null;
      emitSince = null;
      dropped = 0;
      busyUp = false;
      busySince = null;
      notKeptAlarm = null; // the engine ends the alarm at a stop
    }
  }

  /** How long a stop waits for a change being handed to the flow. */
  static final Duration STOP_WAIT = Duration.ofSeconds(2);

  /** The node context key that keeps the changes still waiting when the node stops. */
  static final String WAITING_KEY = "waiting";

  /**
   * At most this many waiting changes are kept at a stop, and at most {@link #MOST_KEPT_BYTES} of
   * them, whichever comes first: context is one share for the whole server (4 MB on the smallest).
   */
  static final int MOST_KEPT = 1_000;

  /** At most 256 KB of kept changes as context counts them, a little left for the rest of it. */
  static final long MOST_KEPT_BYTES = 256 * 1024 - 1024;

  /**
   * Under the lock, at a stop: keeps these waiting changes in the node's context, so the next start
   * offers them again (the folder's new baseline counts their files as seen, so nothing else would
   * tell them). If the context cannot hold them all, as many of the oldest as it can, and the
   * node's log says how many were not kept.
   */
  private void save(TriggerHost<Config> host, List<Unsent> all) {
    // context is one share for the whole server: what one stopped node keeps stays small
    int keep = Math.min(all.size(), MOST_KEPT);
    boolean full = false;
    boolean saved = false;
    boolean replaced = false;
    while (keep > 0) {
      String rows = rows(all.subList(0, keep));
      if (cost(rows) > MOST_KEPT_BYTES) {
        // past the size bound: the oldest that fit, by the length of each row
        keep = fitting(all, keep, latin1(rows) ? 1 : 2);
        rows = rows(all.subList(0, keep));
      }
      ObjectNode v = host.json().objectNode();
      v.put("folder", host.config().folder());
      v.put("count", keep);
      v.put("changes", rows); // one text value (counted at about its length), not a tree
      v.put(NOT_KEPT, all.size() - keep);
      try {
        host.context(Context.Level.NODE).set(WAITING_KEY, v);
        saved = true;
        break;
      } catch (ContextFull refused) {
        full = true;
        keep /= 2;
      } catch (RuntimeException e) {
        keep = 0; // a stale host refuses: the node was replaced
        replaced = true;
      }
    }
    int lost = all.size() - keep;
    if (lost > 0 && !saved && !replaced) {
      // none kept: the count alone, so the next start still says how many were lost
      ObjectNode v = host.json().objectNode();
      v.put("folder", host.config().folder());
      v.put("count", 0);
      v.put("changes", "[]");
      v.put(NOT_KEPT, lost);
      try {
        host.context(Context.Level.NODE).set(WAITING_KEY, v);
        saved = true;
      } catch (RuntimeException e) {
        // the context has no room even for the count (or the node was replaced)
      }
    }
    if (lost > 0 && !replaced) serverLog(host, lost, full, saved);
    try {
      if (keep > 0)
        host.log()
            .info(
                count(keep)
                    + (keep == 1
                        ? " change waits for the flow: it is kept"
                        : " changes wait for the flow: they are kept")
                    + ", and offered again when the node starts.");
      if (lost > 0)
        host.log()
            .warn(
                count(lost)
                    + (lost == 1 ? " waiting change was" : " waiting changes were")
                    + " not kept over the stop, so "
                    + (lost == 1 ? "it is" : "they are")
                    + " not sent: "
                    + (full
                        ? "the node's context had no room."
                        : "more than this node keeps over a stop (at most 1,000 changes or 256 KB)."));
    } catch (RuntimeException stale) {
      // a stale host refuses: the node was replaced
    }
  }

  /** The key in the kept value that counts the waiting changes the stop did not keep. */
  static final String NOT_KEPT = "notKept";

  /** The server log: a stop's lost changes are told where they survive a restart. */
  private static final System.Logger SERVER_LOG = System.getLogger(FileWatch.class.getName());

  /** At a stop: the server log says how many waiting changes were not kept, and of which node. */
  private static void serverLog(TriggerHost<Config> host, int lost, boolean full, boolean saved) {
    String who;
    try {
      NodeInfo n = host.node();
      who =
          "File Watch '"
              + n.name()
              + "' (flow '"
              + n.flowName()
              + "' in namespace '"
              + n.namespaceName()
              + "')";
    } catch (RuntimeException e) {
      who = "File Watch";
    }
    SERVER_LOG.log(System.Logger.Level.WARNING, serverLine(who, lost, full, saved));
  }

  /** What the server log says at a stop about the waiting changes it did not keep. */
  static String serverLine(String who, int lost, boolean full, boolean saved) {
    return who
        + ": "
        + count(lost)
        + (lost == 1 ? " waiting change was" : " waiting changes were")
        + " not kept over the stop, so "
        + (lost == 1 ? "it is" : "they are")
        + " not sent: "
        + (full
            ? "the node's context had no room."
            : "more than the node keeps over a stop (at most 1,000 changes or 256 KB).")
        + (saved
            ? " The node says so when it starts."
            : " The node's context had no room for this count either, so only this line tells it.");
  }

  /** What the node's log and alarm say at the start about the changes the last stop did not keep. */
  static String notKeptWords(int n) {
    return count(n)
        + (n == 1 ? " change from before the stop was" : " changes from before the stop were")
        + " not kept";
  }

  /** Under the lock: a change seen since the start was sent; ends the alarm for those not kept. */
  private void notKeptSent(TriggerHost<Config> host) {
    if (notKeptAlarm == null) return;
    notKeptAlarm = null;
    if (busyUp) return; // the busy alarm stands in its place; it ends with it
    try {
      host.clearAlarm();
    } catch (TriggerDisabled e) {
      // a stale host refuses alarms: the node was replaced
    }
  }

  /** The changes as one JSON text: rows of [file, kind, size, modified, at]. */
  private static String rows(List<Unsent> changes) {
    var rows = Json.MAPPER.createArrayNode();
    for (Unsent u : changes) {
      var r = rows.addArray();
      r.add(u.file().text());
      r.add(u.kind());
      if (u.size() >= 0) r.add(u.size());
      else r.addNull();
      r.add(u.modified());
      r.add(u.at().toString());
    }
    return Json.MAPPER.writeValueAsString(rows);
  }

  /**
   * What context counts a text at, as the server measures it: a byte a character (two for a text
   * with a character past Latin-1), and a sixteenth over.
   */
  static long cost(String text) {
    long chars = latin1(text) ? text.length() : 2L * text.length();
    return chars + chars / 16;
  }

  private static boolean latin1(String s) {
    for (int i = 0; i < s.length(); i++) if (s.charAt(i) > 0xFF) return false;
    return true;
  }

  /** How many of the oldest changes, at most {@code most}, fit in {@link #MOST_KEPT_BYTES}. */
  private static int fitting(List<Unsent> all, int most, int bytesPerChar) {
    long chars = MOST_KEPT_BYTES * 16 / 17 / bytesPerChar;
    long used = 2; // [ ]
    int n = 0;
    while (n < most) {
      long row = rows(all.subList(n, n + 1)).length() - 2 + 1; // the row and its comma
      if (used + row > chars) break;
      used += row;
      n++;
    }
    return n;
  }

  /**
   * At a start: the changes kept by the last stop wait first, in their order, as they were seen.
   * Only those of the same folder, and of the kinds and names reported now.
   */
  private void restore(TriggerHost<Config> host, Set<String> kinds, PathMatcher glob) {
    Context ctx = host.context(Context.Level.NODE);
    JsonNode v = ctx.get(WAITING_KEY);
    if (v == null) return;
    ctx.delete(WAITING_KEY);
    int notKept = v.path(NOT_KEPT).asInt(0);
    if (notKept > 0) {
      String words = notKeptWords(notKept);
      host.log().warn(words + ".");
      synchronized (lock) {
        notKeptAlarm = words;
      }
      host.alarm(words);
    }
    if (!java.util.Objects.equals(v.path("folder").asString(null), host.config().folder())) {
      int n = v.path("count").asInt();
      host.log()
          .warn(
              count(n)
                  + (n == 1 ? " change kept from before was" : " changes kept from before were")
                  + " for another folder ("
                  + v.path("folder").asString("")
                  + ") and "
                  + (n == 1 ? "was" : "were")
                  + " not sent.");
      return;
    }
    synchronized (lock) {
      JsonNode rows;
      try {
        rows = Json.MAPPER.readTree(v.path("changes").asString("[]"));
      } catch (RuntimeException e) {
        host.log().warn("The changes kept from before could not be read, so they are not sent.");
        return;
      }
      for (JsonNode r : rows) {
        String kind = r.path(1).asString("");
        if (!kinds.contains(kind)) continue;
        FileRef f;
        try {
          f = host.files().file(r.path(0).asString(""));
        } catch (NodeError e) {
          host.log().warn("A change kept from before was not sent: " + e.getMessage());
          continue;
        }
        if (glob != null && !glob.matches(java.nio.file.Path.of(FileNodes.name(f)))) continue;
        Instant at;
        try {
          at = Instant.parse(r.path(4).asString(""));
        } catch (RuntimeException e) {
          at = host.now();
        }
        if (waiting.size() < MOST_WAITING)
          waiting.add(
              new Unsent(
                  f,
                  kind,
                  r.path(2).isNumber() ? r.path(2).asLong() : -1,
                  r.path(3).isString() ? r.path(3).asString() : null,
                  at,
                  true));
      }
      if (!waiting.isEmpty())
        host.log()
            .info(
                count(waiting.size())
                    + (waiting.size() == 1 ? " change" : " changes")
                    + " kept from before the node stopped: offered to the flow first.");
    }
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

  /**
   * A change the flow refused (the server holds as many message bytes as its memory allows), kept
   * to be sent again: what it said when it was seen, so it is sent as it was, once.
   */
  private record Unsent(
      FileRef file, String kind, long size, String modified, Instant at, boolean kept) {}

  /** At most this many changes wait for the flow; past that a change is dropped, and told. */
  static final int MOST_WAITING = 10_000;

  /** How often waiting changes are offered again while the flow refuses them. */
  static final Duration TRY_AGAIN = Duration.ofSeconds(1);

  /** The busy alarm's text is renewed at most this often (each raise writes an event). */
  static final Duration BUSY_ALARM_EVERY = Duration.ofSeconds(10);

  private static final DateTimeFormatter HH_MM =
      DateTimeFormatter.ofPattern("HH:mm").withZone(ZoneOffset.UTC);

  private final FlowBusy busy = new FlowBusy();

  // Changes not yet taken by the flow, oldest first, and the alarm that says so; under the lock.
  // The watch only adds to them; one sender thread hands them to the flow, outside the lock, so a
  // wait inside an emit never holds up the watch or a stop.
  private final Object lock = new Object();
  private final ArrayDeque<Unsent> waiting = new ArrayDeque<>();
  private int dropped;
  private Instant busySince;
  private Instant busyAlarmAt;
  private boolean busyUp;
  private Registration tryAgain;
  private Thread sender;
  private boolean stopping;
  /** The flow refused the first change, or the trigger is disabled: wait for the next look. */
  private boolean paused;
  /** The change inside an emit now (the first waiting), and since when; null: none. */
  private Unsent inFlight;
  private Instant emitSince;
  private long emitNanos;
  /**
   * The alarm raised at the start for changes the last stop did not keep; null: none. It ends once a
   * change seen since the start is sent.
   */
  private String notKeptAlarm;

  /** An emit that has not returned after this long waits for room: the alarm counts what waits. */
  static final Duration ALARM_AFTER = Duration.ofSeconds(2);

  private void on(
      TriggerHost<Config> host, FileChange change, Set<String> kinds, PathMatcher glob) {
    String kind = kindOf(change.kind());
    if (!kinds.contains(kind)) return;
    if (glob != null && !glob.matches(java.nio.file.Path.of(FileNodes.name(change.file())))) return;
    FileRef f = change.file();
    long size = -1;
    String modified = null;
    if (change.kind() != FileChange.Kind.DELETED) {
      try {
        var m = f.modified();
        size = f.size();
        modified = m == null ? null : m.toString();
      } catch (NodeError e) {
        // gone or unreadable by now: the change is still told; a deleted change follows if it
        // was deleted
        size = -1;
        modified = null;
      }
    }
    Unsent u = new Unsent(f, kind, size, modified, change.at(), false);
    synchronized (lock) {
      // A flow that takes changes is never a reason to drop one: while the sender is handing them
      // on, a burst (an unzip, a big copy) waits here for the queue to make room, as the watch
      // waited for each emit before. Only a flow that refuses, or keeps an emit waiting for room,
      // drops changes past the bound.
      while (!stopping && waiting.size() >= MOST_WAITING && !backedUp()) {
        try {
          lock.wait(100);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          break;
        }
      }
      if (stopping) return;
      if (waiting.size() >= MOST_WAITING) {
        // the first drop of a run is logged; the alarm counts them, the recovery line says all
        if (dropped++ == 0)
          host.log()
              .warn(
                  "A change to "
                      + f.text()
                      + " was dropped: "
                      + count(MOST_WAITING)
                      + " changes already wait for the flow, which is backed up. Further ones are"
                      + " counted in the alarm.");
        alarm(host, false);
        return;
      }
      // behind those that wait already, so the order is kept; the sender hands it on
      waiting.add(u);
      lock.notifyAll();
    }
  }

  /**
   * Every second: lets the sender offer the waiting changes again after a refusal; and while an
   * emit has waited for room for a while (an inbox after this node at its limit), the alarm counts
   * the changes that wait, as after a refusal. The wait itself is the engine's to tell.
   */
  private void tryAgain(TriggerHost<Config> host) {
    synchronized (lock) {
      if (paused) {
        paused = false;
        lock.notifyAll();
      }
      if (emitSince != null
          && Duration.between(emitSince, host.now()).compareTo(ALARM_AFTER) >= 0) {
        if (busySince == null) busySince = emitSince;
        alarm(host, false);
      }
    }
  }

  /**
   * The sender: hands the waiting changes to the flow, oldest first, one at a time, outside the
   * lock; a change leaves the queue only once the flow has taken it, so each is sent once.
   */
  private void sendAll(TriggerHost<Config> host) {
    Thread me = Thread.currentThread();
    try {
      while (true) {
        Unsent u;
        synchronized (lock) {
          while (!stopping && sender == me && (paused || waiting.isEmpty())) lock.wait();
          if (stopping || sender != me) return;
          u = waiting.peek();
          inFlight = u;
          emitSince = host.now();
          emitNanos = System.nanoTime();
        }
        Sent sent;
        try {
          sent = send(host, u);
        } catch (RuntimeException e) {
          synchronized (lock) {
            if (sender != me) return; // a later start has its own sender
            inFlight = null;
            emitSince = null;
            if (stopping) return;
          }
          host.fail(e); // as a failing watch callback is: the trigger is reported as failed
          return;
        }
        synchronized (lock) {
          // a stop that gave up waiting for this emit has kept the rest without it, or a later
          // start has its own sender: nothing here is this one's any more
          if (sender != me) return;
          inFlight = null;
          emitSince = null;
          if (waiting.peek() != u) return;
          switch (sent) {
            case TAKEN -> {
              waiting.poll();
              if (!u.kept()) notKeptSent(host);
              if (waiting.size() == MOST_WAITING - 1) lock.notifyAll(); // room for a waiting watch
              if (waiting.isEmpty()) recovered(host);
            }
            case REFUSED -> {
              if (busySince == null) refused(host); // the first refusal of a run
              else alarm(host, false); // renewed with the new count, at most every ten seconds
              paused = true;
            }
            case DISABLED ->
                // the trigger is being disabled or stopped: the change stays waiting, and the stop
                // keeps it with the rest for the next start; nothing is dropped
                paused = true;
          }
        }
      }
    } catch (InterruptedException e) {
      // stopping
    }
  }

  /**
   * Under the lock: the flow does not take changes now: it refused the last one, or an emit has
   * waited for room for {@link #ALARM_AFTER} (measured on this machine's clock, which runs while
   * the engine's waits).
   */
  private boolean backedUp() {
    return paused
        || inFlight != null && System.nanoTime() - emitNanos >= ALARM_AFTER.toNanos();
  }

  /** For tests: the sender has nothing it could hand on now (none waits, or it waits for a look). */
  boolean idle() {
    synchronized (lock) {
      return inFlight == null && (waiting.isEmpty() || paused || stopping);
    }
  }

  /** What became of an emit. */
  private enum Sent {
    TAKEN,
    /** The flow cannot take it now (Overloaded): offered again. */
    REFUSED,
    /** The trigger is disabled or stopping. */
    DISABLED
  }

  /** Emits one change. */
  private Sent send(TriggerHost<Config> host, Unsent u) {
    ObjectNode p = host.json().objectNode();
    FileNodes.where(p, u.file());
    p.put("file", u.file().text());
    p.put("kind", u.kind());
    if (u.size() < 0) p.putNull("size");
    else p.put("size", u.size());
    if (u.modified() == null) p.putNull("modified");
    else p.put("modified", u.modified());
    p.put("at", u.at().toString());
    try {
      host.emit("out", host.newMessage(p).withTags(Set.of(u.kind())));
      return Sent.TAKEN;
    } catch (Overloaded e) {
      Refusal.note(busy, host.log(), e, 0);
      return Sent.REFUSED;
    } catch (TriggerDisabled e) {
      return Sent.DISABLED;
    }
  }

  /** Under the lock: the first refusal of a run of them. */
  private void refused(TriggerHost<Config> host) {
    if (busySince == null) busySince = host.now();
    alarm(host, true);
  }

  /**
   * Under the lock: the alarm says how many changes wait (and how many were dropped); renewed at
   * most every {@link #BUSY_ALARM_EVERY}, unless {@code now}.
   */
  private void alarm(TriggerHost<Config> host, boolean now) {
    Instant t = host.now();
    if (busySince == null) busySince = t;
    if (busyUp
        && !now
        && Duration.between(busyAlarmAt, t).compareTo(BUSY_ALARM_EVERY) < 0) return;
    if (busyUp && now) return; // already up: the next renewal says the new count
    busyUp = true;
    busyAlarmAt = t;
    try {
      host.alarm(busyAlarm(waiting.size(), dropped, busySince));
    } catch (TriggerDisabled e) {
      // a stale host refuses alarms: the node was replaced
    }
  }

  /** What the alarm says while the flow refuses changes. */
  static String busyAlarm(int waiting, int dropped, Instant since) {
    return "the flow is backed up: "
        + count(waiting)
        + (waiting == 1 ? " change waits" : " changes wait")
        + (dropped == 0 ? "" : ", " + count(dropped) + " dropped")
        + " since "
        + HH_MM.format(since)
        + " UTC";
  }

  /** A count as the node's words write it: 10,000. */
  static String count(long n) {
    return String.format(java.util.Locale.ENGLISH, "%,d", n);
  }

  /** Under the lock: nothing waits any more; ends the busy alarm. */
  private void recovered(TriggerHost<Config> host) {
    boolean was = busyUp;
    busyUp = false;
    busySince = null;
    busyAlarmAt = null;
    if (dropped > 0)
      host.log()
          .info(
              "The flow takes changes again; "
                  + count(dropped)
                  + (dropped == 1 ? " was" : " were")
                  + " dropped meanwhile.");
    dropped = 0;
    if (!was) return;
    try {
      // the busy alarm had replaced the one for changes the last stop did not keep: that one again
      if (notKeptAlarm != null) host.alarm(notKeptAlarm);
      else host.clearAlarm();
    } catch (TriggerDisabled e) {
      // a stale host refuses alarms: the node was replaced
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
