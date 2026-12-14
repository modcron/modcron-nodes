// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.DraftView;
import com.modcron.node.Fact;
import com.modcron.node.Facts;
import com.modcron.node.Field;
import com.modcron.node.Hop;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * A watchdog that must be fed: every message passes on unchanged and starts the count again; when
 * none comes for the set time, a message on 'silent' says so. The node is woken by the engine
 * ({@code NodeHost.wakeAfter}, Node API 0.9); it never waits in a handler.
 */
@NodeType(
    id = "watchdog",
    name = "Watchdog",
    category = "flow-control",
    icon = "alarm",
    oneWorker = true,
    simulateSafe = true,
    outputs = {"out", "silent"},
    description =
        """
        A watchdog that must be fed: every message passes on unchanged by 'out' and starts the \
        count again. When no message has come for Seconds, one new message leaves by 'silent' \
        (with Repeat on, one every Seconds until a message comes). Use it to notice that a \
        heartbeat, a sensor or a feed has gone quiet.

        ## Output

        The 'silent' message carries the last message seen: its payload is \
        `{"watchdog": {"silentSeconds": 30.0, "lastSeenAt": "2025-01-01T12:00:00Z", "count": 1, \
        "lastKept": true}, "last": <the last message's payload>}`, with the last message's tags \
        and the tag 'watchdog', its priority and its attachments.

        - `silentSeconds` is the time since the last message (or since the start, if none came);
        - `count` is the number of silences since it (always 1 without Repeat);
        - `lastKept` is whether the last message was kept.

        Before any message has come, 'last' and `lastSeenAt` are left out, and the message has \
        no tags but 'watchdog'.

        Start says whether the count begins when the node starts or only once the first message \
        has come.

        ## Limits

        The last message is kept only up to 'Keep the last message up to' (64 KB by default, at \
        most 1 MB), as what it holds is not counted in the server's working memory. A last \
        message over that size is passed on but not kept: the next 'silent' message then has `lastKept` \
        false, the last message's tags and priority, and no 'last', attachments or source.

        ## Errors

        Nothing goes to the error output.

        ## Good to know

        Safe to simulate: a simulation never wakes, so 'silent' never sends there.

        While the node is paused or disabled its clock stops, and the time left carries on when \
        it resumes.

        A stop, a redeploy, a reset or a server restart forgets the last message seen and the \
        count, and the node starts afresh, as Start says.

        Runs one worker only.""")
public class Watchdog implements ProcessNode<Watchdog.Config> {

  /** The tag on every message that leaves by 'silent'. */
  public static final String TAG = "watchdog";

  /** Start: the count begins when the node starts (deploy, enable, restart). */
  static final String FROM_START = "from-start";

  /** Start: the count begins with the first message. */
  static final String AFTER_FIRST = "after-first-message";

  static final double DEFAULT_SECONDS = 30;

  /** The longest silence allowed, in seconds: 30 days. */
  static final double MAX_SECONDS = 30 * 24 * 3600;

  static final double DEFAULT_KEEP_KIB = 64;

  /** The most Keep the last message up to allows, in KB: 1 MB. */
  static final double MAX_KEEP_KIB = 1024;

  public record Config(
      @Field(
              label = "Seconds",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help =
                  "How long the node waits for a message before it says the input has gone"
                      + " silent, in seconds. Fractions are allowed; at least 0.1, at most"
                      + " 2592000 (30 days).")
          Double seconds,
      @Field(
              label = "Repeat",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Off: one message on 'silent' per silence. On: one every Seconds for as long as"
                      + " the silence lasts, each with a higher count.")
          Boolean repeat,
      @Field(
              label = "Start",
              kind = FieldKind.SELECT,
              options = {FROM_START, AFTER_FIRST},
              defaultValue = "\"" + FROM_START + "\"",
              help =
                  "from-start: the count begins when the node starts (a deploy, an enable, a"
                      + " restart), so an input that never sends anything is noticed too."
                      + " after-first-message: nothing is counted until the first message has"
                      + " come.")
          String start,
      @Field(
              label = "Keep the last message up to",
              kind = FieldKind.NUMBER,
              defaultValue = "64",
              help =
                  "The largest last message the node keeps to send with 'silent', in KB (its"
                      + " payload, attachments and history, as held in memory); at most 1024 (1"
                      + " MB), 0 keeps none.\n\nWhat the node keeps is not counted in the server's"
                      + " working memory, so it is capped. A larger message is passed on as usual"
                      + " but not kept: the next 'silent' message says lastKept false and has no"
                      + " 'last'.")
          Double keepKiB) {

    /** As before Keep the last message up to: its default. */
    public Config(Double seconds, Boolean repeat, String start) {
      this(seconds, repeat, start, null);
    }
  }

  /** The last message seen; null until one comes. Kept only while this instance runs. */
  private volatile Message last;

  /** When the count began: the last message, or the start. */
  private volatile Instant since;

  /** Silences since the last message. */
  private volatile int count;

  /** Whether a message came that was too large to keep (so {@link #last} is null). */
  private volatile boolean notKept;

  /** The tags and priority of the last message, kept when the message itself is not. */
  private volatile Set<String> notKeptTags = Set.of();

  private volatile int notKeptPriority;

  @Override
  public void start(NodeHost<Config> host) {
    last = null;
    notKept = false;
    count = 0;
    since = host.now();
    if (!AFTER_FIRST.equals(host.config().start())) host.wakeAfter(silence(host.config()));
  }

  @Override
  public void stop(NodeHost<Config> host) {
    last = null; // the instance is dropped: hold nothing longer than it
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) {
    long limit = keepBytes(host.config());
    long size = heldAtMost(in, limit);
    boolean keep = size <= limit;
    if (keep && notKept)
      host.log().info("The last message is kept again (it is within Keep the last message up to).");
    if (!keep && !notKept)
      host.log()
          .info(
              "A message over Keep the last message up to ("
                  + kib(limit)
                  + ") was passed on but not kept: the next 'silent' message says lastKept false."
                  + " Logged once until a message is kept again.");
    last = keep ? in : null;
    notKept = !keep;
    notKeptTags = keep ? Set.of() : in.tags();
    notKeptPriority = in.priority();
    since = host.now();
    count = 0;
    host.wakeAfter(silence(host.config()));
    return Outputs.to("out", in);
  }

  @Override
  public Outputs onWake(NodeHost<Config> host) {
    Message seen = last;
    Instant from = since == null ? host.now() : since;
    int n = ++count;
    ObjectNode payload = host.json().objectNode();
    ObjectNode watchdog = payload.putObject(TAG);
    long millis = Math.max(0, Duration.between(from, host.now()).toMillis());
    watchdog.put("silentSeconds", millis / 1000.0);
    if (seen != null || notKept) watchdog.put("lastSeenAt", from.toString());
    watchdog.put("count", n);
    if (seen != null || notKept) watchdog.put("lastKept", seen != null);
    Message out;
    if (seen == null && notKept) {
      Set<String> tags = new LinkedHashSet<>(notKeptTags);
      tags.add(TAG);
      out = host.newMessage(payload).withTags(tags).withPriority(notKeptPriority);
    } else if (seen == null) {
      out = host.newMessage(payload).withTags(Set.of(TAG));
    } else {
      payload.set("last", seen.payload()); // shared, not copied: payloads are read-only
      Set<String> tags = new LinkedHashSet<>(seen.tags());
      tags.add(TAG);
      out = host.newMessage(payload, seen).withTags(tags).withPriority(seen.priority());
      for (Attachment a : seen.attachments().values()) out = out.withAttachment(a);
    }
    if (Boolean.TRUE.equals(host.config().repeat())) host.wakeAfter(silence(host.config()));
    return Outputs.to("silent", out);
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String why = check(c.seconds());
    if (why != null) problems.add(Problem.error("seconds", why));
    String keepWhy = checkKeep(c.keepKiB());
    if (keepWhy != null) problems.add(Problem.error("keepKiB", keepWhy));
    if (c.start() != null && !c.start().isBlank() && !FROM_START.equals(c.start())
        && !AFTER_FIRST.equals(c.start()))
      problems.add(
          Problem.error("start", "Start is " + FROM_START + " or " + AFTER_FIRST + ", not " + c.start()));
    return problems;
  }

  @Override
  public Facts facts(Config c) {
    return Facts.of(Fact.addsTag(TAG));
  }

  /** What is wrong with Seconds, in words; null when it is fine. */
  static String check(Double seconds) {
    if (seconds == null) return null;
    if (seconds.isNaN() || seconds.isInfinite() || seconds < 0.1)
      return "Seconds must be at least 0.1, not " + seconds;
    if (seconds > MAX_SECONDS)
      return "Seconds may be at most " + (long) MAX_SECONDS + " (30 days), not " + seconds;
    return null;
  }

  /** What is wrong with Keep the last message up to, in words; null when it is fine. */
  static String checkKeep(Double kib) {
    if (kib == null) return null;
    if (kib.isNaN() || kib.isInfinite() || kib < 0)
      return "Keep the last message up to must be 0 or more KiB, not " + kib;
    if (kib > MAX_KEEP_KIB)
      return "Keep the last message up to may be at most "
          + (long) MAX_KEEP_KIB
          + " KiB (1 MiB), as what it keeps is not counted in the server's working memory; not "
          + kib;
    return null;
  }

  /** The largest last message kept, in bytes. A config that fails {@link #checkKeep} never deploys. */
  static long keepBytes(Config c) {
    double k = c.keepKiB() == null || c.keepKiB().isNaN() ? DEFAULT_KEEP_KIB : c.keepKiB();
    return (long) (Math.min(MAX_KEEP_KIB, Math.max(0, k)) * 1024);
  }

  static String kib(long bytes) {
    return (bytes % 1024 == 0 ? String.valueOf(bytes / 1024) : String.format("%.1f", bytes / 1024.0)) + " KiB";
  }

  /**
   * What keeping this message would hold, by {@link MemoryEstimate}: its payload, attachments and
   * the payloads and attachments its history still carries. The count stops once it passes {@code
   * limit} (a larger message is not walked to the end), so the answer is exact up to the limit and
   * "more than the limit" beyond it.
   */
  static long heldAtMost(Message m, long limit) {
    long[] total = {0};
    Deque<JsonNode> todo = new ArrayDeque<>();
    // a payload or attachment the history shares with the message (or another entry) counts once
    Set<Object> counted = Collections.newSetFromMap(new IdentityHashMap<>());
    if (m.payload() != null && counted.add(m.payload())) todo.push(m.payload());
    addAttachments(m.attachments(), counted, total);
    for (Hop h : m.history()) {
      JsonNode p = h.payloadIfKept();
      if (p != null && counted.add(p)) todo.push(p);
      addAttachments(h.attachments(), counted, total);
    }
    while (!todo.isEmpty() && total[0] <= limit) {
      JsonNode v = todo.pop();
      if (v.isString()) {
        total[0] += MemoryEstimate.text(v.asString().length());
      } else if (v.isObject()) {
        total[0] += MemoryEstimate.jsonText(2);
        for (Map.Entry<String, JsonNode> e : v.properties()) {
          if (total[0] > limit) break;
          total[0] += MemoryEstimate.text(e.getKey().length());
          todo.push(e.getValue());
        }
      } else if (v.isArray()) {
        // its brackets and commas first: a long array is over the limit before it is walked
        total[0] += MemoryEstimate.jsonText(1 + v.size());
        for (JsonNode x : v) {
          if (total[0] > limit) break;
          todo.push(x);
        }
      } else {
        // a number, true, false or null: its JSON text
        total[0] += MemoryEstimate.jsonText(v.toString().length());
      }
    }
    return total[0];
  }

  private static void addAttachments(Map<String, Attachment> a, Set<Object> counted, long[] total) {
    if (a == null) return;
    for (Attachment x : a.values()) if (counted.add(x)) total[0] += MemoryEstimate.bytes(x.size());
  }

  /** The silence allowed. A config that fails {@link #check} never deploys; here it is clamped. */
  static Duration silence(Config c) {
    double s = c.seconds() == null ? DEFAULT_SECONDS : c.seconds();
    if (Double.isNaN(s)) s = DEFAULT_SECONDS;
    s = Math.min(MAX_SECONDS, Math.max(0.1, s));
    return Duration.ofMillis(Math.round(s * 1000));
  }
}
