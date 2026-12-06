// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.Cron;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.ScheduledRun;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.Triggerable;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "schedule",
    name = "Schedule",
    category = "triggers",
    icon = "clock",
    description =
        "Sends a message at a fixed interval, or on a calendar schedule written as a cron"
            + " expression with a time zone (the server's time zone unless the node has one). The"
            + " payload holds 'scheduledAt' (when the run was meant to happen) and 'startedAt'"
            + " (when it started), as ISO 8601 times. A run is identified by its scheduled time and"
            + " happens never twice for the same scheduled time, also across restarts, unless the"
            + " clock itself was corrected by more than three hours: then the times between the"
            + " corrected clock and the last run happen again, and the event log and the node's log"
            + " say so once, naming them. An interval counts from the last run, so restarts and"
            + " deploys do not hold it back: after one, the next run is one interval after the"
            + " last, or at once if that has passed. If the node's context is full and the time of"
            + " a run cannot be saved, the run still happens and the node's alarm says so until a"
            + " run can be saved again; only a restart before then may run a time again. On a"
            + " calendar schedule, runs missed while the"
            + " server was down are skipped, unless 'Run a missed run at start' is on. A deploy"
            + " that changes the schedule (the interval, the cron expression or the time zone)"
            + " starts it afresh from the deploy, so it runs nothing at once. A disabled Schedule"
            + " doesn't run what it missed: after an enable, the first run is the next one on"
            + " schedule. When the clocks"
            + " change for daylight saving, a time that does not exist that day runs once, just"
            + " after the jump, and a time that happens twice runs once, the first time. A run"
            + " happens on time even if the previous one is still being processed. Can be triggered"
            + " by hand: runs one run now, with both times set to now, and does not move the"
            + " schedule; it takes no payload.")
public class Schedule implements TriggerNode<Schedule.Config>, Triggerable<Schedule.Config> {

  /** The node context key holding the scheduled time of the last run, as ISO 8601. */
  static final String LAST_RUN = "lastRun";

  /**
   * The node context key holding the schedule the last run belongs to (mode, expression and time
   * zone, or interval): when the config changes it, the last run no longer counts.
   */
  static final String LAST_RUN_SCHEDULE = "lastRunSchedule";

  public record Config(
      @Field(
              label = "Mode",
              kind = FieldKind.SELECT,
              options = {"interval", "cron"},
              defaultValue = "\"interval\"",
              help = "interval: every so many seconds. cron: a calendar schedule.")
          String mode,
      @Field(
              label = "Interval (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "60",
              showWhen = "mode=interval",
              help =
                  "Seconds between runs, at least 1. Counted from the last run, also across"
                      + " restarts and deploys: after one, the next run is this long after the"
                      + " last, or at once if that has passed. A change of the server's clock does"
                      + " not move it. A deploy that changes the interval starts afresh: the first"
                      + " run is one new interval after the deploy.")
          Integer intervalSeconds,
      @Field(
              label = "Cron expression",
              kind = FieldKind.TEXT,
              defaultValue = "\"0 * * * *\"",
              showWhen = "mode=cron",
              help =
                  "Five fields (minute hour day-of-month month day-of-week), or six with seconds"
                      + " first, or one of @hourly, @daily (@midnight), @weekly, @monthly, @yearly"
                      + " (@annually). Example: 0 9 * * 1-5 is 09:00 on weekdays. In each field: *"
                      + " or ? (any), a value, a range a-b (low to high, never wrapping), a step"
                      + " */n, a-b/n or a/n, or a list of these with commas. Months 1-12 or"
                      + " JAN-DEC; days of the week 0-7 or SUN-SAT, Sunday being 0 or 7 (SAT-SUN"
                      + " and SUN-WED both work); */2 in the day of the week counts from Monday."
                      + " The day of the month also takes L (the last day), L-n (n days before it,"
                      + " n up to 30), nW (the weekday nearest day n, never leaving its month) and"
                      + " LW (the last weekday); the day of the week takes dL (the last such day of"
                      + " the month: FRIL) and d#n (the n-th, n up to 5: MON#2). When both day"
                      + " fields are set, a day must match both: 0 0 13 * FRI is Friday the 13th"
                      + " only. No year field. These are Spring's rules, except that nW never"
                      + " leaves its month (Spring skips the month). An expression that can never"
                      + " run, such as 0 0 30 2 * (30 February), is refused. When the clocks"
                      + " change, a time with fixed minute and hour follows cron's rule: one that"
                      + " does not exist that day runs once, just after the jump, and one that"
                      + " happens twice runs once, the first time. In Europe/London, 30 1 * * *"
                      + " runs at 02:00 BST on 28 March 2027 (01:30 does not exist) and only at the"
                      + " first 01:30 (BST) on 31 October 2027. With * in the minute or hour, it"
                      + " goes by the clock on the wall: 30 * * * * has no 01:30 run on 28 March"
                      + " and two on 31 October. A run happens never twice for the same scheduled"
                      + " time, unless the clock itself was corrected by more than three hours (a"
                      + " server that started with its clock far ahead): then the schedule goes on"
                      + " from the corrected time, the times in between happen again, and the event"
                      + " clock-corrected says so once, naming them.")
          String cron,
      @Field(
              label = "Time zone",
              kind = FieldKind.TEXT,
              defaultValue = "\"\"",
              showWhen = "mode=cron",
              help =
                  "A time zone name such as Europe/London. Empty: the server's time zone (its"
                      + " setting modcron.time-zone, UTC unless set; GET /server says which as"
                      + " timeZone). Before 0.3.0, empty meant the machine's local time zone; to"
                      + " keep that after an upgrade, set modcron.time-zone to it, or fill this"
                      + " in.")
          String timeZone,
      @Field(
              label = "Run a missed run at start",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "mode=cron",
              help =
                  "On: if a run fell due while the server was down (or the node was being"
                      + " deployed), the latest such run happens once when it starts, with its own"
                      + " scheduledAt. Off: missed runs are skipped. A deploy that changes the cron"
                      + " expression or the time zone starts the schedule afresh, from the deploy:"
                      + " a time the new schedule has before it (08:00 when 09:00 becomes 08:00 at"
                      + " 10:00) is not a missed run, and the first run is the next match.")
          Boolean runMissed) {}

  private static final JsonMapper JSON = JsonMapper.builder().build();

  private Registration registration;

  @Override
  public void start(TriggerHost<Config> host) {
    Config config = host.config();
    Instant lastRun = lastRunOfThisSchedule(host, config);
    if ("cron".equals(config.mode())) {
      ZoneId zone = blank(config.timeZone()) ? null : ZoneId.of(config.timeZone().strip());
      registration =
          host.schedule()
              .cron(
                  config.cron().strip(),
                  zone,
                  lastRun,
                  Boolean.TRUE.equals(config.runMissed()),
                  run -> tick(host, run));
    } else {
      registration =
          host.schedule()
              .every(Duration.ofSeconds(intervalSeconds(config)), lastRun, run -> tick(host, run));
    }
  }

  /**
   * The last run, if it belongs to the schedule as now configured. A deploy that changes the cron
   * expression, the time zone, the interval or the mode starts the schedule afresh, from now: the
   * last run of the old schedule is forgotten, so a changed schedule neither runs a time it now has
   * in the past as missed nor counts its interval from the old one. A context with a last run but
   * no schedule recorded yet (written before this rule) keeps its last run.
   */
  private static Instant lastRunOfThisSchedule(TriggerHost<Config> host, Config config) {
    Context context = host.context(Context.Level.NODE);
    String schedule = scheduleOf(config);
    JsonNode was = context.get(LAST_RUN_SCHEDULE);
    if (was != null && was.isString() && was.asString().equals(schedule)) {
      return lastRun(host);
    }
    Instant lastRun = was == null ? lastRun(host) : null;
    if (lastRun == null) {
      context.delete(LAST_RUN);
    }
    try {
      context.set(LAST_RUN_SCHEDULE, JSON.getNodeFactory().stringNode(schedule));
    } catch (ContextFull e) {
      // The schedule still starts: its last run is as determined above. Only the note of which
      // schedule it belongs to is missing, so a restart before it is saved starts afresh.
      String text = contextFullText("the schedule this last run belongs to", e);
      host.log().warn(text);
      host.alarm(text);
    }
    return lastRun;
  }

  private static String contextFullText(String what, ContextFull e) {
    return "Context is full: "
        + what
        + " could not be saved. The schedule goes on and every run still happens; only a restart"
        + " before there is room could run a time again or start afresh. Free room in the context"
        + " or raise modcron.context.memory. "
        + e.getMessage();
  }

  /**
   * What identifies the schedule of a config: "every 60s", or "cron 0 9 * * * in Europe/London".
   */
  static String scheduleOf(Config config) {
    if ("cron".equals(config.mode())) {
      String zone = blank(config.timeZone()) ? "the server's time zone" : config.timeZone().strip();
      return "cron " + config.cron().strip().replaceAll("\\s+", " ") + " in " + zone;
    }
    return "every " + intervalSeconds(config) + "s";
  }

  private static int intervalSeconds(Config config) {
    return Math.max(1, config.intervalSeconds() == null ? 60 : config.intervalSeconds());
  }

  /** The scheduled time of the last run, from node context; null if none or unreadable. */
  private static Instant lastRun(TriggerHost<Config> host) {
    JsonNode v = host.context(Context.Level.NODE).get(LAST_RUN);
    if (v == null || !v.isString()) {
      return null;
    }
    try {
      return Instant.parse(v.asString());
    } catch (DateTimeException e) {
      return null;
    }
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    if (registration != null) {
      registration.close();
      registration = null;
    }
  }

  /**
   * One run now, triggered by hand: exactly what a run emits, with both times set to now. Takes no
   * payload. It is not a scheduled run: it does not count as the last run, so the schedule goes on
   * as before.
   */
  @Override
  public void trigger(TriggerHost<Config> host, JsonNode payload) throws NodeError {
    if (payload != null) {
      throw new NodeError("This trigger takes no payload");
    }
    host.emit("out", host.newMessage(payload(new ScheduledRun(host.now(), host.now()))));
  }

  /** The node's alarm says the last run could not be saved (the context is full). */
  private volatile boolean lastRunAlarm;

  private void tick(TriggerHost<Config> host, ScheduledRun run) {
    // Kept before the emit, so a restart right after it cannot run this time again. If the context
    // refuses it (full), the run still happens, with the node's alarm and a warn line: the run is
    // never skipped for it.
    try {
      host.context(Context.Level.NODE)
          .set(LAST_RUN, JSON.getNodeFactory().stringNode(run.scheduledAt().toString()));
      if (lastRunAlarm) {
        lastRunAlarm = false;
        host.clearAlarm();
      }
    } catch (ContextFull e) {
      String text = contextFullText("the time of the last run", e);
      host.log().warn(text);
      try {
        host.alarm(text);
        lastRunAlarm = true;
      } catch (TriggerDisabled stale) {
        return; // this listener is stale: the new one runs
      }
    } catch (TriggerDisabled e) {
      return; // a stale listener skips its runs
    }
    try {
      host.emit("out", host.newMessage(payload(run)));
    } catch (TriggerDisabled e) {
      // A disabled trigger skips its runs.
    }
  }

  private static ObjectNode payload(ScheduledRun run) {
    ObjectNode payload = JSON.createObjectNode();
    payload.put("scheduledAt", run.scheduledAt().toString());
    payload.put("startedAt", run.startedAt().toString());
    return payload;
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (config.mode() != null && !List.of("interval", "cron").contains(config.mode())) {
      problems.add(Problem.error("mode", "Choose interval or cron."));
    }
    if ("cron".equals(config.mode())) {
      if (blank(config.cron())) {
        problems.add(Problem.error("cron", "A cron expression is required."));
      } else {
        // The scheduler's own parser: what passes here starts (it also refuses an expression that
        // can never run, such as 30 February).
        for (String problem : Cron.check(config.cron().strip())) {
          problems.add(Problem.error("cron", problem));
        }
      }
      if (!blank(config.timeZone())) {
        try {
          ZoneId.of(config.timeZone().strip());
        } catch (DateTimeException e) {
          problems.add(Problem.error("timeZone", "Unknown time zone: " + config.timeZone()));
        }
      }
    } else if (config.intervalSeconds() != null && config.intervalSeconds() < 1) {
      problems.add(Problem.error("intervalSeconds", "The interval is at least 1 second."));
    }
    return problems;
  }
}
