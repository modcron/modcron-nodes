// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.Cron;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.GeoPoint;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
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
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "schedule",
    name = "Schedule",
    category = "triggers",
    icon = "clock",
    description =
        """
        Sends a message at a fixed interval, on a calendar schedule written as a cron \
        expression with a time zone (the server's time zone unless the node has one), or at \
        events of the sun (mode sun, below).

        ## What it does

        - A run is identified by its scheduled time and happens never twice for the same \
        scheduled time, also across restarts, unless the clock itself was corrected by more \
        than three hours: then the times between the corrected clock and the last run happen \
        again, and the event log and the node's log say so once, naming them.
        - An interval counts from the last run, so restarts and deploys do not hold it back: \
        after one, the next run is one interval after the last, or at once if that has passed.
        - A scheduled time runs at most once: if the server stops while a run's message is \
        being sent, the next start does not run it again and its alarm says that run may have \
        run.
        - On a calendar schedule, runs missed while the server was down are skipped, unless \
        'Run a missed run at start' is on.
        - A deploy that changes the schedule (the interval, the cron expression or the time \
        zone) starts it afresh from the deploy, so it runs nothing at once (an interval with \
        'Run once at start' on runs once then).
        - A disabled Schedule doesn't run what it missed: after an enable, the first run is \
        the next one on schedule.

        ## Input

        Can be triggered by hand: runs one run now, with both times set to now, and does not \
        move the schedule; it takes no payload.

        Triggered by hand in mode sun, it sends the next run's messages now, with 'at' set to \
        now, 'scheduledFor' the real time of the event and 'manual' true, so a flow can tell \
        it from a run.

        ## Output

        In the other two modes (interval and cron) the payload holds 'scheduledAt' (when the \
        run was meant to happen) and 'startedAt' (when it started), as ISO 8601 times.

        ## Sun events

        Mode sun: runs at sunrise, sunset, the three dawns and dusks (civil, nautical, \
        astronomical), solar noon, and the golden hour (the sun 6° above the horizon), as seen \
        from a Latitude and Longitude, each shifted by an offset in minutes (negative: \
        before).

        Each run's payload is 'event', 'at' (the exact time of the run, offset included), \
        'scheduledFor' (the time of the sun event itself, before the offset), 'offsetMinutes', \
        'latitude' and 'longitude', and its tag is the event's name (sunrise, sunset, \
        civil-dawn, nautical-dawn, astronomical-dawn, civil-dusk, nautical-dusk, \
        astronomical-dusk, solar-noon, evening-golden-hour-start, morning-golden-hour-end). \
        Events that fall in the same second each send their own message.

        The times come from NOAA's solar position formulas and are right to within about two \
        minutes between 72° north and 72° south. They are the same instants whatever the time \
        zone; the node's time zone, or the server's, only decides how the times in the message \
        and the node log are written.

        A day on which the sun never reaches an event's height (polar day or night, or no \
        astronomical dusk in a high-latitude summer) has no run of it and is not an error: the \
        node log says so once that day, in words. At start the node log lists the next five \
        runs and the days without an event in the next 30.

        The rest (no run twice, 'Run a missed run at start', a deploy that changes the \
        schedule starting it afresh) is as for a cron schedule.

        ## Limits

        A run can be late or missed when the server is short of memory. When the flow cannot \
        take the run's message, the run waits for room, at most a minute and at most half its \
        period (in mode sun, each event on its own), and then runs, late (its `startedAt` says \
        when); if it still cannot, it is a missed run: the node's alarm (and the event log) \
        says which run and why until a run starts again; so is a run that finds the one before \
        it still waiting to be taken, by a node whose inbox is at its limit.

        ## Errors

        If the node's context is full and the time of a run cannot be saved, the run still \
        happens and the node's alarm says so until a run can be saved again; only a restart \
        before then may run a time again.

        ## Good to know

        A run happens on time even if the previous one is still being processed.

        When the clocks change for daylight saving, a time that does not exist that day runs \
        once, just after the jump, and a time that happens twice runs once, the first time.""")
public class Schedule implements TriggerNode<Schedule.Config>, Triggerable<Schedule.Config> {

  /** The node context key holding the scheduled time of the last run, as ISO 8601. */
  static final String LAST_RUN = "lastRun";

  /**
   * The node context key holding the schedule the last run belongs to (mode, expression and time
   * zone, or interval): when the config changes it, the last run no longer counts.
   */
  static final String LAST_RUN_SCHEDULE = "lastRunSchedule";

  /**
   * The scheduled time of a run whose message is being sent: written before the emit, removed once
   * the run's last run is saved (or it was missed). A start that finds it does not know whether the
   * message went out, and neither runs it again nor stays quiet: it takes it as run and says so.
   */
  static final String FIRING = "firing";

  public record Config(
      @Field(
              label = "Mode",
              kind = FieldKind.SELECT,
              options = {"interval", "cron", "sun"},
              defaultValue = "\"interval\"",
              help =
                  "Which kind of schedule.\n\n"
                  + "- interval: every so many seconds.\n"
                  + "- cron: a calendar schedule.\n"
                  + "- sun: sunrise, sunset and the like, from a place on Earth.")
          String mode,
      @Field(
              label = "Interval (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "60",
              showWhen = "mode=interval",
              help =
                  "Seconds between runs, at least 1. Counted from the last run, "
                  + "also across restarts and deploys: after one, the next run is "
                  + "this long after the last, or at once if that has passed.\n\n"
                  + "A change of the server's clock does not move it. A deploy that "
                  + "changes the interval starts afresh: the first run is one new "
                  + "interval after the deploy.")
          Integer intervalSeconds,
      @Field(
              label = "Run once at start",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "mode=interval",
              help =
                  "Run once as soon as the schedule starts, instead of waiting one "
                  + "interval (a 600 second timer then runs at once and every 10 "
                  + "minutes after). It starts when the flow is deployed with a "
                  + "change to this node and when the server starts.\n\n"
                  + "A deploy that changes nothing in this node does not start it "
                  + "again, and an enable after a disable never runs at once (the "
                  + "first run is then the next one on schedule), so neither runs it.")
          Boolean runAtStart,
      @Field(
              label = "Cron expression",
              kind = FieldKind.TEXT,
              defaultValue = "\"0 * * * *\"",
              showWhen = "mode=cron",
              help =
                  "Five fields (minute hour day-of-month month day-of-week), or "
                  + "six with seconds first, or one of @hourly, @daily (@midnight), "
                  + "@weekly, @monthly, @yearly (@annually). Example: `0 9 * * 1-5` "
                  + "is 09:00 on weekdays.\n\n"
                  + "In each field: * or ? (any), a value, a range a-b (low to high, "
                  + "never wrapping), a step */n, a-b/n or a/n, or a list of these "
                  + "with commas.\n\n"
                  + "- Months 1-12 or JAN-DEC.\n"
                  + "- Days of the week 0-7 or SUN-SAT, Sunday being 0 or 7 (SAT-SUN "
                  + "and SUN-WED both work); */2 in the day of the week counts from "
                  + "Monday.\n"
                  + "- The day of the month also takes L (the last day), L-n (n days "
                  + "before it, n up to 30), nW (the weekday nearest day n, never "
                  + "leaving its month) and LW (the last weekday).\n"
                  + "- The day of the week takes dL (the last such day of the month: "
                  + "FRIL) and d#n (the n-th, n up to 5: MON#2).\n"
                  + "- When both day fields are set, a day must match both: `0 0 13 "
                  + "* FRI` is Friday the 13th only.\n"
                  + "- No year field.\n"
                  + "- These are Spring's rules, except that nW never leaves its "
                  + "month (Spring skips the month).\n"
                  + "- An expression that can never run, such as `0 0 30 2 *` (30 "
                  + "February), is refused.\n\n"
                  + "When the clocks change, a time with fixed minute and hour "
                  + "follows cron's rule: one that does not exist that day runs "
                  + "once, just after the jump, and one that happens twice runs "
                  + "once, the first time. In Europe/London, `30 1 * * *` runs at "
                  + "02:00 BST on 28 March 2027 (01:30 does not exist) and only at "
                  + "the first 01:30 (BST) on 31 October 2027. With * in the minute "
                  + "or hour, it goes by the clock on the wall: `30 * * * *` has no "
                  + "01:30 run on 28 March and two on 31 October.\n\n"
                  + "A run happens never twice for the same scheduled time, unless "
                  + "the clock itself was corrected by more than three hours (a "
                  + "server that started with its clock far ahead): then the "
                  + "schedule goes on from the corrected time, the times in between "
                  + "happen again, and the event clock-corrected says so once, "
                  + "naming them.")
          String cron,
      @Field(
              label = "Time zone",
              kind = FieldKind.TEXT,
              defaultValue = "\"\"",
              showWhen = "mode=cron|sun",
              help =
                  "A time zone name such as Europe/London. Empty: the server's "
                  + "time zone (its setting modcron.time-zone, UTC unless set; GET "
                  + "/server says which as timeZone).\n\n"
                  + "Before 0.3.0, empty meant the machine's local time zone; to "
                  + "keep that after an upgrade, set modcron.time-zone to it, or "
                  + "fill this in. In mode sun a sun event is the same instant "
                  + "everywhere, so the zone only decides how the times in the "
                  + "message and the node log are written.")
          String timeZone,
      @Field(
              label = "Run a missed run at start",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "mode=cron|sun",
              help =
                  "On: if a run fell due while the server was down (or the node "
                  + "was being deployed), the latest such run happens once when it "
                  + "starts, with its own scheduledAt. Off: missed runs are skipped.\n\n"
                  + "A deploy that changes the cron expression or the time zone "
                  + "starts the schedule afresh, from the deploy: a time the new "
                  + "schedule has before it (08:00 when 09:00 becomes 08:00 at "
                  + "10:00) is not a missed run, and the first run is the next match.")
          Boolean runMissed,
      @Field(
              label = "Latitude",
              kind = FieldKind.NUMBER,
              showWhen = "mode=sun",
              help =
                  "Where the sun is watched from, in decimal degrees: north is "
                  + "positive, south negative, from -90 to 90. Empty (with Longitude "
                  + "empty too): the server's place, its setting modcron.location.\n\n"
                  + "Four decimals is about 10 m and plenty. The times are right to "
                  + "within about two minutes between 72° north and 72° south.")
          Double latitude,
      @Field(
              label = "Longitude",
              kind = FieldKind.NUMBER,
              showWhen = "mode=sun",
              help =
                  "Where the sun is watched from, in decimal degrees: east is "
                  + "positive, west negative, from -180 to 180. Empty (with Latitude "
                  + "empty too): the server's place, its setting modcron.location.\n\n"
                  + "Four decimals is about 10 m and plenty.")
          Double longitude,
      @Field(
              label = "Events",
              kind = FieldKind.MULTISELECT,
              options = {
                "sunrise",
                "sunset",
                "civil-dawn",
                "nautical-dawn",
                "astronomical-dawn",
                "civil-dusk",
                "nautical-dusk",
                "astronomical-dusk",
                "solar-noon",
                "evening-golden-hour-start",
                "morning-golden-hour-end"
              },
              defaultValue = "[\"sunrise\",\"sunset\"]",
              showWhen = "mode=sun",
              help =
                  "The events to run on: sunrise, sunset, civil-dawn, "
                  + "nautical-dawn, astronomical-dawn, civil-dusk, nautical-dusk, "
                  + "astronomical-dusk, solar-noon, evening-golden-hour-start (the "
                  + "sun comes down to 6° above the horizon) and "
                  + "morning-golden-hour-end (the sun has risen to 6°).\n\n"
                  + "Civil, nautical and astronomical twilight begin and end with "
                  + "the sun's centre 6°, 12° and 18° below the horizon. Each event "
                  + "sends its own message, tagged with its name. A day on which the "
                  + "sun never gets to the event's height has no run of it; the node "
                  + "log says so.")
          List<String> events,
      @Field(
              label = "Offset (minutes)",
              kind = FieldKind.NUMBER,
              defaultValue = "0",
              showWhen = "mode=sun",
              help =
                  "Minutes after the event; negative is before (-30 is 30 minutes "
                  + "before sunset). One offset for every event chosen, from -1440 "
                  + "to 1440.\n\n"
                  + "An offset can move a run across midnight.")
          Integer offsetMinutes) {

    /** A Schedule as saved before mode sun: the five fields it had. */
    public Config(
        String mode,
        Integer intervalSeconds,
        String cron,
        String timeZone,
        Boolean runMissed) {
      this(mode, intervalSeconds, null, cron, timeZone, runMissed, null, null, null, null);
    }

    /** A Schedule as saved before "Run once at start": the nine fields it had. */
    public Config(
        String mode,
        Integer intervalSeconds,
        String cron,
        String timeZone,
        Boolean runMissed,
        Double latitude,
        Double longitude,
        List<String> events,
        Integer offsetMinutes) {
      this(mode, intervalSeconds, null, cron, timeZone, runMissed, latitude, longitude, events, offsetMinutes);
    }
  }

  private static final JsonMapper JSON = JsonMapper.builder().build();

  private Registration registration;

  @Override
  public void start(TriggerHost<Config> host) {
    Config config = host.config();
    unfinishedRun(host, config);
    Instant lastRun = lastRunOfThisSchedule(host, config);
    if ("sun".equals(config.mode())) {
      try {
        startSun(host, config, lastRun);
      } catch (NodeError e) {
        // The place went away (the server's setting was removed): say so in words; the
        // schedule runs nothing until a deploy or restart finds a place.
        host.log().error(e.getMessage());
        host.alarm(e.getMessage());
      }
    } else if ("cron".equals(config.mode())) {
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
      Duration interval = Duration.ofSeconds(intervalSeconds(config));
      // With the box ticked every start counts the last run as one interval ago, so the first
      // run falls due now (the next is one interval after it).
      if (runAtStart(config)) lastRun = host.now().minus(interval);
      registration = host.schedule().every(interval, lastRun, run -> tick(host, run));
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
    String schedule = scheduleOf(config, placeOf(host, config));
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
   * What identifies the schedule of a config: "every 60s", "cron 0 9 * * * in Europe/London" or
   * "sun sunrise,sunset offset 0 at 51.5074,-0.1278".
   */
  static String scheduleOf(Config config) {
    return scheduleOf(config, explicitPlace(config));
  }

  /** As {@link #scheduleOf(Config)}, with the place a sun schedule has (explicit or the server's). */
  static String scheduleOf(Config config, Optional<GeoPoint> place) {
    if ("sun".equals(config.mode())) {
      // The time zone is not part of it: it changes how times are written, not when they are.
      return "sun "
          + String.join(",", new java.util.TreeSet<>(eventIds(config)))
          + " offset "
          + offsetMinutes(config)
          + " at "
          + place.map(p -> p.latitude() + "," + p.longitude()).orElse("nowhere");
    }
    if ("cron".equals(config.mode())) {
      String zone = blank(config.timeZone()) ? "the server's time zone" : config.timeZone().strip();
      return "cron " + config.cron().strip().replaceAll("\\s+", " ") + " in " + zone;
    }
    // the box is part of what identifies it, so ticking it counts as a change and starts afresh
    return "every " + intervalSeconds(config) + "s" + (runAtStart(config) ? ", first at start" : "");
  }

  private static boolean runAtStart(Config config) {
    return Boolean.TRUE.equals(config.runAtStart())
        && !"cron".equals(config.mode())
        && !"sun".equals(config.mode());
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
    synchronized (this) {
      stopped = true;
      if (dailyLog != null) {
        dailyLog.close();
        dailyLog = null;
      }
    }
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
    if ("sun".equals(host.config().mode())) {
      GeoPoint here = placeOf(host, host.config()).orElse(null);
      if (here == null) {
        throw new NodeError(NO_PLACE);
      }
      SunSchedule sun = sunOf(host.config(), here);
      List<SunSchedule.Occurrence> next = sun.next(host.now());
      if (next.isEmpty()) {
        throw new NodeError(
            "The sun has no event of the chosen kinds within the next "
                + SunSchedule.LOOK_AHEAD_DAYS
                + " days from this place, so there is no run to trigger.");
      }
      for (SunSchedule.Occurrence o : next) {
        Message m = sunMessage(host, host.config(), here, o, host.now());
        ((ObjectNode) m.payload()).put("manual", true); // so flows can tell it from a run
        host.emit("out", m);
      }
      return;
    }
    host.emit("out", host.newMessage(payload(new ScheduledRun(host.now(), host.now()))));
  }

  /** The node's alarm says the last run could not be saved (the context is full). */
  private volatile boolean lastRunAlarm;

  private void tick(TriggerHost<Config> host, ScheduledRun run) {
    Config config = host.config();
    Duration bound = waitBound(config, run.scheduledAt(), previousScheduled);
    previousScheduled = run.scheduledAt();
    // One run at a time is handed on. A node whose inbox is at its limit makes the sender wait
    // inside the engine, where it can neither be told nor stopped: the runs after the first would
    // pile up there, not run and not counted. So a run that finds the one before it still being
    // handed on waits for it, as long as it would wait for room, and is then a missed run.
    boolean mine;
    try {
      mine = handing.tryLock(bound.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS);
    } catch (InterruptedException stopping) {
      Thread.currentThread().interrupt();
      return;
    }
    if (!mine) {
      missed(host, run.scheduledAt(), zoneOf(host, config), bound, "", STILL_SENDING);
      return; // its last run stays the one before: a restart does not hide the miss
    }
    Sent sent;
    try {
      sent =
          emitWaiting(
              host,
              bound,
              run.scheduledAt(),
              new java.util.function.Supplier<>() {
                boolean again;

                @Override
                public Message get() {
                  // a try after waiting for room says when it started
                  ScheduledRun r = again ? new ScheduledRun(run.scheduledAt(), host.now()) : run;
                  again = true;
                  return host.newMessage(payload(r));
                }
              });
    } finally {
      handing.unlock();
    }
    if (sent == Sent.STALE) return; // a disabled or replaced listener skips its runs
    if (sent == Sent.MISSED) {
      missed(host, run.scheduledAt(), zoneOf(host, config), bound, "");
      return; // its last run stays the one before: a restart does not hide the miss
    }
    // kept once the run was emitted (never before: a run refused for want of room would be
    // recorded as done)
    if (!keepLastRun(host, run)) return; // a stale listener: the new one goes on
    fired(host);
    ran(host);
  }

  /**
   * Notes that the run of {@code at} is being sent; false if this listener is stale. A full
   * context does not stop the run: only the note is missing (a stop while it is sent then cannot
   * be told apart, as before this note).
   */
  private static boolean firing(TriggerHost<Config> host, Instant at) {
    try {
      host.context(Context.Level.NODE).set(FIRING, JSON.getNodeFactory().stringNode(at.toString()));
    } catch (ContextFull e) {
      host.log().warn(contextFullText("the time of the run being sent", e));
    } catch (TriggerDisabled e) {
      return false;
    }
    return true;
  }

  /** The run being sent is done with (sent and saved, or missed). */
  private static void fired(TriggerHost<Config> host) {
    try {
      host.context(Context.Level.NODE).delete(FIRING);
    } catch (RuntimeException stale) {
      // best effort: a stale listener (TriggerDisabled) cannot write; the note then says "may
      // have run" at the next start, the safe side
    }
  }

  /**
   * A start that finds a run noted as being sent and not finished: the server stopped between
   * sending it and saving it, so its message may or may not have gone out. Taken as run (never a
   * second message for one scheduled time), and said in words: a warn line and the node's alarm,
   * with its event, until a run starts.
   */
  // An accepted edge: at a redeploy the new listener's start may find the old listener's note
  // while that one is mid-try (the note does not say which listener wrote it); it then says "may
  // have run" of a run that may well go out once, which is what the words say.
  private void unfinishedRun(TriggerHost<Config> host, Config config) {
    Context context = host.context(Context.Level.NODE);
    JsonNode v = context.get(FIRING);
    if (v == null || !v.isString()) return;
    Instant at;
    try {
      at = Instant.parse(v.asString());
    } catch (DateTimeException e) {
      context.delete(FIRING);
      return;
    }
    Instant last = lastRun(host);
    if (last == null || last.isBefore(at)) {
      try {
        context.set(LAST_RUN, JSON.getNodeFactory().stringNode(at.toString()));
      } catch (ContextFull e) {
        host.log().warn(contextFullText("the time of the last run", e));
      }
    }
    context.delete(FIRING);
    ZoneId zone;
    try {
      zone = "sun".equals(config.mode()) ? ZoneOffset.UTC : zoneOf(host, config);
    } catch (DateTimeException e) {
      zone = ZoneOffset.UTC;
    }
    String text =
        "The "
            + DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm", java.util.Locale.ROOT)
                .format(at.atZone(zone))
            + " run may have run: the server stopped while its message was being sent, so"
            + " whether it went out is not known. It is not run again (a scheduled time runs at"
            + " most once); check its flow if the run matters.";
    host.log().warn(text);
    try {
      host.alarm(text);
      missedAlarm = true;
    } catch (TriggerDisabled stale) {
      // a stale listener: the new one says it
    }
  }

  /** How an emit that waits for room ended. */
  enum Sent {
    EMITTED,
    MISSED,
    STALE
  }

  /**
   * The longest a run waits for room in the inboxes (the server short of memory): the lesser of a
   * minute and half the schedule's period, so a run never runs into the next one.
   */
  static final Duration MOST_WAIT = Duration.ofMinutes(1);

  /** {@link #MOST_WAIT}; tests shorten it. */
  Duration mostWait = MOST_WAIT;

  /** The previous run's scheduled time, for a cron schedule's period. */
  private volatile Instant previousScheduled;

  /**
   * @param before the previous run's scheduled time (a cron schedule's period), or null
   */
  Duration waitBound(Config config, Instant scheduledAt, Instant before) {
    Duration half;
    if ("interval".equals(config.mode()) || config.mode() == null || config.mode().isBlank()) {
      half = Duration.ofSeconds(intervalSeconds(config)).dividedBy(2);
    } else {
      // a cron expression runs at most once a minute: until a period is seen, half a minute
      half =
          before == null || !before.isBefore(scheduledAt)
              ? Duration.ofSeconds(30)
              : Duration.between(before, scheduledAt).dividedBy(2);
    }
    return half.compareTo(mostWait) < 0 ? half : mostWait;
  }

  /**
   * Emits, waiting for room while the inboxes refuse it (Overloaded: the server holds as many
   * message bytes as its memory allows), at most {@code bound}. Each try is a new message, so its
   * startedAt says when it ran. The run is noted as being sent ({@link #FIRING}) around each try
   * only, never while it waits: a stop while it waits leaves no note (the run certainly did not go
   * out, and is not taken as run), a stop during a try leaves one ("may have run"). EMITTED leaves
   * the note for the caller to clear once the last run is saved.
   */
  static Sent emitWaiting(
      TriggerHost<Config> host,
      Duration bound,
      Instant at,
      java.util.function.Supplier<Message> message) {
    long end = System.nanoTime() + bound.toNanos();
    while (true) {
      if (!firing(host, at)) return Sent.STALE;
      try {
        host.emit("out", message.get());
        return Sent.EMITTED;
      } catch (Overloaded busy) {
        fired(host); // refused: nothing went out
        long left = end - System.nanoTime();
        if (left <= 0) return Sent.MISSED;
        try {
          Thread.sleep(Math.max(1, Math.min(200, left / 1_000_000)));
        } catch (InterruptedException stopping) {
          Thread.currentThread().interrupt();
          return Sent.STALE;
        }
      } catch (TriggerDisabled e) {
        fired(host); // refused: nothing went out
        return Sent.STALE;
      }
    }
  }

  /** The node's alarm says runs were missed; ended by the next run that starts. */
  private volatile boolean missedAlarm;

  private int missedRuns;
  private Instant firstMissed;

  /**
   * A run that could not start within its wait: counted, in the node log, and the node's alarm (its
   * event) until a run starts. Never quiet: "the 02:00 job didn't run and nothing says why" is what
   * an operator would otherwise find a week later.
   */
  private void missed(
      TriggerHost<Config> host, Instant at, ZoneId zone, Duration waited, String event) {
    missed(host, at, zone, waited, event, NO_ROOM);
  }

  /** Why a run could not be handed on: the server's memory. */
  private static final String NO_ROOM =
      "the server was busy (its inboxes held as many messages as its memory allows)";

  /** Why a run could not be handed on: the run before it still has not been taken. */
  private static final String STILL_SENDING =
      "the run before it was still waiting to be taken (a node it sends to has as many messages"
          + " waiting as its inbox limit allows)";

  /** The run before this one is being handed on (or waits for room). */
  private final java.util.concurrent.locks.ReentrantLock handing =
      new java.util.concurrent.locks.ReentrantLock();

  private void missed(
      TriggerHost<Config> host,
      Instant at,
      ZoneId zone,
      Duration waited,
      String event,
      String why) {
    DateTimeFormatter hm = DateTimeFormatter.ofPattern("HH:mm", java.util.Locale.ROOT);
    String text;
    synchronized (this) {
      missedRuns++;
      if (firstMissed == null) firstMissed = at;
      text =
          "The "
              + hm.format(at.atZone(zone))
              + " "
              + event
              + "run did not start: "
              + why
              + " and the run waited "
              + seconds(waited)
              + " for room"
              + (missedRuns > 1
                  ? "; "
                      + missedRuns
                      + " runs missed since the "
                      + hm.format(firstMissed.atZone(zone))
                      + " run"
                  : "")
              + ". The schedule goes on with its next run.";
    }
    host.log().warn(text);
    try {
      host.alarm(text);
      missedAlarm = true;
    } catch (TriggerDisabled stale) {
      // a stale listener: the new one runs
    }
  }

  /** A run started: a missed-run alarm ends. */
  private void ran(TriggerHost<Config> host) {
    if (!missedAlarm) return;
    synchronized (this) {
      missedRuns = 0;
      firstMissed = null;
    }
    missedAlarm = false;
    if (!lastRunAlarm) {
      try {
        host.clearAlarm();
      } catch (TriggerDisabled stale) {
        // a stale listener
      }
    }
  }

  private static String seconds(Duration d) {
    if (d.toMillis() < 1000)
      return String.format(java.util.Locale.ROOT, "%.1f s", d.toMillis() / 1000.0);
    return Math.round(d.toMillis() / 1000.0) + " s";
  }

  /** Keeps the scheduled time of a run; false if this listener is stale and must not run it. */
  private boolean keepLastRun(TriggerHost<Config> host, ScheduledRun run) {
    // Kept once the run was emitted, so a run refused for want of room is never recorded as done
    // (a restart then does not hide it); a stop between the emit and this leaves the run noted as
    // being sent (FIRING), which the next start takes as run and says so. If the context refuses
    // it (full), the run has happened, with the node's alarm and a warn line.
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
        return false; // this listener is stale: the new one runs
      }
    } catch (TriggerDisabled e) {
      return false; // a stale listener skips its runs
    }
    return true;
  }

  // ---------------------------------------------------------------- mode sun

  /**
   * The sun events are worked out here, as instants; the engine's scheduler only waits for them. It
   * is given one cron expression at a time that matches exactly the next instant (second, minute,
   * hour, day and month, in UTC), and each run arms the one after. So the wall clock is read as
   * for any cron schedule: a clock step cannot make a run happen twice or more than a minute late.
   */
  static final String NO_PLACE =
      "Sun mode needs a place: set Latitude and Longitude, or the server's modcron.location";

  private Registration dailyLog;

  private boolean stopped;
  private LocalDate lastLoggedDay;
  private SunSchedule sun;
  private GeoPoint place;
  private ZoneId sunZone;

  /** The place of a sun schedule: both fields if given, else the server's place (read now). */
  private static Optional<GeoPoint> placeOf(TriggerHost<Config> host, Config config) {
    Optional<GeoPoint> explicit = explicitPlace(config);
    return explicit.isPresent() || !"sun".equals(config.mode()) ? explicit : host.location();
  }

  private static Optional<GeoPoint> explicitPlace(Config config) {
    Double lat = config.latitude();
    Double lon = config.longitude();
    if (lat == null || lon == null || lat.isNaN() || lon.isNaN()) {
      return Optional.empty();
    }
    try {
      return Optional.of(new GeoPoint(lat, lon));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  private static SunSchedule sunOf(Config config, GeoPoint place) {
    return new SunSchedule(
        place.latitude(),
        place.longitude(),
        eventIds(config).stream().map(SunEvent::byId).flatMap(Optional::stream).toList(),
        offsetMinutes(config));
  }

  /** The chosen events' ids, without repeats, as written (spaces and capitals forgiven). */
  private static Set<String> eventIds(Config config) {
    Set<String> ids = new LinkedHashSet<>();
    if (config.events() == null) {
      ids.add(SunEvent.SUNRISE.id());
      ids.add(SunEvent.SUNSET.id());
    } else {
      for (String id : config.events()) {
        if (!blank(id)) {
          ids.add(id.strip().toLowerCase(java.util.Locale.ROOT));
        }
      }
    }
    return ids;
  }

  private static int offsetMinutes(Config config) {
    return config.offsetMinutes() == null ? 0 : config.offsetMinutes();
  }

  private static ZoneId zoneOf(TriggerHost<Config> host, Config config) {
    return blank(config.timeZone()) ? host.timeZone() : ZoneId.of(config.timeZone().strip());
  }

  private void startSun(TriggerHost<Config> host, Config config, Instant lastRun)
      throws NodeError {
    GeoPoint here = placeOf(host, config).orElse(null);
    if (here == null) {
      throw new NodeError(NO_PLACE + ".");
    }
    if (eventIds(config).stream().noneMatch(id -> SunEvent.byId(id).isPresent())) {
      throw new NodeError("Sun mode has no event to run on: choose at least one of " + String.join(", ", SunEvent.ids()) + ".");
    }
    SunSchedule schedule = sunOf(config, here);
    ZoneId zone = zoneOf(host, config);
    Instant now = host.now();
    synchronized (this) {
      stopped = false;
      sun = schedule;
      place = here;
      sunZone = zone;
    }
    List<String> preview = schedule.preview(now, zone);
    host.log().info("Next runs: " + String.join(", ", preview.subList(0, preview.size() - 1)));
    host.log().info(preview.getLast());
    logDay(host, SunSchedule.solarDay(now));
    synchronized (this) {
      dailyLog =
          host.schedule()
              .cron(
                  "0 0 0 * * *",
                  ZoneOffset.UTC,
                  run -> logDay(host, SunSchedule.solarDay(run.scheduledAt())));
    }
    arm(host, lastRun, Boolean.TRUE.equals(config.runMissed()));
  }

  /** Says in the node log, once for the day, which chosen events the sun has none of. */
  private synchronized void logDay(TriggerHost<Config> host, LocalDate day) {
    if (stopped || day.equals(lastLoggedDay)) {
      return;
    }
    lastLoggedDay = day;
    String line = sun.noEventOn(day);
    if (line != null) {
      host.log().info(line);
    }
  }

  /**
   * Arms the next run: with {@code runMissed}, the latest run that fell due after {@code lastRun}
   * and up to now runs at once; otherwise the first run after now (and after {@code lastRun}).
   */
  private synchronized void arm(TriggerHost<Config> host, Instant lastRun, boolean runMissed) {
    if (stopped) {
      return;
    }
    Instant now = host.now();
    List<SunSchedule.Occurrence> missed = List.of();
    if (runMissed && lastRun != null && lastRun.isBefore(now)) {
      Instant from = lastRun;
      for (int i = 0; i < 100_000; i++) {
        List<SunSchedule.Occurrence> group = sun.next(from);
        if (group.isEmpty() || group.getFirst().at().isAfter(now)) {
          break;
        }
        missed = group;
        from = group.getFirst().at();
      }
    }
    Registration old = registration;
    if (!missed.isEmpty()) {
      List<SunSchedule.Occurrence> due = missed;
      Instant at = due.getFirst().at();
      registration =
          host.schedule()
              .cron(
                  atInstant(at),
                  ZoneOffset.UTC,
                  at.minusSeconds(1),
                  true,
                  run -> sunTick(host, due));
    } else {
      Instant after = lastRun != null && lastRun.isAfter(now) ? lastRun : now;
      List<SunSchedule.Occurrence> next = sun.next(after);
      if (next.isEmpty()) {
        registration = null;
        String text =
            "The sun has no event of the chosen kinds within "
                + SunSchedule.LOOK_AHEAD_DAYS
                + " days from this place: nothing is scheduled.";
        host.log().warn(text);
      } else {
        registration =
            host.schedule()
                .cron(atInstant(next.getFirst().at()), ZoneOffset.UTC, run -> sunTick(host, next));
      }
    }
    if (old != null) {
      old.close();
    }
  }

  /** A cron expression that matches exactly this second, in UTC (once a year: it is closed first). */
  static String atInstant(Instant at) {
    var t = at.atZone(ZoneOffset.UTC);
    return t.getSecond()
        + " "
        + t.getMinute()
        + " "
        + t.getHour()
        + " "
        + t.getDayOfMonth()
        + " "
        + t.getMonthValue()
        + " *";
  }

  private void sunTick(TriggerHost<Config> host, List<SunSchedule.Occurrence> due) {
    Instant at = due.getFirst().at();
    // Each message on its own: one the inboxes refuse (the server short of memory) waits for room
    // up to a minute, then is a missed run, said by the node's alarm; the schedule goes on with the
    // next. A disabled trigger is stopped, which makes arm do nothing.
    boolean any = false;
    for (SunSchedule.Occurrence o : due) {
      Sent sent =
          emitWaiting(host, mostWait, at, () -> sunMessage(host, host.config(), place, o, o.at()));
      if (sent == Sent.STALE) return;
      if (sent == Sent.EMITTED) {
        // saved at the first event sent (a scheduled time runs at most once), the note cleared
        if (!any && !keepLastRun(host, new ScheduledRun(at, host.now()))) return; // stale
        fired(host);
      }
      if (sent == Sent.MISSED) {
        missed(
            host, o.at(), sunZone != null ? sunZone : ZoneOffset.UTC, mostWait, o.event().words() + " ");
      } else {
        any = true;
      }
    }
    if (any) ran(host);
    arm(host, at, false);
  }

  private Message sunMessage(
      TriggerHost<Config> host,
      Config config,
      GeoPoint where,
      SunSchedule.Occurrence o,
      Instant at) {
    ZoneId zone = sunZone != null ? sunZone : zoneOf(host, config);
    ObjectNode payload = JSON.createObjectNode();
    payload.put("event", o.event().id());
    payload.put("at", written(at, zone));
    payload.put("scheduledFor", written(o.scheduledFor(), zone));
    payload.put("offsetMinutes", offsetMinutes(config));
    payload.put("latitude", where.latitude());
    payload.put("longitude", where.longitude());
    return host.newMessage(payload).withTags(Set.of(o.event().id()));
  }

  /** ISO 8601 with the zone's offset, always with seconds: 2027-03-28T06:12:09+01:00. */
  private static String written(Instant instant, ZoneId zone) {
    return DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(instant.atZone(zone));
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
    if (config.mode() != null && !List.of("interval", "cron", "sun").contains(config.mode())) {
      problems.add(Problem.error("mode", "Choose interval, cron or sun."));
    }
    if ("sun".equals(config.mode())) {
      validateSun(config, draft, problems);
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
    } else if (config.intervalSeconds() != null && config.intervalSeconds() < 1) {
      problems.add(Problem.error("intervalSeconds", "The interval is at least 1 second."));
    }
    if (("cron".equals(config.mode()) || "sun".equals(config.mode())) && !blank(config.timeZone())) {
      try {
        ZoneId.of(config.timeZone().strip());
      } catch (DateTimeException e) {
        problems.add(Problem.error("timeZone", "Unknown time zone: " + config.timeZone()));
      }
    }
    return problems;
  }

  private static void validateSun(Config config, DraftView draft, List<Problem> problems) {
    Double latitude = config.latitude();
    Double longitude = config.longitude();
    boolean noLatitude = latitude == null || latitude.isNaN();
    boolean noLongitude = longitude == null || longitude.isNaN();
    Double effective = latitude;
    if (noLatitude && noLongitude) {
      Optional<GeoPoint> server = draft == null ? Optional.empty() : draft.location();
      if (server.isEmpty()) {
        problems.add(Problem.error("latitude", NO_PLACE + "."));
      }
      effective = server.map(GeoPoint::latitude).orElse(null);
    } else if (noLatitude) {
      problems.add(Problem.error("latitude", "Latitude is empty: give both Latitude and Longitude, or neither for the server's place."));
    } else if (noLongitude) {
      problems.add(Problem.error("longitude", "Longitude is empty: give both Latitude and Longitude, or neither for the server's place."));
    }
    if (!noLatitude && (latitude < -90 || latitude > 90 || latitude.isInfinite())) {
      problems.add(Problem.error("latitude", "Latitude is from -90 (south) to 90 (north) degrees."));
    } else if (effective != null && Math.abs(effective) > 72) {
      problems.add(
          Problem.warning(
              "latitude",
              "Beyond 72° north or south the times can be off by more than about two minutes."));
    }
    if (!noLongitude && (longitude < -180 || longitude > 180 || longitude.isInfinite())) {
      problems.add(Problem.error("longitude", "Longitude is from -180 (west) to 180 (east) degrees."));
    }
    Set<String> ids = eventIds(config);
    if (ids.isEmpty()) {
      problems.add(Problem.error("events", "Choose at least one event: " + String.join(", ", SunEvent.ids()) + "."));
    }
    // An id that is not one of the choices is refused by the server's own check of a multi-choice.
    if (config.offsetMinutes() != null && Math.abs(config.offsetMinutes()) > 1440) {
      problems.add(Problem.error("offsetMinutes", "The offset is at most a day: -1440 to 1440 minutes."));
    }
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    // a sun schedule tags each message with its event (sunrise, sunset, ...); the others add none
    if (!"sun".equals(c.mode())) return com.modcron.node.Facts.none();
    java.util.List<com.modcron.node.Fact> adds = new java.util.ArrayList<>();
    for (String id : eventIds(c))
      SunEvent.byId(id).ifPresent(e -> adds.add(com.modcron.node.Fact.addsTag(e.id())));
    return com.modcron.node.Facts.of(adds);
  }
}
