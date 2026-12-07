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
        "Sends a message at a fixed interval, on a calendar schedule written as a cron"
            + " expression with a time zone (the server's time zone unless the node has one), or"
            + " at events of the sun (mode sun, below). In the other two modes the"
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
            + " schedule; it takes no payload."
            + " Mode sun: runs at sunrise, sunset, the three dawns and dusks (civil, nautical,"
            + " astronomical), solar noon, and the golden hour (the sun 6°"
            + " above the horizon), as seen from a Latitude and Longitude, each shifted by an"
            + " offset in minutes (negative: before). The times come from NOAA's solar position"
            + " formulas and are right to within about two minutes between 72° north and 72° south. They"
            + " are the same instants whatever the time zone; the node's time zone, or the"
            + " server's, only decides how the times in the message and the node log are written."
            + " Each run's payload is 'event', 'at' (the exact time of the run, offset included),"
            + " 'scheduledFor' (the time of the sun event itself, before the offset),"
            + " 'offsetMinutes', 'latitude' and 'longitude', and its tag is the event's name"
            + " (sunrise, sunset, civil-dawn, nautical-dawn, astronomical-dawn, civil-dusk,"
            + " nautical-dusk, astronomical-dusk, solar-noon, evening-golden-hour-start,"
            + " morning-golden-hour-end). Events that fall in the same second each send their own"
            + " message. A day on which the sun never reaches an event's height (polar day or"
            + " night, or no astronomical dusk in a high-latitude summer) has no run of it and is"
            + " not an error: the node log says so once that day, in words. At start the node log"
            + " lists the next five runs and the days without an event in the next 30. The rest"
            + " (no run twice, 'Run a missed run at start', a deploy that changes the schedule"
            + " starting it afresh) is as for a cron schedule. Triggered by hand in mode sun, it"
            + " sends the next run's messages now, with 'at' set to now, 'scheduledFor' the real"
            + " time of the event and 'manual' true, so a flow can tell it from a run.")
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
              options = {"interval", "cron", "sun"},
              defaultValue = "\"interval\"",
              help =
                  "interval: every so many seconds. cron: a calendar schedule. sun: sunrise,"
                      + " sunset and the like, from a place on Earth.")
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
              showWhen = "mode=cron|sun",
              help =
                  "A time zone name such as Europe/London. Empty: the server's time zone (its"
                      + " setting modcron.time-zone, UTC unless set; GET /server says which as"
                      + " timeZone). Before 0.3.0, empty meant the machine's local time zone; to"
                      + " keep that after an upgrade, set modcron.time-zone to it, or fill this"
                      + " in. In mode sun a sun event is the same instant everywhere, so the zone"
                      + " only decides how the times in the message and the node log are written.")
          String timeZone,
      @Field(
              label = "Run a missed run at start",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "mode=cron|sun",
              help =
                  "On: if a run fell due while the server was down (or the node was being"
                      + " deployed), the latest such run happens once when it starts, with its own"
                      + " scheduledAt. Off: missed runs are skipped. A deploy that changes the cron"
                      + " expression or the time zone starts the schedule afresh, from the deploy:"
                      + " a time the new schedule has before it (08:00 when 09:00 becomes 08:00 at"
                      + " 10:00) is not a missed run, and the first run is the next match.")
          Boolean runMissed,
      @Field(
              label = "Latitude",
              kind = FieldKind.NUMBER,
              showWhen = "mode=sun",
              help =
                  "Where the sun is watched from, in decimal degrees: north is positive, south"
                      + " negative, from -90 to 90. Empty (with Longitude empty too): the server's"
                      + " place, its setting modcron.location. Four decimals is about 10 m and plenty. The"
                      + " times are right to within about two minutes between 72° north and 72° south.")
          Double latitude,
      @Field(
              label = "Longitude",
              kind = FieldKind.NUMBER,
              showWhen = "mode=sun",
              help =
                  "Where the sun is watched from, in decimal degrees: east is positive, west"
                      + " negative, from -180 to 180. Empty (with Latitude empty too): the server's"
                      + " place, its setting modcron.location. Four decimals is about 10 m and plenty.")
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
                  "The events to run on: sunrise, sunset, civil-dawn, nautical-dawn,"
                      + " astronomical-dawn, civil-dusk, nautical-dusk, astronomical-dusk,"
                      + " solar-noon, evening-golden-hour-start (the sun comes down to 6° above"
                      + " the horizon) and morning-golden-hour-end (the sun has risen to"
                      + " 6°). Civil, nautical and astronomical twilight begin and end with the"
                      + " sun's centre 6°, 12° and 18° below the horizon. Each event sends its own"
                      + " message, tagged with its name. A day on which the sun never gets to the"
                      + " event's height has no run of it; the node log says so.")
          List<String> events,
      @Field(
              label = "Offset (minutes)",
              kind = FieldKind.NUMBER,
              defaultValue = "0",
              showWhen = "mode=sun",
              help =
                  "Minutes after the event; negative is before (-30 is 30 minutes before sunset)."
                      + " One offset for every event chosen, from -1440 to 1440. An offset can"
                      + " move a run across midnight.")
          Integer offsetMinutes) {

    /** A Schedule as saved before mode sun: the five fields it had. */
    public Config(
        String mode,
        Integer intervalSeconds,
        String cron,
        String timeZone,
        Boolean runMissed) {
      this(mode, intervalSeconds, cron, timeZone, runMissed, null, null, null, null);
    }
  }

  private static final JsonMapper JSON = JsonMapper.builder().build();

  private Registration registration;

  @Override
  public void start(TriggerHost<Config> host) {
    Config config = host.config();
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
    if (!keepLastRun(host, run)) {
      return;
    }
    try {
      host.emit("out", host.newMessage(payload(run)));
    } catch (TriggerDisabled e) {
      // A disabled trigger skips its runs.
    }
  }

  /** Keeps the scheduled time of a run; false if this listener is stale and must not run it. */
  private boolean keepLastRun(TriggerHost<Config> host, ScheduledRun run) {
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
        eventIds(config).stream().map(id -> SunEvent.byId(id).orElseThrow()).toList(),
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
    if (!keepLastRun(host, new ScheduledRun(at, host.now()))) {
      return;
    }
    // Each message on its own: one refused (the flow is full: Overloaded, a kind of TriggerDisabled)
    // skips that message only, and the schedule goes on with the next run. A disabled trigger is
    // stopped, which makes arm do nothing.
    for (SunSchedule.Occurrence o : due) {
      try {
        host.emit("out", sunMessage(host, host.config(), place, o, o.at()));
      } catch (TriggerDisabled e) {
        host.log()
            .warn(
                "The "
                    + o.event().words()
                    + " run at "
                    + DateTimeFormatter.ofPattern("HH:mm", java.util.Locale.ROOT)
                        .format(o.at().atZone(sunZone != null ? sunZone : ZoneOffset.UTC))
                    + " skipped: the flow is full ("
                    + e.getMessage()
                    + ").");
      }
    }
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

  /** " (did you mean sunrise?)" for the event id nearest to a typo, if one is near; else "". */
  private static String closest(String id) {
    String best = null;
    int bestDistance = Integer.MAX_VALUE;
    for (String known : SunEvent.ids()) {
      int d = distance(id, known);
      if (d < bestDistance) {
        bestDistance = d;
        best = known;
      }
    }
    return best != null && bestDistance <= Math.max(2, id.length() / 3)
        ? " (did you mean " + best + "?)"
        : "";
  }

  private static int distance(String a, String b) {
    int[] row = new int[b.length() + 1];
    for (int j = 0; j <= b.length(); j++) {
      row[j] = j;
    }
    for (int i = 1; i <= a.length(); i++) {
      int diagonal = row[0];
      row[0] = i;
      for (int j = 1; j <= b.length(); j++) {
        int above = row[j];
        row[j] = Math.min(Math.min(row[j] + 1, row[j - 1] + 1), diagonal + (a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1));
        diagonal = above;
      }
    }
    return row[b.length()];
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
    for (String id : ids) {
      if (SunEvent.byId(id).isEmpty()) {
        problems.add(
            Problem.error(
                "events",
                "Unknown event '"
                    + id
                    + "'"
                    + closest(id)
                    + ". The events are "
                    + String.join(", ", SunEvent.ids())
                    + "."));
      }
    }
    if (config.offsetMinutes() != null && Math.abs(config.offsetMinutes()) > 1440) {
      problems.add(Problem.error("offsetMinutes", "The offset is at most a day: -1440 to 1440 minutes."));
    }
  }
}
