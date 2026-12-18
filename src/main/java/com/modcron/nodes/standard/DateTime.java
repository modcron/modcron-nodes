// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.time.DateTimeException;
import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.FormatStyle;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;
import java.time.temporal.WeekFields;
import java.util.ArrayList;
import java.util.IllformedLocaleException;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "date-time",
    name = "Date/Time",
    category = "data",
    icon = "calendar-time",
    simulateSafe = true,
    description =
        """
        Works with dates and times, on java.time. 'now' is the current time, 'parse' reads a \
        value, 'format' writes one, and 'add', 'difference', 'convert zone' and 'start of' \
        work out another.

        ## What it does

        Operations:

        - 'now' is the current time.
        - 'parse' reads the value (an ISO-8601 text, a text in the Format pattern, or epoch \
        milliseconds or seconds) and gives it as ISO text with its offset, or as epoch.
        - 'format' writes it as a pattern (`dd/MM/yyyy HH:mm`) or a style (short, medium, \
        long, full) in a Locale.
        - 'add' adds or subtracts years, months, weeks, days, hours, minutes or seconds: \
        calendar units follow the time zone, so one day across a clock change is 23 or 25 \
        hours, as people mean it, and 31 January + 1 month is the end of February.
        - 'difference' says how long it is from the value to Other value, in a unit or as an \
        ISO duration.
        - 'convert zone' gives the same moment in another time zone.
        - 'start of' gives the start of the day, week, month or year in the time zone.

        ## Good to know

        A time without a zone is read in Time zone; empty, that is the server's time zone, and \
        the result says which it was.

        A local time that does not exist (the clock goes forward) moves to the later valid \
        time, and one that happens twice (the clock goes back) takes the earlier offset, or \
        the later by setting.

        ## Errors

        A value that cannot be read goes to the error output with the value and the format \
        expected.

        It changes nothing outside the message, so it is safe to simulate.""")
public class DateTime implements ProcessNode<DateTime.Config> {
  static final List<String> OPERATIONS =
      List.of("now", "parse", "format", "add", "difference", "convert zone", "start of");
  static final List<String> ADD_UNITS =
      List.of("years", "months", "weeks", "days", "hours", "minutes", "seconds");
  static final List<String> DIFFERENCE_UNITS =
      List.of(
          "years", "months", "weeks", "days", "hours", "minutes", "seconds", "milliseconds",
          "ISO duration");
  static final List<String> START_OF = List.of("day", "week", "month", "year");
  static final List<String> OUTPUTS = List.of("ISO text", "epoch milliseconds", "epoch seconds");
  static final List<String> STYLES = List.of("short", "medium", "long", "full");
  static final String ISO = "iso";
  static final Pattern SPACE_SEPARATED = Pattern.compile("^\\d{4}-\\d{2}-\\d{2} \\d.*");

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {
                "now", "parse", "format", "add", "difference", "convert zone", "start of"
              },
              defaultValue = "\"now\"",
              help =
                  "What to do.\n\n"
                  + "- now: the current time.\n"
                  + "- parse: read the value.\n"
                  + "- format: write it as text.\n"
                  + "- add: add or subtract an amount.\n"
                  + "- difference: from the value to Other value.\n"
                  + "- convert zone: the same moment in Time zone.\n"
                  + "- start of: the start of the day, week, month or year.")
          String operation,
      @Field(
              label = "Value",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "operation!=now",
              help =
                  "The path of the value to work on: an ISO-8601 text such as "
                  + "2026-06-15T14:30:00Z, 2026-06-15T14:30 or 2026-06-15 (a space "
                  + "may stand for the T), a text in the Format pattern, or a number "
                  + "of epoch milliseconds or seconds (see Epoch unit).\n\n"
                  + "Empty: the current time.")
          String value,
      @Field(
              label = "Format",
              kind = FieldKind.TEXT,
              showWhen = "operation=parse|format",
              help =
                  "parse: how the value is written: iso (the default, any ISO-8601 "
                  + "form), epoch (a number, or text holding one, in Epoch unit), an "
                  + "ISO name such as ISO_LOCAL_DATE_TIME, or a pattern such as "
                  + "dd/MM/yyyy HH:mm (letters as java.time.format.DateTimeFormatter "
                  + "says; text in 'single quotes').\n\n"
                  + "format: the pattern to write, or a style: short, medium, long "
                  + "or full. Empty: ISO text.")
          String format,
      @Field(
              label = "Epoch unit",
              kind = FieldKind.SELECT,
              options = {"milliseconds", "seconds"},
              defaultValue = "\"milliseconds\"",
              showWhen = "operation!=now",
              help = "How a number is read, and how epoch output is written. Default milliseconds.")
          String epochUnit,
      @Field(
              label = "Locale",
              kind = FieldKind.TEXT,
              defaultValue = "\"en\"",
              showWhen = "operation=parse|format|start of",
              help =
                  "The language of month and day names, and which day the week starts on, as a"
                      + " language tag such as en, en-GB, de-DE or fr-FR. Default en (weeks start on"
                      + " Sunday; en-GB, de-DE and fr-FR start them on Monday).")
          String locale,
      @Field(
              label = "Time zone",
              kind = FieldKind.TEXT,
              help =
                  "A time zone name such as Europe/London or America/New_York, or "
                  + "an offset such as +02:00. Empty (the default): the server's "
                  + "time zone (the server's modcron.time-zone setting); the "
                  + "result's zone says which (for example UTC, the server's time "
                  + "zone).\n\n"
                  + "A time with no zone of its own is read in it, and results are "
                  + "written in it. With a zone named, clock changes apply; with it "
                  + "empty, a value that carries an offset keeps that offset.")
          String timeZone,
      @Field(
              label = "Local time that happens twice",
              kind = FieldKind.SELECT,
              options = {"earlier", "later"},
              defaultValue = "\"earlier\"",
              showWhen = "operation!=now",
              help =
                  "When the clock goes back, a local time such as 01:30 happens "
                  + "twice. earlier (the default) takes the first one (before the "
                  + "change); later takes the second.\n\n"
                  + "For example in Europe/London on 25 October 2026, 01:30 is "
                  + "+01:00 (earlier) or +00:00 (later). A local time that does not "
                  + "exist (the clock goes forward: 01:30 on 29 March 2026 in "
                  + "Europe/London) moves to the later valid time, 02:30, whichever "
                  + "you choose.")
          String ambiguous,
      @Field(
              label = "Amount",
              kind = FieldKind.TEXT,
              templates = true,
              defaultValue = "\"1\"",
              showWhen = "operation=add",
              help =
                  "How many units to add; a negative number subtracts. A whole number, or a"
                      + " {{path}} that holds one.")
          String amount,
      @Field(
              label = "Unit",
              kind = FieldKind.SELECT,
              options = {"years", "months", "weeks", "days", "hours", "minutes", "seconds"},
              defaultValue = "\"days\"",
              showWhen = "operation=add",
              help =
                  "How much a unit is.\n\n"
                  + "- years, months, weeks and days follow the calendar of the time "
                  + "zone (a day is 23 or 25 hours across a clock change; 31 January "
                  + "+ 1 month is the last day of February).\n"
                  + "- hours, minutes and seconds are exact time.")
          String unit,
      @Field(
              label = "Other value",
              kind = FieldKind.PATH,
              showWhen = "operation=difference",
              help =
                  "The path of the second value, read as Value is. The difference is Other value"
                      + " minus Value: positive when Other value is later.")
          String other,
      @Field(
              label = "Difference in",
              kind = FieldKind.SELECT,
              options = {
                "years", "months", "weeks", "days", "hours", "minutes", "seconds", "milliseconds",
                "ISO duration"
              },
              defaultValue = "\"days\"",
              showWhen = "operation=difference",
              help =
                  "The unit of the number of whole units between the two (cut towards zero): years,"
                      + " months, weeks and days by the calendar of the time zone, the others in"
                      + " exact time. ISO duration gives the exact time as text, such as PT36H.")
          String differenceIn,
      @Field(
              label = "Start of",
              kind = FieldKind.SELECT,
              options = {"day", "week", "month", "year"},
              defaultValue = "\"day\"",
              showWhen = "operation=start of",
              help =
                  "The start of the day, week, month or year the value falls in, in the time zone"
                      + " (a day that begins in a clock change begins at the later valid time).")
          String startOf,
      @Field(
              label = "Week starts on Monday",
              kind = FieldKind.BOOLEAN,
              showWhen = "operation=start of",
              help =
                  "Off (the default): the week starts on the day the Locale says. On: it starts on"
                      + " Monday whatever the Locale.")
          Boolean weekStartsOnMonday,
      @Field(
              label = "Output",
              kind = FieldKind.SELECT,
              options = {"ISO text", "epoch milliseconds", "epoch seconds"},
              defaultValue = "\"ISO text\"",
              showWhen = "operation!=format",
              help =
                  "How a moment is written: ISO text with its offset, such as"
                      + " 2026-06-15T14:30:00+01:00 (the default), or a number of epoch milliseconds"
                      + " or seconds. difference always gives a number or an ISO duration.")
          String output,
      @Field(
              label = "Result at",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.date\"",
              help =
                  "Where the result is put: a path under payload. Default payload.date; payload"
                      + " replaces the whole payload.")
          String resultAt,
      @Field(
              label = "Say the time zone",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              help =
                  "On (the default): the time zone the node worked in is put "
                  + "beside the result as {name, source}, such as {name: UTC, "
                  + "source: the server's time zone}, at Result at followed by Zone "
                  + "(payload.date gives payload.dateZone).\n\n"
                  + "When simulated it shows it, so you see which zone an empty Time "
                  + "zone meant. Nothing is put beside a result that is the whole "
                  + "payload.")
          Boolean writeZone,
      @Field(
              label = "Zone at",
              kind = FieldKind.PATH,
              showWhen = "writeZone=true",
              help =
                  "A path under payload for the time zone, instead of Result at followed by Zone."
                      + " Empty (the default): beside the result.")
          String zoneAt) {}

  /**
   * Where the zone is written: Zone at, or beside the result as {@code <Result at>Zone} (the result
   * at payload.date gives payload.dateZone), so no field of the message is overwritten by
   * surprise. Null when it is switched off, or when the result is the whole payload (nothing to put
   * it beside).
   */
  static String zonePath(Config c) {
    if (Boolean.FALSE.equals(c.writeZone())) return null;
    if (!blank(c.zoneAt())) return c.zoneAt().strip();
    String result = blank(c.resultAt()) ? "payload.date" : c.resultAt().strip();
    return result.equals("payload") ? null : result + "Zone";
  }

  // ---------------------------------------------------------------- handler

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = c.operation() == null ? "now" : c.operation();
    Context x = new Context(c, in, host);
    JsonNode result =
        switch (op) {
          case "parse" -> x.moment(x.read(in, c.value()));
          case "format" -> x.text(x.read(in, c.value()));
          case "add" -> x.moment(x.add(x.read(in, c.value())));
          case "difference" -> x.difference();
          case "convert zone" -> x.moment(x.convert(x.read(in, c.value())));
          case "start of" -> x.moment(x.startOf(x.read(in, c.value())));
          default -> x.moment(x.zoned(host.now()));
        };
    String at = blank(c.resultAt()) ? "payload.date" : c.resultAt().strip();
    Message out = in.withValueAt(at, result);
    String zoneAt = zonePath(c);
    if (zoneAt != null) {
      var zone = host.json().objectNode();
      zone.put("name", x.zone.getId());
      zone.put("source", x.named == null ? "the server's time zone" : "the time zone set in Time zone");
      out = out.withValueAt(zoneAt, zone);
    }
    return Outputs.to("out", out);
  }

  /** What one message's work shares: the settings read once, and words for the preview. */
  private final class Context {
    final Config c;
    final Message current;
    final NodeHost<Config> host;
    final ZoneId named;
    final ZoneId zone;
    final Locale locale;
    final boolean later;
    final boolean epochSeconds;

    Context(Config c, Message in, NodeHost<Config> host) throws NodeError {
      this.c = c;
      this.current = in;
      this.host = host;
      try {
        this.named = blank(c.timeZone()) ? null : zoneOf(c.timeZone());
        this.locale = localeOf(c.locale());
      } catch (DateTimeException | IllformedLocaleException e) {
        throw new NodeError(e.getMessage(), e);
      }
      this.zone = named != null ? named : host.timeZone();
      this.later = "later".equals(c.ambiguous());
      this.epochSeconds = "seconds".equals(c.epochUnit());
    }

    ZonedDateTime zoned(Instant instant) {
      return instant.atZone(zone);
    }

    // ---------------------------------------------------------------- reading

    /** The moment the value at the path is; the current time if the path is empty. */
    ZonedDateTime read(Message in, String path) throws NodeError {
      if (blank(path)) return zoned(host.now());
      JsonNode v = in.valueAt(path.strip());
      if (v == null || v.isMissingNode() || v.isNull())
        throw new NodeError("There is no value at " + path.strip() + " in the message.");
      return read(v, path.strip());
    }

    ZonedDateTime read(JsonNode v, String where) throws NodeError {
      String format = blank(c.format()) ? ISO : c.format().strip();
      if (v.isNumber()) return epoch(v.asDouble(), where);
      if (!v.isString())
        throw new NodeError(
            "The value at "
                + where
                + " is not text or a number (it is "
                + v.getNodeType().name().toLowerCase(Locale.ROOT)
                + ").");
      String text = v.asString().strip();
      // the format applies to "parse" only; the other operations read ISO text or epoch
      boolean patterned = "parse".equals(c.operation()) && !format.equalsIgnoreCase(ISO);
      if (patterned && format.equalsIgnoreCase("epoch")) {
        try {
          return epoch(Double.parseDouble(text), where);
        } catch (NumberFormatException e) {
          throw unreadable(text, "a number of epoch " + (epochSeconds ? "seconds" : "milliseconds"));
        }
      }
      try {
        return patterned ? parsePattern(text, format) : parseIso(text);
      } catch (DateTimeException e) {
        throw unreadable(text, expected(patterned ? format : ISO));
      }
    }

    private ZonedDateTime epoch(double n, String where) throws NodeError {
      try {
        long ms = epochSeconds ? Math.round(n * 1000) : Math.round(n);
        return zoned(Instant.ofEpochMilli(ms));
      } catch (DateTimeException | ArithmeticException e) {
        throw new NodeError(
            "The number at " + where + " is not a time: " + (long) n + " epoch "
                + (epochSeconds ? "seconds" : "milliseconds") + " is out of range.");
      }
    }

    ZonedDateTime parseIso(String text) {
      String t = SPACE_SEPARATED.matcher(text).matches() ? text.replaceFirst(" ", "T") : text;
      try {
        return placed(DateTimeFormatter.ISO_DATE_TIME.parseBest(t, ZonedDateTime::from, LocalDateTime::from));
      } catch (DateTimeParseException e) {
        return placed(LocalDate.parse(t, DateTimeFormatter.ISO_LOCAL_DATE).atStartOfDay());
      }
    }

    ZonedDateTime parsePattern(String text, String format) {
      DateTimeFormatter f = formatter(format, locale);
      Object got =
          f.parseBest(
              text,
              ZonedDateTime::from,
              LocalDateTime::from,
              LocalDate::from,
              LocalTime::from);
      if (got instanceof LocalTime)
        throw new DateTimeException("the pattern gives a time of day and no date");
      return placed(got);
    }

    /** A parsed value as a moment: with its own zone or offset, or read in the working zone. */
    private ZonedDateTime placed(Object parsed) {
      if (parsed instanceof ZonedDateTime z) {
        // a time zone named in the node wins: the same moment, written there
        return named != null ? z.withZoneSameInstant(named) : z;
      }
      LocalDateTime local =
          parsed instanceof LocalDate d ? d.atStartOfDay() : (LocalDateTime) parsed;
      return settle(ZonedDateTime.of(local, zone));
    }

    /** A local time that occurs twice takes the offset the setting chooses. */
    ZonedDateTime settle(ZonedDateTime z) {
      return later ? z.withLaterOffsetAtOverlap() : z.withEarlierOffsetAtOverlap();
    }

    // ---------------------------------------------------------------- writing

    JsonNode moment(ZonedDateTime z) {
      String out = blank(c.output()) ? OUTPUTS.getFirst() : c.output();
      return switch (out) {
        case "epoch milliseconds" -> host.json().numberNode(z.toInstant().toEpochMilli());
        case "epoch seconds" -> host.json().numberNode(z.toInstant().getEpochSecond());
        default -> host.json().stringNode(DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(z));
      };
    }

    JsonNode text(ZonedDateTime z) throws NodeError {
      String f = blank(c.format()) ? ISO : c.format().strip();
      try {
        if (f.equalsIgnoreCase(ISO)) return host.json().stringNode(DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(z));
        if (STYLES.contains(f.toLowerCase(Locale.ROOT)))
          return host.json()
              .stringNode(
                  DateTimeFormatter.ofLocalizedDateTime(
                          FormatStyle.valueOf(f.toUpperCase(Locale.ROOT)))
                      .withLocale(locale)
                      .format(z));
        return host.json().stringNode(formatter(f, locale).format(z));
      } catch (DateTimeException | IllegalArgumentException e) {
        throw new NodeError(
            "The format '" + f + "' cannot write this value: " + e.getMessage() + ".", e);
      }
    }

    // ---------------------------------------------------------------- the operations

    ZonedDateTime add(ZonedDateTime z) throws NodeError {
      long n = amount();
      String unit = blank(c.unit()) ? "days" : c.unit();
      try {
        return switch (unit) {
          case "years" -> settle(z.plusYears(n));
          case "months" -> settle(z.plusMonths(n));
          case "weeks" -> settle(z.plusWeeks(n));
          case "days" -> settle(z.plusDays(n));
          case "hours" -> z.plusHours(n);
          case "minutes" -> z.plusMinutes(n);
          case "seconds" -> z.plusSeconds(n);
          default -> throw new NodeError("Unit is " + String.join(", ", ADD_UNITS) + ".");
        };
      } catch (DateTimeException | ArithmeticException e) {
        throw new NodeError(
            "Adding " + n + " " + unit + " takes the time out of the range that can be written.", e);
      }
    }

    long amount() throws NodeError {
      String text = blank(c.amount()) ? "1" : c.amount();
      String rendered;
      try {
        rendered = Path.render(text, current).strip();
      } catch (IllegalArgumentException e) {
        throw new NodeError("Amount: " + e.getMessage(), e);
      }
      try {
        return Long.parseLong(rendered);
      } catch (NumberFormatException e) {
        throw new NodeError(
            "Amount '" + Paths.shown(text, current, rendered) + "' is not a whole number (a negative number subtracts).");
      }
    }

    JsonNode difference() throws NodeError {
      ZonedDateTime from = read(current, c.value());
      if (blank(c.other()))
        throw new NodeError("Other value is empty: name the path of the second value.");
      ZonedDateTime to = read(current, c.other());
      String unit = blank(c.differenceIn()) ? "days" : c.differenceIn();
      // the calendar is the time zone's: both moments are looked at in it
      ZonedDateTime a = from;
      ZonedDateTime b = to.withZoneSameInstant(a.getZone());
      return switch (unit) {
        case "years" -> host.json().numberNode(ChronoUnit.YEARS.between(a, b));
        case "months" -> host.json().numberNode(ChronoUnit.MONTHS.between(a, b));
        case "weeks" -> host.json().numberNode(ChronoUnit.WEEKS.between(a, b));
        case "days" -> host.json().numberNode(ChronoUnit.DAYS.between(a, b));
        case "hours" -> host.json().numberNode(ChronoUnit.HOURS.between(a, b));
        case "minutes" -> host.json().numberNode(ChronoUnit.MINUTES.between(a, b));
        case "seconds" -> host.json().numberNode(ChronoUnit.SECONDS.between(a, b));
        case "milliseconds" -> host.json().numberNode(ChronoUnit.MILLIS.between(a, b));
        default -> host.json().stringNode(Duration.between(a, b).toString());
      };
    }

    ZonedDateTime convert(ZonedDateTime z) {
      return z.withZoneSameInstant(zone);
    }

    ZonedDateTime startOf(ZonedDateTime z) throws NodeError {
      ZonedDateTime day = settle(z.toLocalDate().atStartOfDay(z.getZone()));
      String what = blank(c.startOf()) ? "day" : c.startOf();
      return switch (what) {
        case "week" -> settle(
            z.toLocalDate().with(TemporalAdjusters.previousOrSame(firstDayOfWeek())).atStartOfDay(z.getZone()));
        case "month" -> settle(z.toLocalDate().withDayOfMonth(1).atStartOfDay(z.getZone()));
        case "year" -> settle(z.toLocalDate().withDayOfYear(1).atStartOfDay(z.getZone()));
        default -> day;
      };
    }

    DayOfWeek firstDayOfWeek() {
      if (Boolean.TRUE.equals(c.weekStartsOnMonday())) return DayOfWeek.MONDAY;
      return WeekFields.of(locale).getFirstDayOfWeek();
    }
  }

  // ---------------------------------------------------------------- shared

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  static ZoneId zoneOf(String text) {
    String t = text.strip();
    try {
      return ZoneId.of(t);
    } catch (DateTimeException e) {
      throw new DateTimeException(
          "'" + t + "' is not a time zone: write a name such as Europe/London or an offset such as +02:00.");
    }
  }

  static Locale localeOf(String text) {
    String t = blank(text) ? "en" : text.strip();
    try {
      return new Locale.Builder().setLanguageTag(t).build();
    } catch (IllformedLocaleException e) {
      throw new IllformedLocaleException(
          "'" + t + "' is not a locale: write a language tag such as en, en-GB or de-DE.");
    }
  }

  /** A formatter for a pattern or ISO name, strict about dates that do not exist (31/02). */
  static DateTimeFormatter formatter(String format, Locale locale) {
    DateTimeFormatter named = isoName(format);
    if (named != null) return named;
    return DateTimeFormatter.ofPattern(strictYears(format), locale).withResolverStyle(ResolverStyle.STRICT);
  }

  private static DateTimeFormatter isoName(String format) {
    return switch (format.toUpperCase(Locale.ROOT)) {
      case "ISO_LOCAL_DATE" -> DateTimeFormatter.ISO_LOCAL_DATE;
      case "ISO_LOCAL_TIME" -> DateTimeFormatter.ISO_LOCAL_TIME;
      case "ISO_LOCAL_DATE_TIME" -> DateTimeFormatter.ISO_LOCAL_DATE_TIME;
      case "ISO_OFFSET_DATE_TIME" -> DateTimeFormatter.ISO_OFFSET_DATE_TIME;
      case "ISO_ZONED_DATE_TIME" -> DateTimeFormatter.ISO_ZONED_DATE_TIME;
      case "ISO_DATE_TIME" -> DateTimeFormatter.ISO_DATE_TIME;
      case "ISO_DATE" -> DateTimeFormatter.ISO_DATE;
      case "ISO_INSTANT" -> DateTimeFormatter.ISO_INSTANT;
      case "ISO_ORDINAL_DATE" -> DateTimeFormatter.ISO_ORDINAL_DATE;
      case "ISO_WEEK_DATE" -> DateTimeFormatter.ISO_WEEK_DATE;
      case "BASIC_ISO_DATE" -> DateTimeFormatter.BASIC_ISO_DATE;
      default -> null;
    };
  }

  /**
   * In a strict reading the year of a pattern must be the proleptic year (u), not the year of an
   * era (y), or nothing resolves; people write y. A pattern that names an era (G) is left alone.
   */
  static String strictYears(String pattern) {
    boolean era = false;
    boolean quoted = false;
    for (char ch : pattern.toCharArray()) {
      if (ch == '\'') quoted = !quoted;
      else if (!quoted && ch == 'G') era = true;
    }
    if (era) return pattern;
    StringBuilder out = new StringBuilder();
    quoted = false;
    for (char ch : pattern.toCharArray()) {
      if (ch == '\'') quoted = !quoted;
      out.append(!quoted && ch == 'y' ? 'u' : ch);
    }
    return out.toString();
  }

  /** What a value should look like, with an example, for the error output. */
  static String expected(String format) {
    LocalDateTime sample = LocalDateTime.of(2026, 6, 15, 14, 30, 0);
    if (format.equalsIgnoreCase(ISO))
      return "ISO-8601, such as 2026-06-15T14:30:00+01:00, 2026-06-15T14:30:00 or 2026-06-15";
    try {
      DateTimeFormatter f = formatter(format, Locale.ENGLISH);
      return "the format " + format + ", such as " + f.format(ZonedDateTime.of(sample, ZoneId.of("UTC")));
    } catch (DateTimeException | IllegalArgumentException e) {
      return "the format " + format;
    }
  }

  /** A value for the error output: control characters escaped, a long one cut. */
  static String shown(String text) {
    StringBuilder b = new StringBuilder();
    int i = 0;
    for (; i < text.length() && b.length() < 200; i++) {
      char ch = text.charAt(i);
      if (ch < 0x20 || ch == 0x7f) b.append(String.format("\\u%04x", (int) ch));
      else b.append(ch);
    }
    if (i < text.length()) b.append("…");
    return b.toString();
  }

  private static NodeError unreadable(String text, String expected) {
    return new NodeError("The value '" + shown(text) + "' is not a date and time in " + expected + ".");
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.operation() != null && !OPERATIONS.contains(c.operation()))
      problems.add(Problem.error("operation", "Choose " + String.join(", ", OPERATIONS) + "."));
    String op = c.operation() == null ? "now" : c.operation();
    if (!blank(c.value())) Paths.checkPath("value", c.value(), problems);
    if (!blank(c.other())) Paths.checkPath("other", c.other(), problems);
    if (op.equals("difference") && blank(c.other()))
      problems.add(Problem.error("other", "Other value is required: the path of the second value."));
    if (!blank(c.zoneAt())) {
      Paths.checkPath("zoneAt", c.zoneAt(), problems);
      String z = c.zoneAt().strip();
      if (!z.startsWith("payload."))
        problems.add(Problem.error("zoneAt", "Zone at is a path under payload, such as payload.zone."));
      else if (z.equals(blank(c.resultAt()) ? "payload.date" : c.resultAt().strip()))
        problems.add(Problem.error("zoneAt", "Zone at and Result at are the same place."));
    }
    if (!blank(c.resultAt())) {
      Paths.checkPath("resultAt", c.resultAt(), problems);
      String r = c.resultAt().strip();
      if (!r.equals("payload") && !r.startsWith("payload."))
        problems.add(Problem.error("resultAt", "Result at is a path under payload, such as payload.date."));
    }
    if (c.epochUnit() != null && !List.of("milliseconds", "seconds").contains(c.epochUnit()))
      problems.add(Problem.error("epochUnit", "Choose milliseconds or seconds."));
    if (c.ambiguous() != null && !List.of("earlier", "later").contains(c.ambiguous()))
      problems.add(Problem.error("ambiguous", "Choose earlier or later."));
    if (c.output() != null && !OUTPUTS.contains(c.output()))
      problems.add(Problem.error("output", "Choose ISO text, epoch milliseconds or epoch seconds."));
    if (c.unit() != null && !ADD_UNITS.contains(c.unit()))
      problems.add(Problem.error("unit", "Choose " + String.join(", ", ADD_UNITS) + "."));
    if (c.differenceIn() != null && !DIFFERENCE_UNITS.contains(c.differenceIn()))
      problems.add(Problem.error("differenceIn", "Choose " + String.join(", ", DIFFERENCE_UNITS) + "."));
    if (c.startOf() != null && !START_OF.contains(c.startOf()))
      problems.add(Problem.error("startOf", "Choose day, week, month or year."));
    if (!blank(c.timeZone())) {
      try {
        zoneOf(c.timeZone());
      } catch (DateTimeException e) {
        problems.add(Problem.error("timeZone", e.getMessage()));
      }
    }
    if (!blank(c.locale())) {
      try {
        localeOf(c.locale());
      } catch (IllformedLocaleException e) {
        problems.add(Problem.error("locale", e.getMessage()));
      }
    }
    if (!blank(c.amount()) && Path.templatePaths(c.amount()).isEmpty()) {
      try {
        Long.parseLong(c.amount().strip());
      } catch (NumberFormatException e) {
        problems.add(Problem.error("amount", "Amount is a whole number, or a {{path}} that holds one."));
      }
    } else if (!blank(c.amount())) {
      Paths.checkTemplate("amount", c.amount(), problems);
    }
    if (!blank(c.format()) && (op.equals("parse") || op.equals("format"))) {
      String f = c.format().strip();
      boolean known =
          f.equalsIgnoreCase(ISO)
              || (op.equals("parse") && f.equalsIgnoreCase("epoch"))
              || (op.equals("format") && STYLES.contains(f.toLowerCase(Locale.ROOT)))
              || isoName(f) != null;
      if (!known) {
        try {
          DateTimeFormatter.ofPattern(f);
        } catch (IllegalArgumentException e) {
          problems.add(Problem.error("format", "This is not a date pattern: " + e.getMessage()));
        }
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
