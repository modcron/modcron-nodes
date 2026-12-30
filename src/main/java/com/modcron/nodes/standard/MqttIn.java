// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "mqtt-in",
    takesOutsideInput = true,
    name = "MQTT In",
    category = "network",
    icon = "antenna-bars-5",
    description =
        """
        Subscribes to a topic on an MQTT broker and sends each message it receives into the \
        flow. The payload holds topic, qos, retain, duplicate and payload (the message body, \
        read as set by 'Payload as'). A body that is not text, or when 'binary' is set, goes \
        into an attachment named payload, and the payload field is left out. The topic may use \
        the wildcards + and #.

        ## What it does

        The connection:

        - is shared with every node that uses a service with the same settings;
        - is a clean session unless the service has 'Keep messages while away' on (then the \
        broker keeps QoS 1 and 2 messages while the node is disabled, redeploying, \
        reconnecting or the server is down, and sends them afterwards, within its own limits);
        - is made again with a wait of 1 to 60 seconds between tries when it is lost, with the \
        subscription renewed; this is written to the node log.

        The wait starts again from 1 second only once a connection has stayed up 30 seconds: a \
        broker that accepts the connection and drops it again (for example because two clients \
        use one client id) gets a growing wait, and the node's alarm says how many drops in a \
        row and when the next try is.

        ## When the flow has no room

        At QoS 1 or 2 a message is acknowledged to the broker only once the flow has taken it. \
        When the flow has no room for it (an inbox closed for want of memory) it is not \
        dropped: it waits at the broker, and the node offers it again after 1, 2, 4 ... up to \
        30 seconds; the node's alarm says 'waiting for the flow to take messages: N held at \
        the broker' and ends when it is taken, and messages then arrive in order.

        Every node on the same broker connection (the same service settings) waits too at QoS \
        1 or 2, with an alarm saying so (QoS 0 messages are not held and may overtake them): \
        give a node that must not wait its own service with its own client id.

        At QoS 0 a message the flow has no room for is dropped: the node log says so (one \
        line per 10 seconds at most) and the node's alarm says how many were dropped since \
        when; it ends when a message is taken again. The broker-connection alarm wins while \
        that is up.

        Delivery is at least once: a message taken just before a stop or a lost connection is \
        sent again by the broker, so it may arrive twice. If that matters, have the publisher put \
        an id or a sequence number of its own in each message, and drop repeats by that. Nothing \
        else in the message tells a repeat: 'duplicate' only says that the broker marked it as \
        sent again, which can be so the first time it reaches the flow.

        ## Limits

        QoS 1 and 2 messages the flow has not taken yet are held while this server's connections \
        memory (the setting modcron.connections.memory) has room for them. How many the broker \
        sends before the first is acknowledged is the broker's own setting (its in-flight or \
        receive window). All connections of the server share that memory.

        When it has no room, 'Keep messages while away' decides. With it on, the message is not \
        read: the connection closes and the broker sends the message again (below). With a clean \
        session, a message of up to 8 KB is acknowledged and dropped; the node log says so (one \
        line per 10 seconds at most, counting the ones in between) and the node's alarm says how \
        many since when, until 10 minutes after the last such drop. A larger message is not read \
        and the connection closes (below); the broker then also drops what it still had queued \
        for this clean session.

        A message is read only when this server can hold it. A QoS 1 or 2 message needs room \
        in the server's connections memory (the setting modcron.connections.memory) until the \
        flow takes it, as before. A QoS 0 message needs working memory while it is read and \
        the node builds its message from it: about twice its size. While other nodes hold that \
        memory, it waits for it up to 15 seconds, and the messages that follow it on this \
        connection wait with it. A message the server cannot hold now is not read: the node \
        closes the connection to the broker before the message's body arrives, says its size, \
        its topic and why in the node log and in the alarm, which stays until the next message \
        is taken, and connects again. The message is not acknowledged (a QoS 0 message never \
        is). A QoS 0 message that needs more working memory than this server can ever give is \
        dropped, with an error line in the node log and an alarm that is shown until the node is \
        reset, disabled or changed by a deploy, or the server stops. The connection stays. A QoS \
        1 or 2 message first waits up to 10 seconds for room that the messages before it on the \
        same connection hold until the flow takes them.

        With a clean session the broker does not send it again. With 'Keep messages while \
        away' at QoS 1 or 2 it sends it again at every connection, and it is read once there is \
        room. While the server's other connections hold the room it needs, it waits so, and the \
        messages that follow it wait with it.

        A QoS 1 or 2 message that can never fit (it is larger than this server's connections \
        memory can give one connection) is acknowledged and dropped, with an error line in the \
        node log and an alarm that is shown until the node is reset, disabled or changed by a \
        deploy, or the server stops. The connection stays, and the messages that follow it are \
        read. To receive such messages, give the server's connections more memory.

        A JSON body read as a value (with 'Payload as' set to 'json', or to 'auto' for an object \
        or array) also needs working memory for the value:"""
            + " "
            + Json.SIZES_HELP
            + """
        . If the server has no room for the value now, it is not built: a QoS 0 message is \
        dropped, and a QoS 1 or 2 message is not taken and waits at the broker; the node log and \
        alarm say so. A value this server can never give the memory for is not built either, and \
        the message is dropped. At QoS 1 and 2 it is acknowledged, so the broker does not send it \
        again, with an error line in the node log and an alarm that is shown until the node is \
        reset, disabled or changed by a deploy, or the server stops. At QoS 0 a warning line in the \
        node log and an alarm say so; that alarm ends when the next message is taken.

        A body of 4 MB or more that is not plain ASCII text (English letters, digits and common \
        signs; an accented letter or a euro sign is enough) needs working memory for its text too: \
        up to 5 times the message's size, the message itself included. Without room for it the \
        message is dropped, or waits at the broker, as one with a large JSON value is. With 'Payload as' set to \
        'binary' it needs twice its size.

        ## Errors

        A trigger has no error output: a message that cannot be turned into a flow message is \
        logged and dropped.

        A broker that cannot be reached at all (a wrong address, no answer, a refused \
        connection, a certificate this server does not trust) raises one alarm from the first \
        failed try, naming the cause in short (the node log has it whole), and it ends at the \
        next connection.

        A broker that refuses the sign-in raises the same alarm. The node tries 5 times, over \
        about 6 minutes. After 5 refused sign-ins the node stops trying, because more could lock \
        the account, and the alarm stays. Correct the password in the service: the node goes on by \
        itself after that, without a deploy. If you correct the user name, deploy. If both are \
        right, reset the node; a restart of the server tries again too. A broker may also refuse \
        a user who is not allowed to connect in this way. At a broker that speaks only MQTT 3.1 \
        the node can already stop trying after fewer than 5 refused sign-ins.

        A broker that refuses the client id, the protocol version or the subscription raises an \
        alarm that says what to change, and so do broker settings that cannot be used. The node \
        goes on trying, with a wait that grows to 5 minutes, and works again by itself once that \
        is put right.

        The node reports a failure to the engine (a crash of the node) only when 'Give up \
        after' has passed.

        ## Good to know

        While disabled it is disconnected from the broker; messages published meanwhile are \
        delivered after enable only with 'Keep messages while away' on and QoS 1 or 2.""")
public class MqttIn implements TriggerNode<MqttIn.Config> {

  public record Config(
      @Field(
              label = "Broker",
              kind = FieldKind.SERVICE,
              serviceType = "mqtt-broker",
              help = MqttHelp.BROKER)
          String broker,
      @Field(
              label = "Topic",
              kind = FieldKind.TEXT,
              required = true,
              help =
                  "The topic filter to subscribe to. + stands for one level, # for all the rest,"
                      + " for example sensors/+/temperature or home/#.")
          String topic,
      @Field(
              label = "QoS",
              kind = FieldKind.NUMBER,
              defaultValue = "0",
              help =
                  "The quality of service to ask for: 0 at most once, 1 at least "
                  + "once. 2: the broker confirms in two steps; a message can still "
                  + "arrive twice if the server restarts in between, or be lost if "
                  + "*Keep messages while away* is off in the broker's service. The "
                  + "broker may give less.\n\n"
                  + "At 1 and 2 a message is acknowledged only once the flow has "
                  + "taken it, so none is lost when the flow has no room, and one may "
                  + "arrive twice after a stop (at least once into the flow, also at "
                  + "2). 0: a message the flow has no room for is dropped. A message "
                  + "this server can never take is dropped with an alarm; at QoS 1 and "
                  + "2 it is acknowledged, so the broker does not send it again.\n\n"
                  + "With *Keep messages while away* off, the messages the broker still "
                  + "holds for this node are lost whenever the connection closes. With "
                  + "a slow flow that can be most of them: turn it on if none may be "
                  + "lost.")
          Integer qos,
      @Field(
              label = "Payload as",
              kind = FieldKind.SELECT,
              options = {"auto", "text", "json", "binary"},
              defaultValue = "\"auto\"",
              help =
                  "How the message body is read.\n\n"
                  + "- auto: a JSON object or array if the body is one, otherwise "
                  + "text, and an attachment if it is not text.\n"
                  + "- text: always text (UTF-8).\n"
                  + "- json: any JSON value, or text if the body is not JSON (a "
                  + "warning is logged).\n"
                  + "- binary: always an attachment.")
          String payloadAs,
      @Field(
              label = "Give up after (minutes)",
              kind = FieldKind.NUMBER,
              defaultValue = "0",
              help =
                  "If the broker cannot be reached for this long, report the "
                  + "trigger as failed. 0 never gives up: the node keeps trying and "
                  + "only logs.\n\n"
                  + "A broker that accepts the connection and drops it again counts "
                  + "as not reached until a connection has stayed up 30 seconds.")
          Integer giveUpMinutes) {}

  private static final JsonMapper JSON = Json.MAPPER;

  private MqttShared.Link link;

  private final FlowBusy busy = new FlowBusy();
  private final NumberText.KeptLog keptLog = new NumberText.KeptLog();

  // Messages the flow refused, and the alarm that says so.
  private final Object busyLock = new Object();
  private volatile boolean busyActive;
  private volatile boolean busyUp;
  private int busyDropped;
  private java.time.Instant busySince;

  /** What a drop alarm says: more of the same is counted at once, another kind waits its turn. */
  private enum DropKind {
    REFUSED,
    REFUSED_NEVER,
    OVERFLOW,
    LOST
  }

  /** A drop alarm stands at least this long before a drop of another kind replaces it. */
  static final java.time.Duration DROP_KIND_STANDS = java.time.Duration.ofSeconds(10);

  // The kind the drop alarm says now, and since when; under busyLock.
  private DropKind busyKind;
  private java.time.Instant busyKindAt;

  /** A drop alarm stands this long after the last overflow drop, whatever is taken meanwhile. */
  static final java.time.Duration OVERFLOW_ALARM_STANDS = java.time.Duration.ofMinutes(10);

  /** The overflow log line is written at most this often; the ones in between are counted. */
  static final java.time.Duration OVERFLOW_LOG_EVERY = java.time.Duration.ofSeconds(10);

  // Overflow drops (the connections memory had no room to hold them), under busyLock: the busy alarm
  // says them, and stands until overflowStandsUntil; their own log line, with its own limit.
  private java.time.Instant overflowStandsUntil;
  private java.time.Instant overflowLoggedAt;
  private int overflowUnlogged;
  private String overflowUnloggedTopic;
  private com.modcron.node.Registration overflowTimer;
  private int overflowSaid; // the count the overflow alarm last said
  private boolean refusedUnsaid; // a refused message's count waits behind another kind's alarm
  private boolean refusedUnsaidNever; // that one can never fit

  /**
   * Whether the connection alarm (a flapping broker, or one not reached) is up. A drop is never
   * hidden behind it: while both stand, the alarm says the drop first, then the connection ({@link
   * #withLink}).
   */
  private volatile boolean linkAlarmUp;

  /** The connection alarm's text while {@link #linkAlarmUp}. */
  private volatile String linkAlarm;

  /** Its short form, for an alarm that says a drop first ("not connected to the broker since …"). */
  private volatile String linkPart;

  /** The drop alarm that stands with {@link #busyUp} (no room, too many held, lost), or null. */
  private volatile String busyText;

  /** The alarm of messages that can never fit, which this instance never ends, or null. */
  private volatile String neverText;

  /**
   * Whether the never alarm goes in front of the connection's: from a never drop until the next
   * message is taken (real progress, as the not-read alarm ends). The never alarm itself is
   * not ended by this instance: the engine ends it when the node is reset, stopped or crashes.
   */
  private volatile boolean neverInFront;

  /**
   * The drop alarm standing now (alone, or in front of the connection's), or null. The never alarm
   * comes first; a drop alarm standing with it is said after it, never instead of it.
   */
  private String dropText() {
    String never = neverText;
    String busy = busyUp ? busyText : null;
    if (neverDropped > 0 && never != null && (neverInFront || !linkAlarmUp)) {
      return busy == null ? never : withLink(never, withoutTheLog(busy));
    }
    return busy;
  }

  /**
   * What an alarm starts with when only the node log can say what to change: first, as an alarm is
   * cut at 200 characters.
   */
  static final String LOOK_IN_THE_LOG = "See the node log for what to change: ";

  /** An alarm's text without its words about the node log, to be said after another part. */
  private static String withoutTheLog(String text) {
    String t = text.startsWith(LOOK_IN_THE_LOG) ? text.substring(LOOK_IN_THE_LOG.length()) : text;
    return t.endsWith(" (see the node log)")
        ? t.substring(0, t.length() - " (see the node log)".length())
        : t;
  }

  /** A drop's alarm and the connection's in one text of at most 200 characters, the drop first. */
  static String withLink(String drop, String link) {
    String d =
        drop.endsWith(" (see the node log)")
            ? drop.substring(0, drop.length() - " (see the node log)".length())
            : drop;
    boolean cutBefore = d.endsWith("\u2026");
    if (cutBefore) {
      d = d.substring(0, d.length() - 1); // cut before, maybe mid-word: cut again below, at a word
    }
    // the link part and the closing words stay whole; the drop's words are cut, at a word
    String tail = "; " + link + (d.startsWith(LOOK_IN_THE_LOG) ? "" : " (see the node log)");
    if (cutBefore || d.length() + tail.length() > 200) {
      int room = Math.min(d.length(), 200 - tail.length() - 1); // one for the ellipsis
      int cut = d.lastIndexOf(' ', room);
      d = d.substring(0, cut > 0 ? cut : room).stripTrailing() + "\u2026";
    }
    return d + tail;
  }

  /** The connection alarm's short form, for {@link #withLink}. */
  static String linkPart(MqttShared.Retry r) {
    if (r.serverRefused() && !r.waitsForStore()) {
      return "this server has no room for the connection";
    }
    if (r.waitsForStore() || r.notReached() || r.tries() > 0) {
      return "not connected to the broker"
          + (r.since() == null
              ? ""
              : " since "
                  + java.time.format.DateTimeFormatter.ofPattern("HH:mm")
                      .withZone(java.time.ZoneOffset.UTC)
                      .format(r.since())
                  + " UTC");
    }
    return "the broker drops the connection again and again";
  }

  private static void raise(TriggerHost<Config> host, String text) {
    try {
      host.alarm(text);
    } catch (TriggerDisabled ex) {
      // A stale host refuses alarms; the node was replaced.
    }
  }

  /** The alarm while QoS 2 messages cannot be written to disk, said when no other is up, or null. */
  private volatile String notWrittenAlarm;

  /** The alarm while the broker refuses the subscription, said when no other is up, or null. */
  private volatile String subscriptionAlarm;

  /** Whether no alarm that comes before the two standing ones above is up. */
  private boolean noOtherAlarm() {
    return !linkAlarmUp && !notReadUp && holdAlarm == null && dropText() == null;
  }

  /**
   * No other alarm is up: the one for a refused subscription stands, else the one for messages not
   * written, if there is one, else none.
   */
  private void clearAlarm(TriggerHost<Config> host) {
    String t = subscriptionAlarm != null ? subscriptionAlarm : notWrittenAlarm;
    if (t != null) {
      host.alarm(t);
    } else {
      host.clearAlarm();
    }
  }

  /** The drop alarm of messages lost: ends, as the busy one, when a message is taken again. */
  private void saidLost(TriggerHost<Config> host, String text) {
    synchronized (busyLock) {
      busyActive = true;
      busyUp = true;
      busyKind = DropKind.LOST; // said at once, whatever drop alarm stands
      busyKindAt = host.now();
      if (busySince == null) busySince = busyKindAt;
      busyText = text.length() > 200 ? text.substring(0, 199) + "\u2026" : text;
    }
    sayDrop(host); // with the connection's alarm if that one is up: never hidden
  }

  /** One drop alarm is read and raised at a time: two drops at once never leave the older count. */
  private final Object sayLock = new Object();

  /**
   * Raises the drop alarm standing now: with the connection's while that one is up. At every drop,
   * so its count is right: only the first raise writes an event, a new text replaces it.
   */
  private void sayDrop(TriggerHost<Config> host) {
    synchronized (sayLock) {
      String d = dropText();
      if (d == null) {
        return;
      }
      String link = linkPart;
      raise(host, linkAlarmUp && link != null ? withLink(d, link) : d);
    }
  }

  /** A drop alarm ended: the connection's stands alone if it is up, else none. */
  private void dropEnded(TriggerHost<Config> host) {
    String link = linkAlarm;
    if (linkAlarmUp && link != null) {
      raise(host, link);
      return;
    }
    try {
      clearAlarm(host);
    } catch (TriggerDisabled ex) {
      // A stale host refuses alarms; the node was replaced.
    }
  }

  /** Whether that alarm is the not-connected one, which a connect ends (a flap's waits). */
  private volatile boolean notConnectedUp;

  /**
   * The alarm of a QoS 1/2 message waiting at the broker, this node's own refusal or another
   * node's on the same connection, while it is up; null otherwise.
   */
  private volatile String holdAlarm;

  /** Raises the waiting alarm with this text, unless the connection's is up or it says that. */
  private void hold(TriggerHost<Config> host, String text) {
    if (linkAlarmUp || busyUp || notReadUp) {
      return; // the broker connection's alarm wins, and so does one saying messages were dropped
    }
    String t = text.length() > 200 ? text.substring(0, 199) + "\u2026" : text;
    if (t.equals(holdAlarm)) {
      return; // each raise writes an event: only when it says something new
    }
    holdAlarm = t;
    try {
      host.alarm(t);
    } catch (TriggerDisabled ex) {
      // A stale host refuses alarms; the node was replaced.
    }
  }

  /** What the alarm says while this node's flow refuses a QoS 1/2 message. */
  static String waitingAlarm(int held) {
    return "waiting for the flow to take messages: " + held + " held at the broker";
  }

  /** What it says while another node on the same connection refuses one (head of line). */
  static String heldBackAlarm(String refusingFilter, int held) {
    return "held back: another node on this broker connection (topic "
        + refusingFilter
        + ") is not taking messages, "
        + held
        + " waiting here. Give this node its own MQTT broker service with its own client id.";
  }

  // Messages at QoS 1/2 that can never fit: acknowledged and dropped. Their alarm counts them
  // and stands (a message taken after them does not end it); under busyLock.
  private int neverDropped;
  private java.time.Instant neverSince;

  /**
   * A QoS 1/2 message that can never fit (more than all the inboxes may hold) is acknowledged
   * and dropped: offered again it would be refused for ever, and the messages that follow it would wait
   * for ever. One node error line (topic and size, never the payload), and the alarm counts the
   * drops and stands.
   */
  private void droppedNever(TriggerHost<Config> host, MqttShared.Incoming in, Overloaded e) {
    droppedNever(
        host,
        what(in, "can never fit and was dropped")
            + ": it is more than all the inboxes may hold in memory, so it was acknowledged and not sent"
            + " again. "
            + (e.getMessage() == null ? "" : e.getMessage().strip()));
  }

  /**
   * A message that can never fit, for any reason, dropped (at QoS 1/2 acknowledged by its
   * caller): its node error line ({@code line}: topic and size, never the payload), and the never
   * alarm, which counts the drops and stands.
   */
  private void droppedNever(TriggerHost<Config> host, String line) {
    refusedTotal.incrementAndGet();
    host.log().error(line);
    synchronized (busyLock) {
      java.time.Instant now = host.now();
      neverDropped++;
      if (neverSince == null) neverSince = now;
      neverInFront = true; // until the next message is taken
      holdAlarm = null;
      neverText = neverAlarm(neverDropped, host.config().topic(), neverSince);
    }
    sayDrop(host); // with the connection's alarm if that one is up: never hidden behind it
  }

  /** The alarm for messages that can never fit and were dropped. */
  static String neverAlarm(int dropped, String topic, java.time.Instant since) {
    String text =
        LOOK_IN_THE_LOG
            + dropped
            + (dropped == 1 ? " message on " : " messages on ")
            + topic
            + " can never fit and "
            + (dropped == 1 ? "was" : "were")
            + " dropped since "
            + java.time.format.DateTimeFormatter.ofPattern("HH:mm")
                .withZone(java.time.ZoneOffset.UTC)
                .format(since)
            + " UTC";
    return text.length() > 200 ? text.substring(0, 199) + "\u2026" : text;
  }

  /** Messages refused and dropped, and lost when a clean connection dropped. */
  final java.util.concurrent.atomic.AtomicInteger refusedTotal =
      new java.util.concurrent.atomic.AtomicInteger();

  final java.util.concurrent.atomic.AtomicInteger lostTotal =
      new java.util.concurrent.atomic.AtomicInteger();

  /** Messages not read for want of room on this server (the connection closed before the body). */
  final java.util.concurrent.atomic.AtomicInteger notReadTotal =
      new java.util.concurrent.atomic.AtomicInteger();

  /** Whether the alarm of a message not read is up (until the next message is taken). */
  private volatile boolean notReadUp;

  /**
   * The alarm for a message not read: its first sentence (size, topic, why), at most 200 characters.
   * Where that names the setting, what to do about it comes first, as the end may be cut.
   */
  static String notReadAlarm(String words) {
    int end = words.indexOf(". The connection to the broker was closed");
    String what = end > 0 ? words.substring(0, end) : words;
    String text =
        what.startsWith("A ") && what.contains("modcron.connections.memory")
            ? "If this lasts, raise the connections memory (modcron.connections.memory): a "
                + what.substring(2)
            : what + " (see the node log)";
    return text.length() > 200 ? text.substring(0, 199) + "\u2026" : text;
  }

  /**
   * A message this server has no room for, not read or not made into a value: the full reason to
   * the log, its first sentence to the alarm, which stands as a drop alarm does (until a message is
   * taken again).
   */
  // The alarm of a message not read is raised at the first connection ended for it and ends with
  // the next message taken (notReadUp, its own: not the busy alarm's, and neither the waiting
  // alarm nor a connection that stays up ends it). A take counts as progress: the node cannot
  // tell a message the broker sends again from a new one (after a reconnect every message sent
  // again is marked as a duplicate, the first delivery included, and packet ids are reused once
  // acknowledged), and the acknowledgements of the messages taken now go out before a connection
  // ends for a message not read (MqttShared.awaitAcksSent), so a message is not taken twice by it.
  private void notTaken(TriggerHost<Config> host, String words) {
    notReadTotal.incrementAndGet();
    host.log().warn(words);
    notReadUp = true; // until the next message is taken
    holdAlarm = null;
    try {
      host.alarm(notReadAlarm(words));
    } catch (TriggerDisabled ex) {
      // A stale host refuses alarms; the node was replaced.
    }
  }

  /**
   * Whether a drop of this kind may be said in the drop alarm now, which is then its own: not while
   * one of another kind has stood less than {@link #DROP_KIND_STANDS}. Counted from when that kind
   * came up, not from its last count, so a steady run of one kind never keeps another out. Under
   * busyLock.
   */
  private boolean takesDropAlarm(DropKind kind, java.time.Instant now) {
    if (!busyUp || busyKind != kind) {
      if (busyUp
          && java.time.Duration.between(busyKindAt, now).compareTo(DROP_KIND_STANDS) < 0) {
        return false;
      }
      busyKind = kind;
      busyKindAt = now;
    }
    busyUp = true;
    holdAlarm = null; // a drop is said over the waiting alarm; that one comes back after it
    return true;
  }

  /** One more message was refused: the full reason to the log, the count to the alarm. */
  private void refused(TriggerHost<Config> host, Overloaded e) {
    refusedTotal.incrementAndGet();
    boolean never = Refusal.never(e, 0); // too large for any inbox: said so, not "no room"
    Refusal.note(busy, host.log(), e, 0);
    boolean say;
    synchronized (busyLock) {
      java.time.Instant now = host.now();
      busyActive = true;
      busyDropped++;
      if (busySince == null) busySince = now;
      say = sayRefused(host, never, now); // if not now, the timer says it
    }
    if (say) {
      sayDrop(host); // with the connection's alarm if that one is up: never hidden behind it
    } else {
      startDropTimer(host);
    }
  }

  /** Makes the drop alarm say the refused messages' count, if it may now. Under busyLock. */
  private boolean sayRefused(TriggerHost<Config> host, boolean never, java.time.Instant now) {
    if (!takesDropAlarm(never ? DropKind.REFUSED_NEVER : DropKind.REFUSED, now)) {
      refusedUnsaid = true;
      refusedUnsaidNever = never;
      return false;
    }
    refusedUnsaid = false;
    String text =
        never
            ? neverAlarm(busyDropped, host.config().topic(), busySince)
            : "the flow has no room: "
                + busyDropped
                + (busyDropped == 1 ? " message on " : " messages on ")
                + host.config().topic()
                + " dropped since "
                + java.time.format.DateTimeFormatter.ofPattern("HH:mm")
                    .withZone(java.time.ZoneOffset.UTC)
                    .format(busySince)
                + " UTC";
    busyText = text.length() > 200 ? text.substring(0, 199) + "\u2026" : text;
    return true;
  }

  /** A message was taken again: ends the busy alarm (never the connection's). */
  private void recovered(TriggerHost<Config> host) {
    synchronized (busyLock) {
      if (neverDropped > 0) {
        return; // the alarm for messages that can never fit is not ended by one taken
      }
      if (overflowStandsUntil != null) {
        return; // a drop alarm stands its time, taken messages or not (the timer ends it)
      }
    }
    if (endBusy()) {
      dropEnded(host);
    }
  }

  /** Forgets the busy count; true if the busy alarm was up. */
  private boolean endBusy() {
    synchronized (busyLock) {
      boolean was = busyUp;
      busyActive = false;
      busyUp = false;
      busyText = null;
      busyDropped = 0;
      busySince = null;
      overflowSaid = 0;
      overflowStandsUntil = null;
      refusedUnsaid = false;
      return was;
    }
  }

  /** Guards the start, its later tries and the stop: none opens a link after the stop. */
  final Object startLock = new Object();

  private boolean stopped;

  /**
   * Settings that cannot be used are not a failed start: the engine tries that three times more
   * and then leaves the node stopped. Somebody has to change them, and the node waits for it.
   */
  @Override
  public void start(TriggerHost<Config> host) throws Exception {
    try {
      synchronized (startLock) {
        if (stopped) {
          return;
        }
        openLink(host);
      }
    } catch (com.modcron.node.NodeError | IllegalArgumentException e) {
      sayUnusable(host, e, MqttShared.refusalBackoffMillis(0));
    }
  }

  private void sayUnusable(TriggerHost<Config> host, Exception why, long waitMillis) {
    host.log().warn("The broker settings cannot be used: " + Why.of(why) + ". Trying again.");
    String text =
        "Not connected to the broker: correct the MQTT broker service or this node's settings. "
            + Why.of(why);
    notConnectedUp = true; // ends at the next connection
    linkPart = "not connected to the broker";
    linkAlarm = text.length() > 200 ? text.substring(0, 199) + "\u2026" : text;
    linkAlarmUp = true;
    raise(host, linkAlarm);
    Thread.ofVirtual().name("mqtt-settings").start(() -> tryAgain(host, waitMillis));
  }

  private void tryAgain(TriggerHost<Config> host, long waitMillis) {
    long wait = waitMillis;
    int tries = 1;
    while (true) {
      synchronized (startLock) {
        long until = System.nanoTime() + wait * 1_000_000;
        try {
          long left;
          while (!stopped && (left = until - System.nanoTime()) > 0) {
            startLock.wait(Math.max(1, left / 1_000_000));
          }
          if (stopped) {
            return;
          }
          openLink(host);
          return;
        } catch (InterruptedException | TriggerDisabled e) {
          return;
        } catch (Exception e) {
          // the first line and the alarm said why
          wait = MqttShared.refusalBackoffMillis(tries++);
        }
      }
    }
  }

  /** Leaves the connection whose sign-in was refused for one with what the service has now. */
  private void openAgain(TriggerHost<Config> host) {
    try {
      synchronized (startLock) {
        if (stopped) {
          return; // the stop closes the link
        }
        host.log().info("The broker service's sign-in has changed: connecting again with the new one.");
        link.close();
        openLink(host);
      }
    } catch (TriggerDisabled e) {
      // A stale host; the node was replaced.
    } catch (Exception e) {
      sayUnusable(host, e, MqttShared.refusalBackoffMillis(0));
    }
  }

  private void openLink(TriggerHost<Config> host) throws Exception {
    Config c = host.config();
    MqttShared.Settings settings = MqttBroker.of(host, c.broker()).settings();
    int qos = c.qos() == null ? 0 : c.qos();
    if (qos > 0 && !settings.keepWhileAway()) {
      host.log()
          .info(
              "Messages the broker holds for this node are lost whenever the connection closes. To"
                  + " keep them, turn on 'Keep messages while away' in the broker's service.");
    }
    long giveUp = c.giveUpMinutes() == null ? 0 : Math.max(0, c.giveUpMinutes()) * 60_000L;
    link =
        MqttShared.open(
            settings,
            giveUp,
            new MqttShared.Events() {
              @Override
              public void connected(boolean again) {
                host.log()
                    .info(
                        (again ? "Connected again to " : "Connected to ")
                            + settings.address()
                            + (subscriptionAlarm == null ? ", subscribed to " + c.topic() : ""));
                if (notConnectedUp) {
                  // a flapping broker's alarm is not this one: it ends once a connection stays
                  notConnectedUp = false;
                  linkAlarmUp = false;
                  if (dropText() != null) {
                    sayDrop(host); // the drop's alarm stands alone again
                  } else if (holdAlarm == null) {
                    try {
                      clearAlarm(host);
                    } catch (TriggerDisabled ex) {
                      // A stale host refuses alarms; the node was replaced.
                    }
                  }
                }
              }

              @Override
              public void lost(String why) {
                host.log()
                    .warn(
                        "No connection to " + settings.address() + ": " + why + ". Trying again.");
              }

              @Override
              public void retrying(MqttShared.Retry retry) {
                if (retry.dropsInARow() > 0 || retry.serverRefused()) {
                  // The broker flaps, or this server has no room for the connection: the
                  // alarm stays up until a connection stays up.
                  holdAlarm = null; // raised again at the next refusal once the link stays up
                  notConnectedUp = false;
                  linkAlarm = MqttShared.retryAlarm(settings.address(), retry);
                  linkPart = linkPart(retry);
                  linkAlarmUp = true;
                  if (dropText() != null) {
                    sayDrop(host); // a drop standing is said first, never hidden
                  } else {
                    host.alarm(linkAlarm);
                  }
                } else if (retry.notReached()) {
                  // one alarm while not connected, raised at the first failed try; its text moves
                  notConnectedUp = true;
                  holdAlarm = null;
                  linkAlarm = MqttShared.notConnectedAlarm(retry);
                  linkPart = linkPart(retry);
                  linkAlarmUp = true;
                  if (dropText() != null) {
                    sayDrop(host); // a drop standing is said first, never hidden
                  } else {
                    host.alarm(linkAlarm);
                  }
                }
              }

              @Override
              public boolean signInChanged() {
                if (!MqttBroker.changed(host, c.broker(), settings)) {
                  return false;
                }
                Thread.ofVirtual().name("mqtt-sign-in").start(() -> openAgain(host));
                return true;
              }

              @Override
              public void signInStopped(Throwable refusal) {
                String text = MqttShared.signInStoppedAlarm(refusal);
                host.log().error(text, refusal);
                notConnectedUp = true; // ends at the next connection
                holdAlarm = null;
                linkAlarm = text;
                linkPart = "not trying again: the broker refused the sign-in";
                linkAlarmUp = true;
                if (dropText() != null) {
                  sayDrop(host); // a drop standing is said first, never hidden
                } else {
                  raise(host, text);
                }
              }

              @Override
              public void subscriptionRefused(String filter, String why, long waitMillis) {
                String text = MqttShared.subscriptionRefusedAlarm(filter, waitMillis);
                host.log().warn(text + " (" + why + ")");
                subscriptionAlarm = text;
                if (noOtherAlarm()) {
                  raise(host, text);
                }
              }

              @Override
              public void subscriptionGranted(String filter) {
                subscriptionAlarm = null;
                host.log().info("Subscribed to " + filter + ".");
                if (noOtherAlarm()) {
                  try {
                    clearAlarm(host);
                  } catch (TriggerDisabled ex) {
                    // A stale host refuses alarms; the node was replaced.
                  }
                }
              }

              @Override
              public void stayedUp() {
                linkAlarmUp = false;
                if (dropText() != null) {
                  sayDrop(host); // the drop's alarm stands alone again
                } else if (!notReadUp && holdAlarm == null) { // not the connection's
                  clearAlarm(host);
                }
              }

              @Override
              public void warned(String line) {
                host.log().warn(line);
              }

              @Override
              public void note(String line) {
                host.log().info(line);
              }

              @Override
              public void overflow(String topic) {
                overflowed(host, topic);
              }

              @Override
              public void lostAtDrop(String topic, int count) {
                lostTotal.addAndGet(count);
                String text =
                    count
                        + (count == 1 ? " message on " : " messages on ")
                        + topic
                        + " lost when the broker connection dropped: read, not yet taken, and a"
                        + " clean session does not get them again";
                host.log().warn(text + ". 'Keep messages while away' on the service keeps them.");
                saidLost(host, text);
              }

              @Override
              public void closedWhileHeld(int count) {
                String text =
                    "The broker connection closed while "
                        + count
                        + (count == 1 ? " message" : " messages")
                        + " waited here for the flow. Any others the broker held are lost: turn on"
                        + " 'Keep messages while away' in the service";
                host.log().warn(text + ". The ones that waited here are still handed over.");
                saidLost(host, text);
                synchronized (busyLock) {
                  // the messages that waited are taken next, which must not end this alarm at once
                  overflowStandsUntil = host.now().plus(OVERFLOW_ALARM_STANDS);
                }
                startDropTimer(host);
              }

              @Override
              public void notRead(String words) {
                notTaken(host, words);
              }

              @Override
              public void neverDropped(String words) {
                droppedNever(host, words);
              }

              @Override
              public void notWritten(String words) {
                host.log().warn(words);
                notWrittenAlarm =
                    "QoS 2 messages cannot be written to disk: those not yet taken are lost if the"
                        + " server stops (see the node log)";
                if (subscriptionAlarm == null && noOtherAlarm()) {
                  raise(host, notWrittenAlarm);
                }
              }

              @Override
              public void writtenAgain() {
                if (notWrittenAlarm == null) {
                  return;
                }
                notWrittenAlarm = null;
                host.log().info("QoS 2 messages are written to disk again.");
                if (noOtherAlarm()) {
                  try {
                    clearAlarm(host);
                  } catch (TriggerDisabled ex) {
                    // A stale host refuses alarms; the node was replaced.
                  }
                }
              }

              @Override
              public void keptDropped(int count, String words) {
                lostTotal.addAndGet(count);
                host.log().warn(words + ".");
                saidLost(host, words);
              }

              @Override
              public void droppedOnStop(String topic) {
                host.log()
                    .warn(
                        "A message on "
                            + topic
                            + " was acknowledged and dropped: this node stopped before the flow"
                            + " took it, and other nodes keep the broker connection.");
              }

              @Override
              public void waiting(int held) {
                hold(host, waitingAlarm(held));
              }

              @Override
              public void heldBack(String refusingFilter, int held) {
                hold(host, heldBackAlarm(refusingFilter, held));
              }

              @Override
              public void flowing() {
                if (holdAlarm != null) {
                  holdAlarm = null;
                  if (!linkAlarmUp && !busyUp) {
                    try {
                      clearAlarm(host);
                    } catch (TriggerDisabled ex) {
                      // A stale host refuses alarms; the node was replaced.
                    }
                  }
                }
              }

              @Override
              public void failed(String why, Throwable cause) {
                host.log().error(why, cause);
                host.fail(new IllegalStateException(why, cause));
              }
            },
            new MqttShared.Leases() {
              @Override
              public com.modcron.node.ConnectionLease client() {
                return host.connections().open(MqttShared.clientNeed(settings));
              }

              @Override
              public com.modcron.node.ConnectionLease filter(String filter) {
                return host.connections().open(MqttShared.filterNeed(settings, filter));
              }

              @Override
              public com.modcron.node.NodeMemory memory() {
                return host.memory();
              }

              @Override
              public long qos0Need(long length) {
                return readNeed(c.payloadAs(), length);
              }
            },
            MqttShared.tlsFactory(host, settings),
            MqttQos2Store.serverFolder(host, settings),
            host.pluginDataMark());
    link.receive(c.topic(), qos, incoming -> receive(host, c.payloadAs(), incoming));
    try {
      takeOverEarlierSessions(host, settings, qos);
    } catch (RuntimeException e) {
      host.log().warn("The node cannot note where its QoS 2 messages are kept: " + Why.of(e));
    }
  }

  /** The sessions this node had QoS 2 messages kept for: a list of folder and topic. */
  static final String SESSIONS_KEY = "mqttSessions";

  /**
   * Hands over what sessions before this one left on disk: with another client id or address the
   * node would never look there again. A session stays noted until its messages have been taken
   * over, over restarts too.
   */
  private void takeOverEarlierSessions(
      TriggerHost<Config> host, MqttShared.Settings settings, int qos) {
    String topic = host.config().topic();
    boolean keeps =
        qos == 2
            && settings.keepWhileAway()
            && settings.clientId() != null
            && !settings.clientId().isBlank();
    String now =
        settings.clientId() == null
            ? ""
            : MqttQos2Store.folderName(settings.address(), settings.clientId());
    var context = host.context(com.modcron.node.Context.Level.NODE);
    JsonNode noted = context.get(SESSIONS_KEY);
    if (noted == null && !keeps) {
      return;
    }
    context.update(
        SESSIONS_KEY,
        before -> {
          var after = withoutSession(host, before, now);
          if (keeps) {
            after.addObject().put("folder", now).put("topic", topic);
          }
          return after.isEmpty() ? null : after;
        });
    if (noted != null) {
      for (JsonNode s : noted) {
        String folder = s.path("folder").asString();
        if (!folder.equals(now)) {
          link.takeOver(
              folder,
              s.path("topic").asString(),
              () ->
                  context.update(
                      SESSIONS_KEY,
                      before -> {
                        var after = withoutSession(host, before, folder);
                        return after.isEmpty() ? null : after;
                      }));
        }
      }
    }
  }

  private static tools.jackson.databind.node.ArrayNode withoutSession(
      TriggerHost<Config> host, JsonNode sessions, String folder) {
    var left = host.json().arrayNode();
    if (sessions != null) {
      for (JsonNode s : sessions) {
        if (!folder.equals(s.path("folder").asString())) {
          left.add(s);
        }
      }
    }
    return left;
  }

  /**
   * One message from the broker: into the flow; or at QoS 1/2 refused, to wait at the broker and be
   * offered again; or at QoS 0 dropped with the reason.
   */
  MqttShared.Delivery receive(
      TriggerHost<Config> host, String payloadAs, MqttShared.Incoming incoming) {
    Message m;
    Integer asked = host.config().qos();
    boolean waits = incoming.qos() > 0 && asked != null && asked > 0;
    com.modcron.node.MemoryLease[] leases = new com.modcron.node.MemoryLease[2];
    try {
      m = build(host, incoming, payloadAs, leases, keptLog);
    } catch (NoRoomForValue e) {
      if (waits && e.never) {
        // it can never be made into a value: acknowledged and dropped. Closed unacknowledged, a
        // kept session's broker would send it again at every connection, and the messages behind
        // it would wait for ever.
        droppedNever(host, e.neverLine);
        return MqttShared.Delivery.DROPPED;
      }
      if (waits) {
        host.log().warn(e.getMessage());
        busy.note(host.log(), e.overloaded);
        return MqttShared.Delivery.REFUSED;
      }
      notTaken(host, e.getMessage());
      return MqttShared.Delivery.DROPPED;
    } catch (RuntimeException e) {
      host.log().warn("A message on " + incoming.topic() + " was dropped: " + Why.of(e));
      return MqttShared.Delivery.DROPPED;
    }
    try (com.modcron.node.MemoryLease value = leases[0];
        com.modcron.node.MemoryLease text = leases[1]) {
      host.emit("out", m);
      if (neverInFront) {
        neverInFront = false; // a message taken: the never drop leaves the connection's alarm
        if (linkAlarmUp && !busyUp) {
          String link = linkAlarm;
          if (link != null) {
            raise(host, link);
          }
        }
      }
      if (busyActive) {
        recovered(host);
      }
      if (notReadUp) {
        notReadUp = false;
        if (!linkAlarmUp && !busyUp) {
          try {
            clearAlarm(host);
          } catch (TriggerDisabled ex) {
            // A stale host refuses alarms; the node was replaced.
          }
        }
      }
      return MqttShared.Delivery.TAKEN;
    } catch (Overloaded e) {
      if (waits && Refusal.never(e, 0)) {
        droppedNever(host, incoming, e); // offered again it is refused for ever
        return MqttShared.Delivery.DROPPED;
      }
      if (waits) {
        busy.note(host.log(), e); // the alarm is the connection's: it knows how many wait
        return MqttShared.Delivery.REFUSED;
      }
      refused(host, e);
      return MqttShared.Delivery.DROPPED;
    } catch (TriggerDisabled e) {
      // Disabled or replaced: at QoS 1/2 it waits at the broker for the node that takes it over;
      // at QoS 0 it is dropped.
      return waits ? MqttShared.Delivery.REFUSED : MqttShared.Delivery.DROPPED;
    }
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    MqttShared.Link open;
    synchronized (startLock) {
      stopped = true;
      startLock.notifyAll();
      open = link;
      link = null;
    }
    if (open != null) {
      open.close();
    }
    com.modcron.node.Registration timer;
    synchronized (busyLock) {
      timer = overflowTimer;
      overflowTimer = null;
    }
    if (timer != null) {
      timer.close();
    }
  }

  /**
   * A QoS 1/2 message acknowledged and dropped because the connections memory had no room to hold it
   * (a clean session): its own warn line (at most one per {@link #OVERFLOW_LOG_EVERY}, counting
   * the ones in between, never sharing the refusals' limit), and the drop alarm, which stands until
   * {@link #OVERFLOW_ALARM_STANDS} after the last such drop.
   */
  void overflowed(TriggerHost<Config> host, String topic) {
    refusedTotal.incrementAndGet();
    String line = null;
    boolean say;
    synchronized (busyLock) {
      java.time.Instant now = host.now();
      if (overflowLoggedAt != null
          && java.time.Duration.between(overflowLoggedAt, now).compareTo(OVERFLOW_LOG_EVERY) < 0) {
        overflowUnlogged++;
        overflowUnloggedTopic = topic;
      } else {
        line = overflowLine(topic, overflowUnlogged, overflowLoggedAt);
        overflowLoggedAt = now;
        overflowUnlogged = 0;
        overflowUnloggedTopic = null;
      }
      busyActive = true;
      busyDropped++;
      if (busySince == null) busySince = now;
      overflowStandsUntil = now.plus(OVERFLOW_ALARM_STANDS);
      say = sayOverflow(host, now); // if not now, the timer says it
    }
    if (line != null) {
      host.log().warn(line);
    }
    startDropTimer(host);
    if (say) {
      sayDrop(host); // with the connection's alarm if that one is up: never hidden behind it
    }
  }

  /** Starts the minute timer that says what the drop alarm could not say at once, if not running. */
  private void startDropTimer(TriggerHost<Config> host) {
    synchronized (busyLock) {
      if (overflowTimer != null) {
        return;
      }
    }
    try {
      var timer = host.schedule().every(java.time.Duration.ofMinutes(1), run -> overflowTick(host));
      boolean keep;
      synchronized (busyLock) {
        keep = overflowTimer == null;
        if (keep) overflowTimer = timer;
      }
      if (!keep) timer.close();
    } catch (TriggerDisabled ex) {
      // A stale host: the node was replaced.
    }
  }

  /** Makes the drop alarm say the overflows' count, if it may now. Under busyLock. */
  private boolean sayOverflow(TriggerHost<Config> host, java.time.Instant now) {
    if (!takesDropAlarm(DropKind.OVERFLOW, now)) {
      return false;
    }
    busyText = overflowAlarm(busyDropped, host.config().topic(), busySince);
    overflowSaid = busyDropped;
    refusedUnsaid = false; // the count has them
    return true;
  }

  /**
   * Once a minute while overflow drops are said, or a refused message's count waits behind another
   * kind's alarm: writes the count of drops the log limit held back, says the count that waited, and
   * ends the overflow alarm once it has stood its time (and the timer with the last of these).
   */
  void overflowTick(TriggerHost<Config> host) {
    String line = null;
    boolean say = false;
    boolean end = false;
    com.modcron.node.Registration timer = null;
    synchronized (busyLock) {
      java.time.Instant now = host.now();
      if (overflowUnlogged > 0
          && java.time.Duration.between(overflowLoggedAt, now).compareTo(OVERFLOW_LOG_EVERY) >= 0) {
        line =
            overflowUnlogged
                + (overflowUnlogged == 1 ? " more message" : " more messages")
                + " (the last on "
                + overflowUnloggedTopic
                + ") acknowledged and dropped since "
                + utcTime(overflowLoggedAt)
                + ": the server's connections memory had no room to hold them";
        overflowLoggedAt = now;
        overflowUnlogged = 0;
        overflowUnloggedTopic = null;
      }
      if (overflowStandsUntil == null || !now.isBefore(overflowStandsUntil)) {
        end = busyUp && overflowStandsUntil != null;
        overflowStandsUntil = null;
        if (!end && refusedUnsaid) {
          say = sayRefused(host, refusedUnsaidNever, now);
        }
        if (overflowUnlogged == 0 && (end || !refusedUnsaid)) {
          timer = overflowTimer;
          overflowTimer = null;
        }
      } else if (busyUp && overflowSaid != busyDropped) {
        say = sayOverflow(host, now); // drops not said while another kind stood
      }
    }
    if (line != null) {
      host.log().warn(line);
    }
    if (say) {
      sayDrop(host);
    }
    if (timer != null) {
      timer.close();
    }
    if (end && endBusy()) {
      if (dropText() != null) {
        sayDrop(host); // the never alarm still stands
      } else {
        dropEnded(host); // the connection's alarm stands alone if it is up
      }
    }
  }

  /** The overflow's warn line: this drop, and those the limit held back since the last line. */
  static String overflowLine(String topic, int unlogged, java.time.Instant since) {
    return "A message on "
        + topic
        + " was acknowledged and dropped: the server's connections memory"
        + " (modcron.connections.memory) had no room to hold it until the flow takes it"
        + (unlogged == 0
            ? ""
            : "; " + unlogged + " more dropped so since " + utcTime(since));
  }

  private static String utcTime(java.time.Instant t) {
    return java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss")
            .withZone(java.time.ZoneOffset.UTC)
            .format(t)
        + " UTC";
  }

  /** The drop alarm for overflows: how many, since when. */
  static String overflowAlarm(int dropped, String topic, java.time.Instant since) {
    String text =
        (dropped == 1 ? "1 message on " : dropped + " messages on ")
            + topic
            + " dropped since "
            + java.time.format.DateTimeFormatter.ofPattern("HH:mm")
                .withZone(java.time.ZoneOffset.UTC)
                .format(since)
            + " UTC: the server's connections memory had no room to hold them (see the node log)";
    return text.length() > 200 ? text.substring(0, 199) + "\u2026" : text;
  }

  /**
   * The working memory a message of this length needs at its peak, from its first byte read until
   * this node has built its message from it: the payload, and what is built from it in this mode.
   * Measured per mode (flight recordings at 128, 256 and 512 MB): see PEAK_*.
   */
  static long readNeed(String payloadAs, long length) {
    String mode = payloadAs == null || payloadAs.isBlank() ? "auto" : payloadAs;
    double peak =
        switch (mode) {
          case "binary" -> PEAK_BINARY;
          case "text" -> PEAK_TEXT;
          case "json" -> PEAK_JSON;
          default -> PEAK_AUTO;
        };
    return (long) Math.ceil(peak * length);
  }

  // The peak held per byte of payload until the message is built, by mode, measured with flight
  // recordings (every large allocation, with its stack): the payload as read, plus the String (text,
  // auto, json) or the attachment's copy (binary, when several nodes share the message; one node
  // attaches it from the reservation without a copy). The value a JSON parse builds is counted
  // apart, from the text, before it is built (parseCounted), and so is what a large text that is
  // not all ASCII needs beyond this (text).
  static final double PEAK_BINARY = 2.0;
  static final double PEAK_TEXT = 2.0;
  static final double PEAK_JSON = 2.0;
  static final double PEAK_AUTO = 2.0;

  static Message build(TriggerHost<Config> host, MqttShared.Incoming in, String payloadAs) {
    com.modcron.node.MemoryLease[] leases = new com.modcron.node.MemoryLease[2];
    Message m = build(host, in, payloadAs, leases, null);
    close(leases);
    return m;
  }

  private static void close(com.modcron.node.MemoryLease[] leases) {
    for (int i = 0; i < leases.length; i++) {
      if (leases[i] != null) {
        leases[i].close();
        leases[i] = null;
      }
    }
  }

  /**
   * The message for one MQTT message. A JSON body of {@link HttpIn#PARSE_RESERVE_FROM} characters
   * or more is made into a value only with the value's working memory reserved first, counted from
   * the text ({@link Json#treeEstimate}), as Transform's json-parse counts it. The leases for the
   * value and for a text that is not ASCII ({@link #text}) are put in {@code leases} (first and
   * second) for the caller to give back once the message is handed on; none is left open when this
   * throws.
   *
   * @throws NoRoomForValue when the server has no room for the value or the text now: nothing is
   *     built
   */
  static Message build(
      TriggerHost<Config> host,
      MqttShared.Incoming in,
      String payloadAs,
      com.modcron.node.MemoryLease[] leases,
      NumberText.KeptLog keptLog) {
    try {
      return built(host, in, payloadAs, leases, keptLog);
    } catch (RuntimeException e) {
      close(leases);
      throw e;
    }
  }

  private static Message built(
      TriggerHost<Config> host,
      MqttShared.Incoming in,
      String payloadAs,
      com.modcron.node.MemoryLease[] leases,
      NumberText.KeptLog keptLog) {
    String mode = payloadAs == null || payloadAs.isBlank() ? "auto" : payloadAs;
    ObjectNode payload = JSON.createObjectNode();
    payload.put("topic", in.topic());
    payload.put("qos", in.qos());
    payload.put("retain", in.retained());
    payload.put("duplicate", in.duplicate());
    // a large body read as JSON is parsed from its bytes, the text made only if it stays text
    Parsed fromBytes = mode.equals("json") || mode.equals("auto") ? parseBytes(host, in, mode, leases, keptLog) : null;
    String text =
        mode.equals("binary") || (fromBytes != null && fromBytes.value() != null)
            ? null
            : text(host, in, leases);
    JsonNode body = fromBytes == null ? null : fromBytes.value();
    if (body != null) {
      payload.set("payload", body);
    } else if (text != null) {
      switch (mode) {
        case "text" -> body = JSON.getNodeFactory().stringNode(text);
        case "json" -> {
          try {
            if (fromBytes != null) throw fromBytes.failed();
            body = parseCounted(host, in, text, leases, keptLog);
          } catch (NoRoomForValue e) {
            throw e;
          } catch (RuntimeException e) {
            if (Json.isTooDeep(e)) {
              throw new Json.TooDeepException(e);
            }
            host.log().warn("The body on " + in.topic() + " is not JSON; passed as text");
            body = JSON.getNodeFactory().stringNode(text);
          }
        }
        default -> {
          String t = text.strip();
          body = JSON.getNodeFactory().stringNode(text);
          if (fromBytes != null) {
            // parsed from the bytes already and not JSON after all: stays text
          } else if (t.startsWith("{") || t.startsWith("[")) {
            try {
              body = parseCounted(host, in, t, leases, keptLog);
            } catch (NoRoomForValue e) {
              throw e;
            } catch (RuntimeException e) {
              if (Json.isTooDeep(e)) {
                throw new Json.TooDeepException(e);
              }
              // Not JSON after all: stays text.
            }
          }
        }
      }
      payload.set("payload", body);
    }
    Message m = host.newMessage(payload);
    if (text == null && body == null) {
      payload.put("size", in.payload().length);
      com.modcron.node.MemoryLease work = in.work();
      m =
          work != null
              // the payload array becomes the attachment without a copy, leaving the reservation
              ? m.withAttachment(work.attachment("payload", "application/octet-stream", in.payload()))
              : m.withAttachment("payload", "application/octet-stream", in.payload());
    }
    return m;
  }


  /**
   * The JSON text as a value, its working memory reserved first when it is large; the lease, open,
   * in {@code leases}. Without waiting: the client's thread hands messages on, and its turn also
   * completes the connection's other work.
   */
  private static JsonNode parseCounted(
      TriggerHost<Config> host,
      MqttShared.Incoming in,
      String text,
      com.modcron.node.MemoryLease[] leases,
      NumberText.KeptLog keptLog) {
    if (text.length() < Json.RESERVE_FROM || !startsAsJson(text)) {
      return JsonNumbers.logged(keptLog, host.log(), host::now, () -> JSON.readTree(text)); // small, or not JSON: fails at once and stays text
    }
    // the value and what the parser holds while it reads a long text (Json.treeNeed), the shared
    // rule of the triggers that parse JSON they receive; the read's reservation, when this node
    // has one, grows by it: one ask, so a value larger than the server's working memory is still
    // given when nothing else is held (a second lease beside the read's would never be alone)
    com.modcron.node.MemoryLease lease;
    try {
      lease = Json.reserveTree(host.memory(), in.work(), text, false, null);
    } catch (Overloaded e) {
      throw NoRoomForValue.json(in, text.length(), Json.treeNeed(text), e);
    }
    try {
      JsonNode value = JsonNumbers.logged(keptLog, host.log(), host::now, () -> JSON.readTree(text));
      leases[0] = lease;
      return value;
    } catch (RuntimeException e) {
      if (lease != null) {
        lease.close();
      }
      throw e;
    }
  }

  /**
   * A large body's parse from its bytes: the value, or the failure of a parse tried (the body then
   * stays text as it would have); null when not tried, and the body goes the text's way. Tried for
   * a body read as JSON whose text ({@code text.strip()} in auto) is {@link Json#RESERVE_FROM}
   * characters or more and starts as JSON: the same text the text's way parses and counts, read
   * from the bytes so that the text is never made beside the value (measured, flight recording at
   * 512 MB: the payload, the text, the parser's pieces of the longest text value (two bytes a
   * character) and its builder, and the value, all held at once). The read's reservation held the
   * text's room: the value grows it by its own need less that.
   */
  private static Parsed parseBytes(
      TriggerHost<Config> host,
      MqttShared.Incoming in,
      String mode,
      com.modcron.node.MemoryLease[] leases,
      NumberText.KeptLog keptLog) {
    byte[] b = in.payload();
    if (b.length < Json.RESERVE_FROM || !validUtf8(b)) {
      return null;
    }
    int from = 0;
    int to = b.length;
    if (mode.equals("auto")) { // as String.strip(): white space by Character.isWhitespace
      while (from < to) {
        int n = codePointLength(b, from);
        if (!Character.isWhitespace(codePointAt(b, from, n))) break;
        from += n;
      }
      while (to > from) {
        int start = to - 1;
        while ((b[start] & 0xC0) == 0x80) start--;
        if (!Character.isWhitespace(codePointAt(b, start, to - start))) break;
        to = start;
      }
      if (from == to || (b[from] != '{' && b[from] != '[')) {
        return null; // stays text, as its text would
      }
    } else if (to >= 3 && (b[0] & 0xFF) == 0xEF && (b[1] & 0xFF) == 0xBB && (b[2] & 0xFF) == 0xBF) {
      return null; // a byte-order mark: the mapper skips it in bytes, refuses it in a text
    }
    for (int i = from; i < Math.min(to, from + 4); i++) {
      if (b[i] == 0) return null; // the mapper would take the bytes for UTF-16 or UTF-32
    }
    long chars = Json.estimateChars(b, from, to);
    if (chars < Json.RESERVE_FROM || !startsAsJson(b, from, to)) {
      return null;
    }
    com.modcron.node.MemoryLease held = in.work();
    long needs = Json.treeNeedUtf8(b, from, to - from, chars);
    com.modcron.node.MemoryLease lease;
    try {
      // the read's reservation counted the text (PEAK_JSON, PEAK_AUTO): not made here
      lease = Json.reserve(host.memory(), held, held != null ? needs - b.length : needs, false, null);
    } catch (Overloaded e) {
      throw NoRoomForValue.json(in, chars, Math.max(0, held != null ? needs - b.length : needs), e);
    }
    try {
      int at = from, length = to - from;
      JsonNode value = JsonNumbers.logged(keptLog, host.log(), host::now, () -> JSON.readTree(b, at, length));
      leases[0] = lease;
      return new Parsed(value, null);
    } catch (RuntimeException e) {
      if (lease != null) {
        lease.close();
      }
      if (Json.isTooDeep(e)) {
        throw new Json.TooDeepException(e);
      }
      return new Parsed(null, e);
    }
  }

  /** {@link #parseBytes}'s outcome: the value, or why the parse failed. */
  private record Parsed(JsonNode value, RuntimeException failed) {}

  /** The length of the UTF-8 sequence that starts at {@code i} (valid UTF-8). */
  private static int codePointLength(byte[] b, int i) {
    int c = b[i] & 0xFF;
    return c < 0x80 ? 1 : c < 0xE0 ? 2 : c < 0xF0 ? 3 : 4;
  }

  /** The code point of the {@code n}-byte UTF-8 sequence at {@code i} (valid UTF-8). */
  private static int codePointAt(byte[] b, int i, int n) {
    int cp = n == 1 ? b[i] : b[i] & (0x3F >> (n - 1));
    for (int k = 1; k < n; k++) cp = (cp << 6) | (b[i + k] & 0x3F);
    return cp;
  }

  /** {@link #startsAsJson(String)} of the text these bytes are. */
  static boolean startsAsJson(byte[] b, int from, int to) {
    for (int i = from; i < to; i++) {
      int c = b[i];
      if (c == ' ' || c == '\t' || c == '\n' || c == '\r') continue;
      return c == '{' || c == '[' || c == '"' || c == '-' || (c >= '0' && c <= '9')
          || c == 't' || c == 'f' || c == 'n';
    }
    return false;
  }

  /** Whether the text's first character other than white space can start a JSON value. */
  static boolean startsAsJson(String text) {
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (c == ' ' || c == '\t' || c == '\n' || c == '\r') continue;
      return c == '{' || c == '[' || c == '"' || c == '-' || (c >= '0' && c <= '9')
          || c == 't' || c == 'f' || c == 'n';
    }
    return false;
  }

  /** The first part of the words: the message, and what became of it. */
  private static String what(MqttShared.Incoming in, String became) {
    return "A message of " + Sizes.words(in.payload().length) + " on " + in.topic() + " " + became;
  }

  /** What a message that has no room is to be made into, for its words. */
  private enum Made {
    JSON(
        "its JSON (%s characters) as a value",
        " With 'Payload as' set to 'text' it needs less memory, and is passed on as text if there"
            + " is room."),
    TEXT(
        "its text (%s characters)",
        " With 'Payload as' set to 'binary' it is passed on as an attachment, which needs less.");

    final String what;
    final String instead;

    Made(String what, String instead) {
      this.what = what;
      this.instead = instead;
    }
  }

  /** Why: what the value or text needs, then the server's own words. */
  private static String why(Made made, long chars, long needs, Overloaded e, boolean never) {
    String server =
        e.getMessage() == null || e.getMessage().isBlank() ? "" : " " + e.getMessage().strip();
    return made.what.replace("%s", Sizes.count(chars))
        + " needs "
        + Sizes.words(needs)
        + " of working memory"
        + (never ? "." : " the server has no room for now.")
        + server;
  }

  /** The words for a body not made into its value or text for want of working memory (not "never" at QoS 1/2). */
  private static String noRoomWords(
      Made made, MqttShared.Incoming in, long chars, long needs, Overloaded e) {
    boolean never = Refusal.never(e, needs);
    return what(in, in.qos() == 0 ? "was dropped" : "was not taken")
        + ": "
        + why(made, chars, needs, e, never)
        + (in.qos() == 0
            ? " A QoS 0 message is not sent again."
            : " The message waits at the broker and is offered again.")
        + made.instead;
  }

  /** A body the server has no room to make into its value or its text: nothing was built. */
  static final class NoRoomForValue extends RuntimeException {
    final Overloaded overloaded;

    /** More than the server can ever give this node. */
    final boolean never;

    /** At QoS 1/2, never: the node error line when it is acknowledged and dropped. */
    final String neverLine;

    static NoRoomForValue json(MqttShared.Incoming in, long chars, long needs, Overloaded cause) {
      return new NoRoomForValue(Made.JSON, in, chars, needs, cause);
    }

    static NoRoomForValue text(MqttShared.Incoming in, long chars, long needs, Overloaded cause) {
      return new NoRoomForValue(Made.TEXT, in, chars, needs, cause);
    }

    private NoRoomForValue(
        Made made, MqttShared.Incoming in, long chars, long needs, Overloaded cause) {
      super(noRoomWords(made, in, chars, needs, cause), cause);
      this.overloaded = cause;
      this.never = Refusal.never(cause, needs);
      this.neverLine =
          what(in, "can never fit and was dropped")
              + ": "
              + why(made, chars, needs, cause, true)
              + " It was acknowledged, so the broker does not send it again."
              + made.instead;
    }
  }

  /**
   * From this many bytes a body that is not all ASCII has its text's memory asked for before the
   * text is made. A smaller one is only built the way that holds less: asked for, it would be
   * refused on a server with little free memory for one character with an accent.
   */
  static final int TEXT_RESERVE_FROM = 4 * 1024 * 1024;

  /**
   * The body as text, or null if it is not valid UTF-8. One that is not all ASCII is built from
   * pieces ({@link LargeText}), a large one reserved for first: the JDK's own way holds up to five
   * times the bytes beside them, where the read's reservation has room for one copy. The lease,
   * open, in {@code leases}; none when the read's own grew. Without waiting, as {@link
   * #parseCounted}.
   */
  private static String text(
      TriggerHost<Config> host, MqttShared.Incoming in, com.modcron.node.MemoryLease[] leases) {
    byte[] b = in.payload();
    if (b.length < Json.RESERVE_FROM || AttachmentData.ascii(b) || !validUtf8(b)) {
      return utf8(b);
    }
    try {
      LargeText.Measure m = AttachmentData.measure(b);
      if (b.length >= TEXT_RESERVE_FROM) {
        com.modcron.node.MemoryLease work = in.work();
        // what the read's reservation holds beside the payload is there for the text
        long needs = m.building() - (work == null ? 0 : Math.max(0, work.bytes() - b.length));
        try {
          leases[1] = Json.reserve(host.memory(), work, needs, false, null);
        } catch (Overloaded e) {
          throw NoRoomForValue.text(in, m.chars(), needs, e);
        }
      }
      return LargeText.build(Transform.utf8Reader(b), m);
    } catch (java.io.IOException never) {
      throw new java.io.UncheckedIOException(never); // an array, checked as UTF-8 above
    }
  }

  /**
   * The bytes as text, or null if they are not valid UTF-8. Checked first without a copy, then
   * made into one String (one copy when all ASCII; for others see {@link #text}).
   */
  static String utf8(byte[] bytes) {
    if (!validUtf8(bytes)) {
      return null;
    }
    return new String(bytes, StandardCharsets.UTF_8);
  }

  /** Whether the bytes are well-formed UTF-8: no overlong form, no surrogate, at most U+10FFFF. */
  static boolean validUtf8(byte[] b) {
    int i = 0;
    int n = b.length;
    while (i < n) {
      int c = b[i] & 0xFF;
      if (c < 0x80) {
        i++;
        continue;
      }
      int more;
      int least;
      if (c >= 0xC2 && c <= 0xDF) {
        more = 1;
        least = 0x80;
      } else if (c >= 0xE0 && c <= 0xEF) {
        more = 2;
        least = 0x800;
      } else if (c >= 0xF0 && c <= 0xF4) {
        more = 3;
        least = 0x10000;
      } else {
        return false;
      }
      if (i + more >= n) {
        return false;
      }
      int cp = c & (0x3F >> more);
      for (int k = 1; k <= more; k++) {
        int cc = b[i + k] & 0xFF;
        if ((cc & 0xC0) != 0x80) {
          return false;
        }
        cp = (cp << 6) | (cc & 0x3F);
      }
      if (cp < least || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) {
        return false;
      }
      i += more + 1;
    }
    return true;
  }

  /**
   * Whether the broker service it names says not to check the broker's certificate (with TLS), read
   * as at start: a change to the service counts from the node's next start.
   */
  @Override
  public boolean skipsTlsChecks(Config c, com.modcron.node.ServiceView services) {
    MqttShared.Settings s = MqttShared.settingsOf(services, c.broker());
    return s != null && s.skipsTlsChecks();
  }

  /**
   * The MQTT client of its broker (one for all nodes on the same broker settings, keyed by them)
   * and its topic filter: what it opens while connected.
   */
  @Override
  public List<com.modcron.node.ConnectionNeed> connections(
      Config c, com.modcron.node.ServiceView services) {
    MqttShared.Settings s = MqttShared.settingsOf(services, c.broker());
    if (s == null || c.topic() == null || c.topic().isBlank()) {
      return List.of();
    }
    return List.of(MqttShared.clientNeed(s), MqttShared.filterNeed(s, c.topic()));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    MqttBroker.check(c.broker(), draft, problems);
    if (c.topic() == null || c.topic().isBlank()) {
      problems.add(Problem.error("topic", "A topic is required."));
    } else {
      try {
        org.eclipse.paho.client.mqttv3.MqttTopic.validate(c.topic(), true);
      } catch (IllegalArgumentException e) {
        problems.add(Problem.error("topic", "Not a valid topic filter: " + e.getMessage()));
      }
    }
    if (c.qos() != null && (c.qos() < 0 || c.qos() > 2)) {
      problems.add(Problem.error("qos", "QoS is 0, 1 or 2."));
    }
    if (c.payloadAs() != null
        && !List.of("auto", "text", "json", "binary").contains(c.payloadAs())) {
      problems.add(Problem.error("payloadAs", "Choose auto, text, json or binary."));
    }
    if (c.giveUpMinutes() != null && c.giveUpMinutes() < 0) {
      problems.add(Problem.error("giveUpMinutes", "0 or more minutes."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.callsOut());
  }
}
