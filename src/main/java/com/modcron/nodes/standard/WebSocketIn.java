// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.TlsTrust;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.WebSocketConnection;
import com.modcron.node.WebSocketHandler;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "websocket-in",
    takesOutsideInput = true,
    outputsNote =
        "'out' for each message received, plus 'connected' when Connect events is on and"
            + " 'disconnected' when Disconnect events is on.",
    name = "WebSocket In",
    category = "web",
    icon = "plug-connected",
    description =
        """
        Receives WebSocket messages and sends each one into the flow. In 'listen' mode it \
        accepts connections on a path of the server's HTTP listener for flows \
        (`ws://host:port/hooks/<namespace id>/<path>`); in 'connect' mode it connects out to a \
        WebSocket server.

        ## What it does

        For a wss:// URL its certificate is checked unless 'Don't check the server's \
        certificate' is on, and one this server does not trust is said in words naming both \
        ways out (log, alarm).

        In connect mode the node reconnects after 1, 2, 4 ... up to 60 seconds if asked; with \
        reconnecting off, a connection that closes or cannot be made reports the trigger as \
        failed (a crash of the listener).

        ## Output

        Each text or binary frame becomes one message by 'out', with the payload \
        `{connectionId, path, payload}`: the text, parsed as JSON when it is a JSON object or \
        array (see 'Text as'), and a binary frame as an attachment named payload with the \
        payload field left out and size added. The connection id lets a WebSocket Out node \
        answer on the same connection.

        Two optional outputs, 'connected' and 'disconnected', carry one message each time a \
        connection opens or closes: `{event, connectionId, path, query, headers}` and `{event, \
        connectionId, path, code, reason}`.

        ## When the flow has no room

        When the flow has no room for a message (an inbox closed for want of memory) the \
        frame is dropped and the sender is told. A message read as JSON, 64 KB or more, is \
        dropped the same way when the server has no working memory for its value now: the \
        value is counted from the text before it is built (about 20 times the text for a list \
        of texts, 37 for a list of small records, the server's copies included). A message \
        that can never fit this server (its value needs more working memory than one node can \
        ever have, or the message is larger than all the inboxes may hold) closes the \
        connection with code 1009, with either setting: sending it again will not help.

        - In listen mode the setting 'When the flow has no room' decides: 'close' (the default) \
        closes that client's connection with code 1013, 'reply' keeps it and sends the client \
        one text frame, `{"error":{"code":"flow-busy",...}}`.
        - In connect mode the remote is the sender, so the connection stays and the node \
        raises its alarm, with how many messages were dropped since when; the alarm ends when \
        a message is taken again, and it gives way to the 'Not connected' alarm.

        What the client is told never names a node; the node log has the full reason, one line \
        per 10 seconds at most.

        ## Limits

        A connection the server itself refuses or drops (close code 4013) because outbound \
        WebSocket connections are using too much of the connections memory (setting \
        `modcron.connections.memory`) is tried again later, even with reconnecting off. The \
        node raises its alarm (with the server's reason and how many times in a row) and \
        connects again after 1, 2, 4 ... up to 5 minutes, a little earlier or later at random; \
        it ends the alarm once a connection has stayed open 30 seconds. (A refused connection \
        may open before it is closed, so an open alone does not end the wait's growth: \
        thousands of refused nodes would otherwise retry every second.)

        With reconnecting on, a node that cannot connect raises the same alarm after 3 failed \
        tries in a row ('Not connected since ...'), and keeps one alarm while it is not \
        connected, whatever the cause; alarm and log lines never show the address's path, \
        query or user name.

        ## Errors

        A trigger has no error output: a frame that cannot be turned into a message is written \
        to the node log and dropped.

        ## Good to know

        While the trigger is disabled, being reset, restarted after a crash or redeployed, its \
        paths stay reserved: a client that connects is closed at once with 1013 (try again \
        later), and so are the clients open at a disable, a reset, a crash's restart or a \
        redeploy with a new config (1001 only when the node leaves the running configuration \
        or its path is dropped). A hard failed trigger's paths do the same until a reset. A \
        path the new config drops is free again once the new instance is up.

        A disabled trigger ignores frames.""")
public class WebSocketIn implements TriggerNode<WebSocketIn.Config> {

  public record Config(
      @Field(
              label = "Mode",
              kind = FieldKind.SELECT,
              options = {"listen", "connect"},
              defaultValue = "\"listen\"",
              help =
                  "listen: accept connections from clients on a path of this server. connect:"
                      + " connect out to a WebSocket server.")
          String mode,
      @Field(
              label = "Path",
              kind = FieldKind.TEXT,
              showWhen = "mode=listen",
              help =
                  "The path, for example /chat. On the default listener it follows "
                  + "/hooks/<namespace id>; on any other listener it is the whole "
                  + "path. Unique per listener; separate from HTTP paths.\n\n"
                  + "The namespace's ID, never its name, is in the address: renaming "
                  + "the namespace changes nothing, and an address it had before "
                  + "(its old name, or a former ID) keeps answering as a webhook "
                  + "alias until it is removed.")
          String path,
      @Field(
              label = "URL",
              kind = FieldKind.TEXT,
              showWhen = "mode=connect",
              help = "The address to connect to, starting ws:// or wss://.")
          String url,
      @Field(
              label = "Headers",
              kind = FieldKind.KEY_VALUE,
              showWhen = "mode=connect",
              help = "Headers to send when connecting, for example Authorization.")
          Map<String, String> headers,
      @Field(
              label = "Reconnect",
              kind = FieldKind.BOOLEAN,
              defaultValue = "true",
              showWhen = "mode=connect",
              help =
                  "Connect again, after a wait that grows from 1 to 60 seconds, "
                  + "when the connection closes or cannot be made. Off: the trigger "
                  + "is reported as failed.\n\n"
                  + "Either way, a connection the server refuses for want of memory "
                  + "(outbound WebSocket connections use too much of it, close code "
                  + "4013) raises the node's alarm and is tried again after a wait "
                  + "that grows up to 5 minutes, even with Reconnect off: Off "
                  + "applies to the remote end closing, not to a refusal by this "
                  + "server. The wait starts again from 1 second only once a "
                  + "connection has stayed open 30 seconds.")
          Boolean reconnect,
      @Field(
              label = "Text as",
              kind = FieldKind.SELECT,
              options = {"auto", "text", "json"},
              defaultValue = "\"auto\"",
              help =
                  "auto: a JSON object or array if the text is one, otherwise text. text: always"
                      + " text. json: any JSON value, or text if it is not JSON (a warning is"
                      + " logged).")
          String textAs,
      @Field(
              label = "Connect events",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = "Add an output 'connected' that gets a message each time a connection opens.")
          Boolean connectEvents,
      @Field(
              label = "Disconnect events",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Add an output 'disconnected' that gets a message each time a connection closes.")
          Boolean disconnectEvents,
      @Field(
              label = "Listener",
              kind = FieldKind.LISTENER,
              pathField = "path",
              webSocket = true,
              showWhen = "mode=listen",
              help =
                  "Which HTTP listener for flows accepts the connections. Empty is "
                  + "the standard one.\n\n"
                  + "On any other listener (a server setting, each on its own port) the "
                  + "path is the whole address path, with no /hooks and no namespace, "
                  + "and is unique across namespaces.\n\n"
                  + "\"Reached at\" under this field shows the full address.")
          String listener,
      @Field(
              label = "When the flow has no room",
              kind = FieldKind.SELECT,
              options = {"close", "reply"},
              defaultValue = "\"close\"",
              showWhen = "mode=listen",
              help =
                  "What a client is told when the flow cannot take its message now "
                  + "(an inbox is closed for want of memory).\n\n"
                  + "- close: that client's connection is closed with code 1013 "
                  + "(\"the flow is busy: try again shortly\"), the usual sign to try "
                  + "again later.\n"
                  + "- reply: the connection stays open and the client gets one text "
                  + "frame, {\"error\":{\"code\":\"flow-busy\",\"message\":\"The flow is not "
                  + "taking messages now; try again later.\"}}, for each message "
                  + "refused; the next message goes through once the flow has room.\n\n"
                  + "Either way the message is dropped, and the node log says so. In "
                  + "connect mode the remote is the sender: the connection stays and "
                  + "the node's alarm says how many messages were dropped.")
          String whenBusy,
      @Field(
              label = "Don't check the server's certificate",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "mode=connect",
              help =
                  "For a wss:// URL. Off (the default): the server's certificate must come from an"
                      + " authority this server trusts (Java's own, or one in"
                      + " modcron.tls.extra-certificates) and name the host. On: it is not checked"
                      + " at all (any issuer, self-signed, expired, any name), for a server whose"
                      + " certificate cannot be put there. Anyone on the network path could then"
                      + " read or change the messages both ways, the headers included. The draft"
                      + " check and the node log say so.")
          Boolean skipTlsChecks) {

    /** Without 'Don't check the server's certificate' (off). */
    public Config(
        String mode,
        String path,
        String url,
        Map<String, String> headers,
        Boolean reconnect,
        String textAs,
        Boolean connectEvents,
        Boolean disconnectEvents,
        String listener,
        String whenBusy) {
      this(
          mode,
          path,
          url,
          headers,
          reconnect,
          textAs,
          connectEvents,
          disconnectEvents,
          listener,
          whenBusy,
          null);
    }

    /** With no 'When the flow has no room' setting: close. */
    Config(
        String mode,
        String path,
        String url,
        Map<String, String> headers,
        Boolean reconnect,
        String textAs,
        Boolean connectEvents,
        Boolean disconnectEvents,
        String listener) {
      this(
          mode,
          path,
          url,
          headers,
          reconnect,
          textAs,
          connectEvents,
          disconnectEvents,
          listener,
          null);
    }

    /** On the standard listener. */
    Config(
        String mode,
        String path,
        String url,
        Map<String, String> headers,
        Boolean reconnect,
        String textAs,
        Boolean connectEvents,
        Boolean disconnectEvents) {
      this(mode, path, url, headers, reconnect, textAs, connectEvents, disconnectEvents, null);
    }

    boolean replies() {
      return "reply".equals(whenBusy);
    }
  }

  private static final JsonMapper JSON = Json.MAPPER;

  /** The reconnect timer: lives while a WebSocket In node is started. */
  private static final Shared<ScheduledThreadPoolExecutor> TIMER =
      Shared.timer("modcron-websocket-in-reconnect");

  private final Shared.Hold<ScheduledThreadPoolExecutor> timerHold = new Shared.Hold<>(TIMER);

  /** How many reconnect tasks are queued now, 0 when no node runs (for tests). */
  static int queuedReconnects() {
    ScheduledThreadPoolExecutor t = TIMER.current();
    return t == null ? 0 : t.getQueue().size();
  }

  private volatile Registration registration;
  private volatile boolean stopped;

  /** The timer of this node's tries, null while it is stopped (tests put their own here). */
  volatile ScheduledThreadPoolExecutor timer;

  private volatile int attempt;

  /** Refusals by this server in a row, since a connection last stayed open {@link #STABLE_SECONDS} seconds. */
  private volatile int refusalsInRow;

  /** Failed tries (not refusals by this server) since a connection last stayed open. */
  private volatile int failuresInRow;

  /**
   * Whether this run of failed tries has had a refusal by this server: it waits at the long cap.
   */
  private volatile boolean refusedInRun;

  /** Since when the node has not been connected (null while connected, or before the first try). */
  private volatile java.time.Instant notConnectedSince;

  /** Failed tries in a row after which a node that cannot connect raises its alarm. */
  static final int FAILURES_BEFORE_ALARM = 3;

  /**
   * A text with every ws:// or wss:// address cut to its scheme, host and port: a connect URL may
   * carry a token in its query or user info, and alarm and log text are shown.
   */
  static String withoutAddresses(String text) {
    if (text == null) return "";
    java.util.regex.Matcher m =
        java.util.regex.Pattern.compile("(?i)\\b(wss?|https?)://[^\\s\"')]+").matcher(text);
    StringBuilder b = new StringBuilder();
    while (m.find()) {
      String shown;
      try {
        URI u = URI.create(m.group());
        shown =
            m.group(1).toLowerCase(java.util.Locale.ROOT)
                + "://"
                + (u.getHost() == null ? "?" : u.getHost())
                + (u.getPort() < 0 ? "" : ":" + u.getPort());
      } catch (RuntimeException e) {
        shown = m.group(1).toLowerCase(java.util.Locale.ROOT) + "://…";
      }
      m.appendReplacement(b, java.util.regex.Matcher.quoteReplacement(shown));
    }
    m.appendTail(b);
    return b.toString();
  }

  /** Ends the back-off and the refusal's alarm once a connection has stayed open long enough. */
  private volatile ScheduledFuture<?> stable;

  /**
   * How long a connection must stay open before the wait starts again from 1 s and a refusal's
   * alarm ends (A connection this server refuses may open first and is closed with
   * 4013 just after; resetting at the open made 2,000 refused nodes retry every second).
   */
  static final long STABLE_SECONDS = 30;

  /**
   * The longest wait after a refusal by this server: 5 minutes. With the jitter
   * (at most 20 % later) a refused node tries at least every 6 minutes; the engine keeps a refused
   * node's alarm folded under its "outbound" server alarm for 7 minutes after the last refusal
   * (EngineCore.OUTBOUND_ALARM_STANDS). Raising this cap or the jitter needs that raised too.
   */
  static final long REFUSED_MAX_SECONDS = 300;

  /** A factor from 0.8 to 1.2 for each wait after a refusal, so refused nodes spread out. */
  volatile java.util.function.DoubleSupplier jitter =
      () -> 0.8 + 0.4 * java.util.concurrent.ThreadLocalRandom.current().nextDouble();

  private final FlowBusy busy = new FlowBusy();
  private final NumberText.KeptLog keptLog = new NumberText.KeptLog();

  // The busy alarm of connect mode: frames the remote sent that the flow refused.
  private final Object busyLock = new Object();
  private volatile boolean busyActive;
  private boolean busyUp;
  private int busyDropped;
  private java.time.Instant busySince;
  private java.time.Instant busyAlarmAt;

  /** The busy alarm's text is renewed at most this often (each raise writes an event). */
  static final java.time.Duration BUSY_ALARM_EVERY = java.time.Duration.ofSeconds(10);

  private volatile ScheduledFuture<?> pending;

  /**
   * Held while a try is planned and kept in {@link #pending}. The try may run, fail and plan the
   * next one before the thread that planned it goes on: without this, that thread took the next
   * try for the old one and cancelled it, and the node never tried again.
   */
  private final Object planning = new Object();

  /**
   * Milliseconds in one second of waiting for nodes made from now on: 1000. Tests against the real
   * engine make it small, as they cannot reach the node itself.
   */
  static volatile long defaultWaitUnitMillis = 1000;

  /** Milliseconds in one second of waiting: tests make it small to see the whole back-off. */
  volatile long waitUnitMillis = defaultWaitUnitMillis;

  /** The wait before try number {@code attempt} (from 0): 1, 2, 4 ... seconds, at most 60. */
  static long backOffSeconds(int attempt) {
    return Math.min(60, 1L << Math.min(attempt, 6));
  }

  /** The wait after a refusal by this server: 1, 2, 4 ... seconds, at most 5 minutes. */
  static long refusedBackOffSeconds(int attempt) {
    return Math.min(REFUSED_MAX_SECONDS, 1L << Math.min(attempt, 9));
  }

  @Override
  public List<String> outputs(Config c) {
    List<String> outputs = new ArrayList<>(List.of("out"));
    if (c != null && Boolean.TRUE.equals(c.connectEvents())) {
      outputs.add("connected");
    }
    if (c != null && Boolean.TRUE.equals(c.disconnectEvents())) {
      outputs.add("disconnected");
    }
    return outputs;
  }

  @Override
  public void start(TriggerHost<Config> host) {
    stopped = false;
    timer = timerHold.take();
    Config c = host.config();
    if ("connect".equals(c.mode())) {
      connect(host);
    } else {
      registration =
          host.webSocket(HttpIn.listenerOf(c.listener()))
              .listen(HttpIn.normalise(c.path()), handler(host, false));
    }
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    stopped = true;
    ScheduledFuture<?> w = pending;
    pending = null;
    if (w != null) {
      w.cancel(false); // ends a wait at once; the timer drops it from its queue
    }
    ScheduledFuture<?> st = stable;
    stable = null;
    if (st != null) {
      st.cancel(false);
    }
    Registration r = registration;
    registration = null;
    if (r != null) {
      r.close();
    }
    timer = null;
    timerHold.drop();
  }

  private void connect(TriggerHost<Config> host) {
    Config c = host.config();
    try {
      registration =
          host.webSocket()
              .connect(
                  URI.create(c.url().strip()),
                  c.headers() == null ? Map.of() : c.headers(),
                  handler(host, true),
                  skipsTlsChecks(c, null) ? TlsTrust.UNVERIFIED : TlsTrust.VERIFIED);
    } catch (RuntimeException | NodeError e) {
      // never the address itself: it may carry a token
      String why = withoutAddresses(e.getMessage());
      host.log().warn("Cannot connect: " + why);
      lost(host, "could not connect: " + why);
    }
  }

  /** The connection is gone: try again if asked, or fail the trigger. */
  private void lost(TriggerHost<Config> host, String why) {
    if (stopped) {
      return;
    }
    if (!Boolean.FALSE.equals(host.config().reconnect())) {
      failuresInRow++;
      retry(host, "The WebSocket connection is down (" + why + ")", null, why);
    } else {
      clearAlarm(host); // the trigger's failure takes over
      host.fail(
          new IllegalStateException("The WebSocket connection is down: " + withoutAddresses(why)));
    }
  }

  /**
   * The server refused the connection, or dropped it, for want of memory (close code {@link
   * WebSocketHandler#REFUSED_BY_SERVER}): raise the alarm and connect again after the back-off,
   * whether Reconnect is on or not. This is the server saying no, not the remote end closing.
   */
  private void refused(TriggerHost<Config> host, String reason) {
    if (stopped) {
      return;
    }
    String why = reason == null || reason.isBlank() ? "no reason given" : reason.strip();
    refusalsInRow++;
    refusedInRun = true;
    retry(
        host,
        "Refused by this server (outbound WebSocket connections are using too much of its memory;"
            + " reason: "
            + why
            + ")",
        why,
        null);
  }

  /**
   * Waits the back-off on the timer (a wait {@link #stop} cancels), then connects again. With an
   * alarm reason, raises the node's alarm first.
   */
  private void retry(TriggerHost<Config> host, String what, String alarmReason, String failure) {
    if (notConnectedSince == null) notConnectedSince = host.now();
    boolean wasBusy = endBusy(); // the not-connected alarm takes over
    // a run of failed tries that has had a refusal waits at the long cap, whatever came after
    boolean refusal = refusedInRun;
    long base = refusal ? refusedBackOffSeconds(attempt++) : backOffSeconds(attempt++);
    // after a refusal, a little earlier or later at random, so refused nodes do not retry in step
    long waitMillis =
        refusal ? Math.round(base * waitUnitMillis * jitter.getAsDouble()) : base * waitUnitMillis;
    long wait = Math.max(1, Math.round(waitMillis / (double) waitUnitMillis));
    host.log()
        .warn(
            withoutAddresses(what)
                + "; connecting again in "
                + wait
                + " s"
                + (alarmReason != null ? offNote(host) : ""));
    // one alarm while the node is not connected, whatever the cause: its text changes, it is not
    // ended in between (ended and raised again on each try, 1,800 nodes would fill the event log)
    if (alarmReason != null) {
      raiseAlarm(host, alarmReason, wait);
    } else if (failure != null
        && (failuresInRow >= FAILURES_BEFORE_ALARM || refusalsInRow > 0 || alarmUp)) {
      raiseNotConnected(host, failure, wait);
    } else if (wasBusy) {
      clearAlarm(host); // no alarm of its own yet: the busy one must not stay
    }
    ScheduledThreadPoolExecutor t = timer;
    if (t == null) {
      return; // stopped just now
    }
    try {
      synchronized (planning) {
        ScheduledFuture<?> f =
            t.schedule(
                () -> {
                  if (!stopped) {
                    connect(host);
                  }
                },
                waitMillis,
                TimeUnit.MILLISECONDS);
        ScheduledFuture<?> old = pending;
        pending = f;
        if (old != null) {
          old.cancel(false);
        }
        if (stopped) {
          f.cancel(false); // stop() came in between
        }
      }
    } catch (java.util.concurrent.RejectedExecutionException e) {
      // The node was stopped between the check and now: nothing to reconnect.
    }
  }

  /** The longest alarm text the engine keeps. */
  private static final int ALARM_MAX = 200;

  /**
   * The engine's note at the end of a close reason: "; 3 frames accepted but not sent (12 KiB)".
   */
  private static final String FRAMES_SUFFIX =
      ";\\s*\\d+ frames? accepted but not sent \\([^)]*\\)\\s*$";

  /** How the engine's reason for a refusal starts (node-api.md, WebSocketHandler). */
  static final String REFUSAL_REASON_START = "too many outbound WebSocket connections";

  /**
   * Whether this close is the server's own refusal. A remote's
   * own 4013 reaches the node as 4000 ("the remote closed with 4013: ..."), so the code means this
   * server; the engine's reason is still checked too, as a second guard.
   */
  static boolean refusedByThisServer(int code, String reason) {
    return code == WebSocketHandler.REFUSED_BY_SERVER
        && reason != null
        && reason.stripLeading().startsWith(REFUSAL_REASON_START);
  }

  /** Said when Reconnect is off, so nobody wonders why the node tries again. */
  private static String offNote(TriggerHost<Config> host) {
    return Boolean.FALSE.equals(host.config().reconnect())
        ? " even though Reconnect is off: that applies to the remote end closing, not to this"
            + " server refusing"
        : "";
  }

  private void raiseAlarm(TriggerHost<Config> host, String reason, long wait) {
    alarmUp = true;
    int times = refusalsInRow;
    String lead =
        "Refused by this server"
            + (times > 1 ? " " + times + " times in a row" : "")
            + ": outbound WebSocket connections use too much of its memory. Trying again in "
            + wait
            + " s"
            + (Boolean.FALSE.equals(host.config().reconnect()) ? " even if Reconnect is off" : "")
            + ". Reason: ";
    // The lead already says what the engine's reason starts with. The engine may add "; N frames
    // accepted but not sent (X KiB)": the alarm leaves it out (the warn line has it),
    // and keeps the end of the rest, which names the setting, if that does not all fit.
    String shown =
        (reason.startsWith(REFUSAL_REASON_START)
                ? reason
                    .substring(REFUSAL_REASON_START.length())
                    .replaceFirst("^ for this server's memory:?\\s*", "")
                : reason)
            .replaceFirst(FRAMES_SUFFIX, "")
            .strip();
    int room = Math.max(1, ALARM_MAX - lead.length());
    String r = shown.length() > room ? "\u2026" + lastWords(shown, room - 1) : shown;
    try {
      host.alarm(lead + r);
    } catch (TriggerDisabled e) {
      // A stale host refuses alarms; the node was replaced.
    }
  }

  /**
   * The end of a text in at most {@code max} characters, starting at a word. A last word longer
   * than that is cut.
   */
  private static String lastWords(String text, int max) {
    int from = text.length() - max;
    if (text.charAt(from - 1) != ' ') {
      int space = text.indexOf(' ', from);
      if (space >= 0) {
        from = space + 1;
      }
    }
    return text.substring(from);
  }

  /** Whether this node's not-connected alarm is up (it stands until a connection stays open). */
  private volatile boolean alarmUp;

  private void raiseNotConnected(TriggerHost<Config> host, String why, long wait) {
    java.time.Instant since = notConnectedSince == null ? host.now() : notConnectedSince;
    String text =
        "Not connected since "
            + java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss")
                .withZone(java.time.ZoneOffset.UTC)
                .format(since)
            + " UTC: "
            + withoutAddresses(why)
            + ". Trying again in "
            + wait
            + " s (attempt "
            + (attempt + 1)
            + ")";
    alarmUp = true;
    try {
      host.alarm(text.length() > ALARM_MAX ? text.substring(0, ALARM_MAX - 1) + "\u2026" : text);
    } catch (TriggerDisabled e) {
      // A stale host refuses alarms; the node was replaced.
    }
  }

  private static void clearAlarm(TriggerHost<Config> host) {
    try {
      host.clearAlarm();
    } catch (TriggerDisabled e) {
      // A stale host refuses alarms; the node was replaced.
    }
  }

  private WebSocketHandler handler(TriggerHost<Config> host, boolean outgoing) {
    return new WebSocketHandler() {
      /** Whether this connection opened: one that never did was closed by the engine's connect. */
      private volatile boolean opened;

      @Override
      public void opened(WebSocketConnection connection) {
        opened = true;
        if (outgoing) {
          // Not at the open: a connection this server refuses may open first and be closed with
          // 4013 just after. Only one that stays open a while ends the wait's growth and the
          // refusal's alarm.
          ScheduledThreadPoolExecutor t = timer;
          if (t != null) {
            try {
              ScheduledFuture<?> f =
                  t.schedule(
                      () -> {
                        if (!stopped) {
                          attempt = 0;
                          refusalsInRow = 0;
                          failuresInRow = 0;
                          refusedInRun = false;
                          notConnectedSince = null;
                          alarmUp = false;
                          if (!busyUp) {
                            clearAlarm(host);
                          }
                        }
                      },
                      STABLE_SECONDS * waitUnitMillis,
                      TimeUnit.MILLISECONDS);
              ScheduledFuture<?> old = stable;
              stable = f;
              if (old != null) old.cancel(false);
              if (stopped) f.cancel(false);
            } catch (java.util.concurrent.RejectedExecutionException e) {
              // stopped just now
            }
          }
        } else {
          attempt = 0;
        }
        if (Boolean.TRUE.equals(host.config().connectEvents())) {
          ObjectNode p = JSON.createObjectNode();
          p.put("event", "connected");
          p.put("connectionId", connection.id());
          p.put("path", connection.path());
          ObjectNode query = p.putObject("query");
          connection.query().forEach(query::put);
          ObjectNode headers = p.putObject("headers");
          connection.headers().forEach((k, v) -> headers.put(k, String.join(", ", v)));
          emit(host, "connected", host.newMessage(p), null);
        }
      }

      @Override
      public void text(WebSocketConnection connection, String text) {
        WebSocketConnection client = outgoing ? null : connection;
        String as = host.config().textAs();
        Message m;
        // a message read as JSON becomes a value many times its size: counted as working memory
        // while it is read (Json.treeEstimate), without waiting (the frames that follow it on the
        // connection are not read until it is handled); with no room it is refused as a busy flow
        // refuses it. Counted from the very text the parse reads (stripped once, here), so no
        // text can be counted as small and still be read into a large value
        String read = readText(text, as);
        try (MemoryLease tree =
            readsAsJson(read, as)
                ? Json.reserveToEmit(host, read, false, TREE_HINT)
                : null) {
          ObjectNode p = envelope(connection);
          p.set("payload", parse(host, text, read, as));
          m = host.newMessage(p);
        } catch (Json.TooDeepException e) {
          host.log().warn("A WebSocket message was dropped: it is " + Json.TOO_DEEP_TEXT);
          return;
        } catch (Overloaded e) {
          if (client != null && Refusal.neverFor(e, read)) {
            busy.noteNever(host.log(), e);
            client.close(TOO_BIG, Refusal.CLOSE_REASON);
          } else {
            turnedAway(host, "out", client, e);
          }
          return;
        }
        emit(host, "out", m, client);
      }

      @Override
      public void binary(WebSocketConnection connection, byte[] data) {
        ObjectNode p = envelope(connection);
        p.put("size", data.length);
        Message m = host.newMessage(p).withAttachment("payload", "application/octet-stream", data);
        emit(host, "out", m, outgoing ? null : connection);
      }

      @Override
      public void closed(WebSocketConnection connection, int code, String reason) {
        if (outgoing) {
          ScheduledFuture<?> st = stable;
          stable = null;
          if (st != null) st.cancel(false); // it did not stay open long enough
        }
        if (Boolean.TRUE.equals(host.config().disconnectEvents())) {
          ObjectNode p = JSON.createObjectNode();
          p.put("event", "disconnected");
          p.put("connectionId", connection.id());
          p.put("path", connection.path());
          p.put("code", code);
          p.put("reason", reason == null ? "" : reason);
          emit(host, "disconnected", host.newMessage(p), null);
        }
        if (outgoing && refusedByThisServer(code, reason)) {
          refused(host, reason);
        } else if (outgoing) {
          // not ended here: one alarm stands while the node is not connected
          // the engine's own words for a connect that failed are said as they are (an untrusted
          // certificate, the outbound proxy: 1006 before it opened)
          boolean couldNot =
              reason != null
                  && (reason.startsWith("could not connect")
                      || (!opened && code == 1006 && !reason.isBlank()));
          lost(
              host,
              couldNot
                  ? reason
                  : "closed with "
                      + code
                      + (reason == null || reason.isEmpty() ? "" : " " + reason));
        }
      }
    };
  }

  private static ObjectNode envelope(WebSocketConnection connection) {
    ObjectNode p = JSON.createObjectNode();
    p.put("connectionId", connection.id());
    p.put("path", connection.path());
    return p;
  }

  /** What a client is told when a connection is closed because the flow is busy (1013). */
  static final String BUSY_CLOSE_REASON = "the flow is busy: try again shortly";

  static final int TRY_AGAIN_LATER = 1013;

  /** Message too big (RFC 6455, 7.4.1): for a message that can never fit this server. */
  static final int TOO_BIG = 1009;

  /**
   * Closes a client's connection because the flow is busy: 1013 with {@link #BUSY_CLOSE_REASON}
   * (Node API since 0.3). The reason is seen by the client: no node name, nothing of the engine's.
   */
  private static void closeBusy(WebSocketConnection connection) {
    connection.close(TRY_AGAIN_LATER, BUSY_CLOSE_REASON);
  }

  /**
   * Emits, and when the flow refuses: the frame is dropped, the full reason goes to the node
   * log (once in ten seconds at most), and the sender is told, never with a node name. {@code
   * client} is the listen-mode client whose frame it is; null for events, and in connect mode,
   * where the remote is the sender and the node's alarm says so.
   */
  private void emit(
      TriggerHost<Config> host, String output, Message m, WebSocketConnection client) {
    try {
      host.emit(output, m);
      if (busyActive) {
        recovered(host);
      }
    } catch (Overloaded e) {
      turnedAway(host, output, client, e);
    } catch (TriggerDisabled e) {
      // A disabled trigger refuses; the frame is dropped.
    }
  }

  /**
   * A message the flow or the server's working memory refused: the frame is dropped, the full
   * reason goes to the node log (once in ten seconds at most), and the sender is told as {@link
   * #emit} says.
   */
  private void turnedAway(
      TriggerHost<Config> host, String output, WebSocketConnection client, Overloaded e) {
    Refusal.note(busy, host.log(), e, 0); // the never line for a message that can never fit
    if (!"out".equals(output)) {
      return; // an event, not a client's message: nobody to tell
    }
    if (client != null) {
      if (Refusal.never(e, 0)) {
        client.close(TOO_BIG, Refusal.CLOSE_REASON); // can never be taken: not "try later"
      } else if (host.config().replies()) {
        client.send(FlowBusy.text());
      } else {
        closeBusy(client);
      }
    } else if ("connect".equals(host.config().mode())) {
      droppedFromRemote(host);
    }
  }

  /** Connect mode: one more message from the remote was refused. */
  private void droppedFromRemote(TriggerHost<Config> host) {
    String text;
    synchronized (busyLock) {
      java.time.Instant now = host.now();
      busyActive = true;
      busyDropped++;
      if (busySince == null) busySince = now;
      if (alarmUp) {
        return; // not connected: that alarm wins; this one applies only while connected
      }
      if (busyUp && java.time.Duration.between(busyAlarmAt, now).compareTo(BUSY_ALARM_EVERY) < 0) {
        return;
      }
      busyUp = true;
      busyAlarmAt = now;
      text =
          "the flow has no room: "
              + busyDropped
              + (busyDropped == 1 ? " message" : " messages")
              + " from the other end dropped since "
              + java.time.format.DateTimeFormatter.ofPattern("HH:mm")
                  .withZone(java.time.ZoneOffset.UTC)
                  .format(busySince)
              + " UTC";
    }
    try {
      host.alarm(text);
    } catch (TriggerDisabled e) {
      // A stale host refuses alarms; the node was replaced.
    }
  }

  /** A message was taken again: ends the busy alarm (never the not-connected one). */
  private void recovered(TriggerHost<Config> host) {
    if (endBusy()) {
      clearAlarm(host);
    }
  }

  /** Forgets the busy count; true if the busy alarm was up. */
  private boolean endBusy() {
    synchronized (busyLock) {
      boolean was = busyUp;
      busyActive = false;
      busyUp = false;
      busyDropped = 0;
      busySince = null;
      busyAlarmAt = null;
      return was;
    }
  }

  /** What a sender of a message refused for want of working memory can do about it. */
  static final String TREE_HINT = "A smaller message asks for less.";

  /**
   * The text {@link #parse} reads as JSON in this mode ('Text as'): the message stripped of
   * whitespace at both ends ({@link String#strip}, which takes more than JSON's own whitespace,
   * e.g. U+000B or U+3000), or the message itself in text mode. Its working memory is counted from
   * this text, never from the message as it came: the two can differ in what the scan accepts.
   */
  static String readText(String text, String mode) {
    String as = mode == null || mode.isBlank() ? "auto" : mode;
    return as.equals("text") ? text : text.strip();
  }

  /**
   * Whether {@link #parse} reads a text message as JSON in this mode ('Text as'), given the text it
   * reads ({@link #readText}).
   */
  static boolean readsAsJson(String read, String mode) {
    String as = mode == null || mode.isBlank() ? "auto" : mode;
    if (as.equals("text")) return false;
    return as.equals("json") ? !read.isEmpty() : read.startsWith("{") || read.startsWith("[");
  }

  /** The payload for a text message, read from {@code t} ({@link #readText} of {@code text}). */
  private JsonNode parse(TriggerHost<?> host, String text, String t, String mode) {
    String as = mode == null || mode.isBlank() ? "auto" : mode;
    if (as.equals("text")) {
      return JSON.getNodeFactory().stringNode(text);
    }
    if (as.equals("json")) {
      try {
        return JsonNumbers.logged(keptLog, host.log(), host::now, () -> JSON.readTree(t));
      } catch (RuntimeException e) {
        if (Json.isTooDeep(e)) {
          throw new Json.TooDeepException(e);
        }
        host.log().warn("A WebSocket message is not JSON; passed as text");
        return JSON.getNodeFactory().stringNode(text);
      }
    }
    if (t.startsWith("{") || t.startsWith("[")) {
      try {
        return JsonNumbers.logged(keptLog, host.log(), host::now, () -> JSON.readTree(t));
      } catch (RuntimeException e) {
        if (Json.isTooDeep(e)) {
          throw new Json.TooDeepException(e);
        }
        // Not JSON after all: stays text.
      }
    }
    return JSON.getNodeFactory().stringNode(text);
  }

  /** In connect mode to a wss:// URL, with the option on: the server's certificate is not checked. */
  @Override
  public boolean skipsTlsChecks(Config c, com.modcron.node.ServiceView services) {
    return "connect".equals(c.mode())
        && c.url() != null
        && c.url().strip().toLowerCase(java.util.Locale.ROOT).startsWith("wss:")
        && Boolean.TRUE.equals(c.skipTlsChecks());
  }

  /**
   * In connect mode, the WebSocket it makes out: declared so the deploy counts it; the
   * engine opens and charges it when the node connects (100 KB, 140 over wss).
   */
  @Override
  public List<com.modcron.node.ConnectionNeed> connections(
      Config c, com.modcron.node.ServiceView services) {
    if (!"connect".equals(c.mode()) || c.url() == null || c.url().isBlank()) {
      return List.of();
    }
    boolean tls = c.url().strip().toLowerCase(java.util.Locale.ROOT).startsWith("wss:");
    return List.of(com.modcron.node.ConnectionNeed.outboundWebSocket(tls));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String mode = c.mode() == null ? "listen" : c.mode();
    if (!List.of("listen", "connect").contains(mode)) {
      problems.add(Problem.error("mode", "Choose listen or connect."));
    } else if (mode.equals("listen")) {
      if (c.path() == null || c.path().isBlank()) {
        problems.add(Problem.error("path", "A path is required."));
      } else if (ListenPaths.key(c.path()).endsWith(ListenPaths.WILDCARD)) {
        problems.add(
            Problem.error(
                "path",
                "A WebSocket path has no wildcard: /* is for HTTP In and HTTP Stream In. Give the"
                    + " exact path."));
      }
    } else {
      if (c.url() == null || !c.url().strip().matches("(?i)wss?://.+")) {
        problems.add(Problem.error("url", "The URL must start with ws:// or wss://."));
      }
    }
    if (c.textAs() != null && !List.of("auto", "text", "json").contains(c.textAs())) {
      problems.add(Problem.error("textAs", "Choose auto, text or json."));
    }
    if (c.whenBusy() != null && !List.of("close", "reply").contains(c.whenBusy())) {
      problems.add(Problem.error("whenBusy", "Choose close or reply."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return "connect".equals(c.mode()) ? com.modcron.node.Facts.of(com.modcron.node.Fact.callsOut()) : com.modcron.node.Facts.none();
  }
}
