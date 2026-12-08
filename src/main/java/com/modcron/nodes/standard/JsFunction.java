// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.DraftView;
import com.modcron.node.ErrorRecord;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Hop;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.PayloadNotKept;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "js-function",
    outputsNote =
        "One output per entry in Output names, in that order; 'out' when the list is empty. The"
            + " script picks the output by returning [outputName, message] pairs.",
    name = "JS Function",
    shortName = "JS f()",
    category = "logic",
    icon = "brand-javascript",
    outputs = {"out"},
    description =
        "Runs your JavaScript on each message, in a sandbox with no access to Java, files or the"
            + " network, and a time limit. In a JS Function, local-time methods of Date follow the"
            + " server's time zone setting (modcron.time-zone), and so does Intl. The code is the body of a function with three arguments:"
            + " 'message' (payload, tags, priority, id, traceId, parentId, error (the error record,"
            + " read-only, null unless the message left a node by its error output), and the"
            + " methods valueAt(path), previous(n), previousByType(typeId) and previousByName(name)"
            + " for earlier hops), 'context' (context.node and context.flow, each with get, set,"
            + " delete, keys and update) and 'log' (debug, info, warn, error). Every console method"
            + " and print write to the node log at info, console.debug at debug, console.warn at"
            + " warn, console.error, console.assert and printErr at error (arguments joined by"
            + " spaces, objects as JSON); nothing a script writes reaches the server's own output."
            + " Per message a script writes at most 1,000 lines or 256 KB to the log, its own log"
            + " included; one line then says how many more were left out. Return the message"
            + " (change message.payload, message.tags or message.priority first), or an array of"
            + " [outputName, message] pairs to send to several outputs, or null to send nothing. A"
            + " script that throws, runs past the time limit, or returns something else leaves by"
            + " the error output with the reason. Numbers the script does not change are passed on"
            + " exactly; numbers it computes with are JavaScript doubles (whole numbers above 2^53"
            + " lose precision: carry big ids as text). A script has no memory limit: one that"
            + " keeps growing can use all the server's memory, and the server then exits, stopping"
            + " every flow. It starts again only if something restarts it (systemd, Docker)."
            + " Messages waiting in inboxes are lost. A script that builds very large values can"
            + " run a small server out of memory; more workers make that easier. The message"
            + " handed to the script, the message"
            + " it returns and each context value it writes may be at most 16 million characters of"
            + " JSON; more goes to the error output, and a value near the cap takes up to about 4"
            + " times its size in memory. The script may change context, so this node is not safe"
            + " to simulate. If the node's context is full, a context.set or context.update that"
            + " would make it larger throws an ordinary JavaScript Error named ContextFull (its"
            + " message says what is full and what to do), which the script can catch with"
            + " try/catch; the value before stays. A delete, or a value no larger than the one it"
            + " replaces, is never refused. A script that does not catch it fails, and its message"
            + " goes to the error output with those words. With the server setting"
            + " modcron.message.history-payload-bytes an older hop may have lost its payload:"
            + " previous(n), previousByType and previousByName still give its nodeName, output, at"
            + " and the rest, with payloadNotKept ({reason, bytes}) and no payload, and reading its"
            + " .payload throws an Error named PayloadNotKept (as does valueAt of a history path to"
            + " it); check payloadNotKept first where an old payload is optional. A hop that does"
            + " not exist gives null."
            + " With several workers, scripts updating node context must use the atomic update.")
public class JsFunction implements ProcessNode<JsFunction.Config> {

  public record Config(
      @Field(
              label = "Code",
              kind = FieldKind.CODE,
              language = "javascript",
              required = true,
              defaultValue = "\"return message;\"",
              help =
                  "The body of a function (message, context, log). Return the message, an array of"
                      + " [output, message] pairs, or null. A script is limited in time but not in"
                      + " memory: a runaway script can stop the server.")
          String code,
      @Field(
              label = "Output names",
              kind = FieldKind.LIST,
              help = "The outputs of this node. The default is a single output named out.")
          List<String> outputNames,
      @Field(
              label = "Time limit (milliseconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "1000",
              help = "A script still running after this long is stopped and the message errors.")
          Integer timeoutMillis) {}

  private static final JsonMapper JSON = Json.MAPPER;

  /**
   * The script engine and its watchdog. Shared by the running nodes and gone when the last one
   * stops, so a replaced plugin's class loader is not kept alive.
   */
  private record Scripting(Engine engine, ScheduledThreadPoolExecutor watchdog) {
    static Scripting create() {
      // Cancelled tasks leave the queue at once (setRemoveOnCancelPolicy), so none piles up.
      ScheduledThreadPoolExecutor watchdog =
          new ScheduledThreadPoolExecutor(
              1,
              r -> {
                Thread t = new Thread(r, "modcron-js-watchdog");
                t.setDaemon(true);
                return t;
              });
      watchdog.setRemoveOnCancelPolicy(true);
      withoutShutdownHook();
      // Nothing the engine or a script writes may reach the server's own stdout or stderr
      //: the engine's output, error output and log go nowhere. A script writes
      // only through its node's log (see the prelude).
      Engine engine =
          Engine.newBuilder("js")
              .option("engine.WarnInterpreterOnly", "false")
              .allowExperimentalOptions(false)
              .out(OutputStream.nullOutputStream())
              .err(OutputStream.nullOutputStream())
              .logHandler(OutputStream.nullOutputStream())
              .build();
      return new Scripting(engine, watchdog);
    }

    /**
     * The polyglot library adds a JVM shutdown hook, once per class loader, and keeps no handle to
     * remove it; a shutdown hook is a root of the JVM, so the plugin's class loader could never be
     * freed after a replacement. The hook only closes engines that are still
     * open when the JVM exits, which does nothing useful, so its "already added" flag is set and it
     * is never added. Written against polyglot 25.0; if the field is not there, the library has
     * changed and nothing happens.
     */
    private static void withoutShutdownHook() {
      try {
        var field = Engine.class.getDeclaredField("shutdownHookInitialized");
        field.setAccessible(true);
        field.setBoolean(null, true);
      } catch (ReflectiveOperationException | RuntimeException e) {
        // Not this library version: the loader stays reachable after a replacement, nothing else.
      }
    }

    void close() {
      watchdog.shutdownNow();
      engine.close();
    }
  }

  /**
   * The most JSON text that crosses between Java and a script, in each direction and for each
   * context value: 16 million characters. It matches the largest WebSocket message the server takes
   * (16 MB), so nothing the engine can deliver is refused, while a script holds the text, its
   * parsed copy and its output at the same time, a few times the cap in the heap. It bounds what
   * crosses the boundary; it cannot bound what a script allocates inside (that needs GraalVM's paid
   * memory limit).
   */
  static final int MAX_JSON_CHARS = 16_000_000;

  /**
   * Bounds what a script hands to the log, to protect the heap only: 1 MB of characters, far above
   * the engine's line length (default 65,536). The engine blanks secret values first and then cuts
   * each line, so the cut that shows is the engine's; a secret split by this bound would lie far
   * beyond anything the engine keeps. Nothing is blanked here.
   */
  static final int MAX_LOG_INPUT_CHARS = 1_048_576;

  static String boundLogInput(String text) {
    return text.length() <= MAX_LOG_INPUT_CHARS ? text : text.substring(0, MAX_LOG_INPUT_CHARS);
  }

  /** The most lines a script may write to the node log while it handles one message. */
  static final int MAX_OUTPUT_LINES = 1_000;

  /** The most characters a script may write to the node log while it handles one message. */
  static final int MAX_OUTPUT_CHARS = 262_144;

  /**
   * The one line written after a script went past its budget, at warn: how many lines were left
   * out, and why.
   */
  static String outputCut(long leftOut) {
    return "…"
        + leftOut
        + (leftOut == 1 ? " more line" : " more lines")
        + " left out: a script writes at most "
        + String.format(java.util.Locale.ROOT, "%,d", MAX_OUTPUT_LINES)
        + " lines or 256 KB to the log for each message";
  }

  /**
   * Everything a script writes while it handles one message: its own {@code log}, every {@code
   * console} method, {@code print} and {@code printErr}, and its context's output and error
   * streams, line by line. All of it goes to the node's own log (never the server's stdout or
   * stderr), within one budget: a line is written while the lines before it stay under
   * {@link #MAX_OUTPUT_LINES} and {@link #MAX_OUTPUT_CHARS}; every line beyond is dropped and
   * counted, and {@link #close} writes one {@link #outputCut} line with the count. A line is passed
   * whole (up to {@link #MAX_LOG_INPUT_CHARS}): the engine blanks secrets and then cuts it to the
   * node log's line length, so no cut here can split a secret. Thread-safe, as the watchdog may
   * close the context while it writes.
   */
  static final class ScriptOutput {
    private final com.modcron.node.Logger log;
    private int lines;
    private long chars;
    private long leftOut;
    private boolean closed;
    private final java.util.List<LineStream> streams = new java.util.ArrayList<>();

    ScriptOutput(com.modcron.node.Logger log) {
      this.log = log;
    }

    /** Writes one line at the level (debug, info, warn, error), if the budget allows. */
    synchronized void line(String level, String text) {
      if (closed) {
        return;
      }
      if (full()) {
        leftOut++;
        return;
      }
      String bounded = boundLogInput(text == null ? "null" : text);
      lines++;
      chars += bounded.length();
      switch (level) {
        case "debug" -> log.debug(bounded);
        case "warn" -> log.warn(bounded);
        case "error" -> log.error(bounded, null);
        default -> log.info(bounded);
      }
    }

    /** Counts a line that was not even read, as the budget was spent. */
    synchronized void leftOut() {
      if (!closed) {
        leftOut++;
      }
    }

    /** Whether the budget is spent (or the call is over): further lines are only counted. */
    synchronized boolean full() {
      return closed || lines >= MAX_OUTPUT_LINES || chars >= MAX_OUTPUT_CHARS;
    }

    /** A stream whose lines go to the node log at the level. */
    synchronized OutputStream stream(String level) {
      LineStream s = new LineStream(this, level);
      streams.add(s);
      return s;
    }

    /**
     * Ends the handler call: writes what the streams hold without a final newline, then the one
     * {@link #outputCut} line if anything was left out. Nothing is written after this.
     */
    void close() {
      List<LineStream> all;
      synchronized (this) {
        all = List.copyOf(streams);
      }
      all.forEach(LineStream::flushLine);
      synchronized (this) {
        if (closed) {
          return;
        }
        closed = true;
        if (leftOut > 0) {
          log.warn(outputCut(leftOut));
        }
      }
    }
  }

  /**
   * Collects bytes into lines (UTF-8, split at a newline, a trailing CR dropped) for {@link
   * ScriptOutput}. A line longer than {@link #MAX_LOG_INPUT_CHARS} bytes is written in parts of
   * that size, so the buffer stays bounded. Once the budget is spent, bytes are not kept; each line
   * is only counted as left out.
   */
  static final class LineStream extends OutputStream {
    private final ScriptOutput output;
    private final String level;
    private final java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();

    /** Bytes of a line were seen but not kept, as the budget was spent. */
    private boolean skipping;

    LineStream(ScriptOutput output, String level) {
      this.output = output;
      this.level = level;
    }

    @Override
    public void write(int b) {
      write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public synchronized void write(byte[] b, int off, int len) {
      java.util.Objects.checkFromIndexSize(off, len, b.length);
      int end = off + len;
      int i = off;
      while (i < end) {
        int newline = i;
        while (newline < end && b[newline] != '\n') {
          newline++;
        }
        if (output.full()) {
          buffer.reset();
          skipping |= newline > i;
          i = newline;
        } else {
          int take = Math.min(newline - i, MAX_LOG_INPUT_CHARS - buffer.size());
          buffer.write(b, i, take);
          i += take;
          if (buffer.size() >= MAX_LOG_INPUT_CHARS) {
            flushLine();
            continue;
          }
        }
        if (i < end) {
          flushLine(); // b[i] is the newline
          i++;
        }
      }
    }

    synchronized void flushLine() {
      if (skipping) {
        skipping = false;
        buffer.reset();
        output.leftOut();
        return;
      }
      if (buffer.size() == 0) {
        return;
      }
      String text = buffer.toString(java.nio.charset.StandardCharsets.UTF_8);
      buffer.reset();
      if (text.endsWith("\r")) {
        text = text.substring(0, text.length() - 1);
      }
      output.line(level, text);
    }
  }

  /** Raised inside a call from the script; the node turns it into an error with this message. */
  private static final class TooLarge extends RuntimeException {
    TooLarge(String message) {
      super(message, null, false, false);
    }
  }

  private static String capped(String text, String what) {
    if (text != null && text.length() > MAX_JSON_CHARS) {
      throw new TooLarge(
          what
              + " is "
              + text.length() / 1_000_000
              + " million characters of JSON; a script takes at most "
              + MAX_JSON_CHARS / 1_000_000
              + " million");
    }
    return text;
  }

  /**
   * The longest a draft check of the code may take before it is given up, in milliseconds. A check
   * that runs out of time is a warning, not an error (see {@link #validate}). Not a setting; a
   * test shortens it.
   */
  static volatile long checkLimitMillis = 2_000;

  /**
   * How long a check or a message waits for the warm-up that is running, at most. The warm-up ends
   * by itself within {@link #WARM_UP_LIMIT_MILLIS}; this only keeps a stuck one from holding
   * anything up.
   */
  private static final long WARM_UP_WAIT_MILLIS = 25_000;

  private static final long WARM_UP_LIMIT_MILLIS = 20_000;

  /** How long a draft check waits for the warm-up at most (the draft lock is held meanwhile). */
  private static final long CHECK_WARM_UP_WAIT_MILLIS = 5_000;

  /** Counted down when the warm-up that the plugin's load started has ended, well or not. */
  private static final java.util.concurrent.CountDownLatch WARMED =
      new java.util.concurrent.CountDownLatch(1);

  static {
    // The engine builds one node of each type when the plugin loads, which runs this. The first
    // script of a server start pays for the script engine warming up (over a second on an idle
    // core, much more on a busy one); that is paid here, in the background, so no deploy and no
    // message does. Starting never waits for it.
    startWarmUp();
  }

  private static void startWarmUp() {
    try {
      Thread.ofPlatform().daemon().name("modcron-js-warmup").start(JsFunction::warmUp);
    } catch (RuntimeException | OutOfMemoryError e) {
      WARMED.countDown(); // no thread: nothing to wait for
    }
  }

  /**
   * Parses and runs a tiny script the way a draft check and a message do, then lets the engine go.
   * Errors are ignored: the warm-up is only a head start, and what it would have reported shows
   * again where the script really runs.
   */
  private static void warmUp() {
    Scripting scripting = null;
    try {
      scripting = SCRIPTING.acquire();
      org.graalvm.polyglot.Context js =
          newContext(
              scripting.engine(),
              OutputStream.nullOutputStream(),
              OutputStream.nullOutputStream(),
              java.time.ZoneOffset.UTC);
      ScheduledFuture<?> cut =
          scripting
              .watchdog()
              .schedule(() -> js.close(true), WARM_UP_LIMIT_MILLIS, TimeUnit.MILLISECONDS);
      try {
        js.getBindings("js")
            .getMember("Function")
            .newInstance("message", "context", "log", "return message;");
        ProxyExecutable none = args -> null;
        js.eval(prelude())
            .execute(
                "return message;",
                "{\"id\":\"w\",\"payload\":null,\"tags\":[],\"priority\":0,"
                    + "\"error\":null}",
                none,
                none,
                none,
                "r:");
      } finally {
        cut.cancel(false);
        try {
          js.close(true);
        } catch (RuntimeException ignored) {
          // Already closed by the watchdog.
        }
      }
    } catch (RuntimeException | LinkageError ignored) {
      // Only a head start.
    } finally {
      if (scripting != null) {
        SCRIPTING.release(false);
      }
      WARMED.countDown();
    }
  }

  /**
   * Waits for the warm-up if it is still running, so that the time limit of a draft check only
   * counts the script's own time and not the engine's warming up. It would have been paid either
   * way; this makes it no one's limit. The wait is short: a draft check holds the draft lock, which
   * every draft write and deploy waits for. Past it the check runs anyway, and a check that is
   * still too slow is only a warning.
   */
  private static void awaitWarmUp() {
    try {
      WARMED.await(CHECK_WARM_UP_WAIT_MILLIS, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * The same for a message, but the wait is the host's own ({@code sleep}), which the engine's time
   * limit for a message does not count, and which it can end (a stop or a reset ends it with
   * {@link com.modcron.node.WaitCancelled}). A host that cannot wait (or returns at once) is waited
   * for here instead.
   */
  private static void awaitWarmUp(NodeHost<Config> host) {
    long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WARM_UP_WAIT_MILLIS);
    boolean hostWaits = true;
    while (WARMED.getCount() > 0 && System.nanoTime() < end) {
      long began = System.nanoTime();
      if (hostWaits) {
        try {
          host.sleep(java.time.Duration.ofMillis(100));
        } catch (UnsupportedOperationException | IllegalStateException e) {
          hostWaits = false;
        }
        if (System.nanoTime() - began < TimeUnit.MILLISECONDS.toNanos(50)) {
          hostWaits = false; // it returned at once: it does not really wait
        }
      }
      if (!hostWaits) {
        try {
          WARMED.await(100, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  /**
   * Building an engine takes about 17 ms and every draft check of a script builds one when no JS
   * Function runs, so an engine nobody uses is kept for 30 seconds before it is closed. The wait
   * ends with the linger, so a replaced plugin is freed within 30 seconds of its last node.
   */
  private static final Shared<Scripting> SCRIPTING =
      new Shared<>(Scripting::create, Scripting::close, 30_000);

  /** Closes the engine now if no node uses it: the linger is a grace period (for tests). */
  static void closeIdleEngine() {
    SCRIPTING.closeIdle();
  }

  private final Shared.Hold<Scripting> hold = new Shared.Hold<>(SCRIPTING);

  /**
   * True once this node was stopped: a handler still running then gives the engine back for good,
   * with no linger, or a replaced plugin would stay loaded for the linger.
   */
  private volatile boolean stopped;

  /** How many watchdog tasks are queued now, 0 when no node is running (for tests). */
  static int watchdogQueued() {
    Scripting rt = SCRIPTING.current();
    return rt == null ? 0 : rt.watchdog().getQueue().size();
  }

  @Override
  public void start(NodeHost<Config> host) {
    stopped = false;
    hold.take();
  }

  @Override
  public void stop(NodeHost<Config> host) {
    stopped = true;
    hold.drop();
  }

  private static final String PRELUDE =
      """
      (function(__code, __msg, __hop, __ctx, __log, __refusal){
        var message = JSON.parse(__msg);
        var parse = function(s){ return s === null || s === undefined ? null : JSON.parse(s); };
        if (message.error !== null && message.error !== undefined) { Object.freeze(message.error); }
        var __fail = function(name, text){ var e = new Error(text); e.name = name; return e; };
        var __lookup = function(kind, arg){
          var r = __hop(kind, arg);
          if (typeof r === 'string' && r.indexOf(__refusal) === 0) {
            var rest = r.substring(__refusal.length);
            var i = rest.indexOf(':');
            throw __fail(rest.substring(0, i), rest.substring(i + 1));
          }
          return r;
        };
        var __hopOf = function(r){
          var h = parse(r);
          if (h !== null && typeof h === 'object' && h.payloadNotKept) {
            var words = h[__refusal];
            delete h[__refusal];
            Object.defineProperty(h, 'payload', { enumerable: false, configurable: true,
              get: function(){ throw __fail('PayloadNotKept', words); } });
          }
          return h;
        };
        message.valueAt = function(p){ return parse(__lookup('valueAt', p)); };
        message.previous = function(n){ return __hopOf(__lookup('previous', String(n))); };
        message.previousByType = function(t){ return __hopOf(__lookup('previousByType', t)); };
        message.previousByName = function(n){ return __hopOf(__lookup('previousByName', n)); };
        var __raw = __ctx;
        __ctx = function(){
          var r = __raw.apply(null, arguments);
          if (typeof r === 'string' && r.indexOf(__refusal) === 0) {
            var e = new Error(r.substring(__refusal.length)); e.name = 'ContextFull'; throw e;
          }
          return r;
        };
        var level = function(l){ return {
          get: function(k){ return parse(__ctx('get', l, k)); },
          set: function(k, v){ __ctx('set', l, k, JSON.stringify(v === undefined ? null : v)); },
          delete: function(k){ __ctx('delete', l, k); },
          keys: function(){ return JSON.parse(__ctx('keys', l)); },
          update: function(k, f){ return parse(__ctx('update', l, k, function(s){
            var r = f(parse(s)); return JSON.stringify(r === undefined ? null : r); })); }
        }; };
        var context = { node: level('node'), flow: level('flow') };
        var log = { debug: function(m){ __log('debug', String(m)); }, info: function(m){ __log('info', String(m)); },
                    warn: function(m){ __log('warn', String(m)); }, error: function(m){ __log('error', String(m)); } };
        var show = function(v){
          if (typeof v === 'string') { return v; }
          if (v !== null && typeof v === 'object' && !(v instanceof Error)) {
            try { var j = JSON.stringify(v); if (j !== undefined) { return j; } } catch (e) {}
          }
          return String(v);
        };
        var join = function(args, from){
          var parts = [];
          for (var i = from; i < args.length; i++) { parts.push(show(args[i])); }
          return parts.join(' ');
        };
        var line = function(level){ return function(){ __log(level, join(arguments, 0)); }; };
        var counts = {}, timers = {};
        var label = function(l){ return l === undefined ? 'default' : String(l); };
        var quiet = function(){};
        var con = { log: line('info'), info: line('info'), debug: line('debug'),
          trace: function(){ __log('info', 'Trace: ' + join(arguments, 0)); },
          dir: line('info'), dirxml: line('info'), table: line('info'),
          warn: line('warn'), error: line('error'),
          assert: function(ok){ if (!ok) { var m = join(arguments, 1);
            __log('error', 'Assertion failed' + (m ? ': ' + m : '')); } },
          count: function(l){ l = label(l); counts[l] = (counts[l] || 0) + 1;
            __log('info', l + ': ' + counts[l]); },
          countReset: function(l){ delete counts[label(l)]; },
          time: function(l){ timers[label(l)] = Date.now(); },
          timeLog: function(l){ l = label(l); if (l in timers) {
            var m = join(arguments, 1);
            __log('info', l + ': ' + (Date.now() - timers[l]) + ' ms' + (m ? ' ' + m : '')); } },
          timeEnd: function(l){ l = label(l); if (l in timers) {
            __log('info', l + ': ' + (Date.now() - timers[l]) + ' ms'); delete timers[l]; } },
          group: line('info'), groupCollapsed: line('info'), groupEnd: quiet,
          clear: quiet, timeStamp: quiet, profile: quiet, profileEnd: quiet };
        // Any other console method writes to the log at info too, so none is missing or escapes.
        globalThis.console = new Proxy(con, { get: function(t, k){
          return k in t ? t[k] : (typeof k === 'string' ? line('info') : undefined); } });
        globalThis.print = line('info');
        globalThis.printErr = line('error');
        var result = new Function('message', 'context', 'log', __code)(message, context, log);
        return result === undefined || result === null ? null : JSON.stringify(result);
      })
      """;

  private static volatile Source preludeSource;

  private static Source prelude() {
    Source s = preludeSource;
    if (s == null) {
      s = Source.newBuilder("js", PRELUDE, "modcron-prelude.js").buildLiteral();
      preludeSource = s;
    }
    return s;
  }

  private static org.graalvm.polyglot.Context newContext(
      Engine engine, OutputStream out, OutputStream err, java.time.ZoneId zone) {
    return org.graalvm.polyglot.Context.newBuilder("js")
        .engine(engine)
        // a script's local Date and Intl follow the server's time zone, not the JVM's
        .timeZone(zone)
        .allowHostAccess(HostAccess.NONE)
        .allowHostClassLookup(c -> false)
        .allowIO(false)
        .allowCreateThread(false)
        .allowNativeAccess(false)
        .allowCreateProcess(false)
        .allowEnvironmentAccess(org.graalvm.polyglot.EnvironmentAccess.NONE)
        // The shell built-ins are off; console, print and printErr are the prelude's, which write
        // to the node's log. Whatever else reaches the context's streams goes to the node's log
        // too (out at info, err at warn), never to the server's stdout or stderr.
        .option("js.console", "false")
        .option("js.print", "false")
        .option("js.load", "false")
        .out(out)
        .err(err)
        .build();
  }

  @Override
  public List<String> outputs(Config config) {
    if (config.outputNames() == null) {
      return List.of("out");
    }
    List<String> names =
        config.outputNames().stream()
            .filter(n -> n != null && !n.isBlank())
            .map(String::strip)
            .distinct()
            .toList();
    return names.isEmpty() ? List.of("out") : names;
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    awaitWarmUp(host);
    Scripting scripting = SCRIPTING.acquire();
    try {
      return run(in, host, scripting);
    } finally {
      SCRIPTING.release(!stopped);
    }
  }

  private Outputs run(Message in, NodeHost<Config> host, Scripting scripting) throws NodeError {
    Config config = host.config();
    String code = config.code() == null ? "return message;" : config.code();
    long limit = config.timeoutMillis() == null ? 1000 : Math.max(1, config.timeoutMillis());
    List<String> outputNames = outputs(config);

    ObjectNode view = JSON.createObjectNode();
    view.put("id", in.id());
    view.put("parentId", in.parentId());
    view.put("traceId", in.traceId());
    view.set("payload", in.payload() == null ? JSON.nullNode() : in.payload());
    ArrayNode tags = view.putArray("tags");
    in.tags().forEach(tags::add);
    view.put("priority", in.priority());
    ErrorRecord error = in.error();
    if (error == null) {
      view.putNull("error");
    } else {
      ObjectNode e = view.putObject("error");
      e.put("nodeId", error.nodeId());
      e.put("nodeName", error.nodeName());
      e.put("what", error.what());
      e.put("crash", error.crash());
      e.put("at", error.at() == null ? null : error.at().toString());
    }

    // A different random mark for every message, which the script never sees: stored data
    // cannot be mistaken for a refusal.
    String refusal = java.util.UUID.randomUUID() + ":";
    ProxyExecutable hop = args -> hopLookup(in, args[0].asString(), args[1].asString(), refusal);
    ProxyExecutable ctx = args -> contextCall(host, args, refusal);
    ScriptOutput output = new ScriptOutput(host.log());
    ProxyExecutable log =
        args -> {
          output.line(args[0].asString(), args[1].asString());
          return null;
        };

    String json;
    org.graalvm.polyglot.Context js =
        newContext(scripting.engine(), output.stream("info"), output.stream("warn"), host.timeZone());
    ScheduledFuture<?> cut =
        scripting.watchdog().schedule(() -> js.close(true), limit, TimeUnit.MILLISECONDS);
    try {
      Value run = js.eval(prelude());
      Value result =
          run.execute(code, capped(view.toString(), "The message"), hop, ctx, log, refusal);
      json = result.isNull() ? null : capped(result.asString(), "The returned message");
    } catch (TooLarge e) {
      throw new NodeError(e.getMessage(), e);
    } catch (PolyglotException e) {
      if (e.isHostException() && e.asHostException() instanceof TooLarge big) {
        throw new NodeError(big.getMessage(), big);
      }
      if (e.isCancelled() || (e.isInterrupted())) {
        throw new NodeError("The script ran longer than the time limit of " + limit + " ms");
      }
      if (e.isSyntaxError()) {
        throw new NodeError("Syntax error in the script: " + e.getMessage(), e);
      }
      if (e.isGuestException()) {
        throw new NodeError("The script failed: " + e.getMessage(), e);
      }
      throw new NodeError("The script could not run: " + e.getMessage(), e);
    } catch (IllegalStateException e) {
      // The watchdog closed the context while the script was between steps.
      throw new NodeError("The script ran longer than the time limit of " + limit + " ms", e);
    } finally {
      cut.cancel(false);
      try {
        js.close(true);
      } catch (RuntimeException ignored) {
        // Already closed by the watchdog.
      }
      output.close();
    }
    if (json == null) {
      return Outputs.none();
    }
    JsonNode returned;
    try {
      returned = JSON.readTree(json);
    } catch (RuntimeException e) {
      if (Json.isTooDeep(e)) {
        throw new NodeError("The script returned JSON " + Json.TOO_DEEP_TEXT, e);
      }
      throw new NodeError("The script returned something that is not JSON", e);
    }
    return toOutputs(in, returned, outputNames, new Restorer(host.log()));
  }

  private static Outputs toOutputs(
      Message in, JsonNode returned, List<String> outputNames, Restorer restorer) throws NodeError {
    if (returned.isArray()) {
      Outputs out = Outputs.none();
      boolean first = true;
      for (JsonNode pair : returned) {
        if (pair.isNull()) {
          continue;
        }
        if (!pair.isArray() || pair.size() != 2 || !pair.get(0).isString()) {
          throw new NodeError(
              "An array result must hold [outputName, message] pairs, for example"
                  + " [[\"out\", message]]");
        }
        String name = pair.get(0).asString();
        if (!outputNames.contains(name)) {
          throw new NodeError(
              "There is no output named '" + name + "'; outputs are " + outputNames);
        }
        Message m = toMessage(in, pair.get(1), restorer);
        out = first ? Outputs.to(name, m) : out.and(name, m);
        first = false;
      }
      return out;
    }
    if (returned.isObject()) {
      String name = outputNames.getFirst();
      return Outputs.to(name, toMessage(in, returned, restorer));
    }
    throw new NodeError(
        "The script must return the message, an array of [outputName, message] pairs, or null");
  }

  private static Message toMessage(Message in, JsonNode r, Restorer restorer) throws NodeError {
    if (!r.isObject() || !(r.has("payload") || r.has("tags") || r.has("priority"))) {
      throw new NodeError("A returned message needs payload, tags or priority; return 'message'");
    }
    Message out = in;
    try {
      if (r.has("payload")) {
        out = out.withPayload(restorer.restore(r.get("payload"), in.payload()));
      }
      if (r.has("tags")) {
        Set<String> tags = new LinkedHashSet<>();
        if (!r.get("tags").isArray()) {
          throw new NodeError("message.tags must be an array of strings");
        }
        r.get("tags").forEach(t -> tags.add(t.asString()));
        out = out.withTags(tags);
      }
      if (r.has("priority")) {
        JsonNode p = r.get("priority");
        if (!p.isIntegralNumber() || p.asInt() < 0 || p.asInt() > 9) {
          throw new NodeError("message.priority must be a whole number from 0 to 9");
        }
        out = out.withPriority(p.asInt());
      }
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage(), e);
    }
    return out;
  }

  /**
   * Puts back the exact numbers the script did not change. The script sees the message as
   * JavaScript values, so every number went through a double. Walking the returned payload against
   * the offered message's payload (objects by key, arrays by index), a number whose double value
   * equals the number at the same place in the input is replaced by the input's own node, so a
   * 64-bit id or a decimal the script never touched comes out as it went in. A value the script
   * moved to another place, or computed, stays a double. Warns once per message when the script
   * changed a whole number above 2^53.
   */
  static final class Restorer {
    private static final double SAFE = 9007199254740992.0; // 2^53

    private final com.modcron.node.Logger log;
    private final java.util.ArrayList<Object> path = new java.util.ArrayList<>();
    private boolean warned;

    Restorer(com.modcron.node.Logger log) {
      this.log = log;
    }

    /** The node to use in place of out; containers are repaired in place. */
    JsonNode restore(JsonNode out, JsonNode in) {
      return in == null ? out : walk(out, in);
    }

    private JsonNode walk(JsonNode out, JsonNode in) {
      if (out.isNumber()) {
        if (!in.isNumber()) {
          return out;
        }
        if (in.doubleValue() == out.doubleValue()) {
          return in.equals(out) ? out : in;
        }
        if (!warned && in.isIntegralNumber() && Math.abs(in.doubleValue()) > SAFE) {
          warned = true;
          log.warn(
              "A whole number above 2^53 at "
                  + pathText()
                  + " was changed by the script and may have lost precision; carry such ids as"
                  + " text");
        }
        return out;
      }
      if (out instanceof ObjectNode o && in.isObject()) {
        for (var entry : o.properties()) {
          JsonNode inChild = in.get(entry.getKey());
          if (inChild != null) {
            path.add(entry.getKey());
            JsonNode r = walk(entry.getValue(), inChild);
            path.removeLast();
            if (r != entry.getValue()) {
              o.set(entry.getKey(), r);
            }
          }
        }
      } else if (out instanceof ArrayNode a && in.isArray() && !a.equals(in)) {
        walkArray(a, in);
      }
      return out;
    }

    /**
     * An element is matched to the input by what the script cannot have changed: its double
     * projection, the element with every number replaced by its double value. An output element
     * gets its numbers from the input element with the same projection, wherever that stood (so a
     * sort, reverse or filter keeps every record's own ids), but only if that projection is unique
     * in the input array and in the output array; else nothing is restored. An object or array the
     * script edited has no projection match: if the length is unchanged and the input element at
     * the same index was not taken by another element, it is matched by index.
     *
     * <p>Projections are compared by a 64-bit hash, then confirmed node by node ({@link
     * #sameProjection}); nothing is built per element. Two different projections with one hash
     * count as a repeat, so neither is restored by projection: the safe side.
     */
    private void walkArray(ArrayNode a, JsonNode in) {
      java.util.Map<Long, Integer> inputs = projections(in);
      java.util.Map<Long, Integer> outputs = projections(a);
      int[] from = new int[a.size()];
      java.util.Set<Integer> taken = new java.util.HashSet<>();
      for (int j = 0; j < a.size(); j++) {
        from[j] = -1;
        long p = projectionHash(a.get(j));
        Integer i = inputs.get(p);
        if (i != null && i >= 0 && outputs.get(p) >= 0 && sameProjection(a.get(j), in.get(i))) {
          from[j] = i;
          taken.add(i);
        }
      }
      for (int j = 0; j < a.size(); j++) {
        JsonNode child = a.get(j);
        int i = from[j];
        if (i < 0) {
          boolean container = child.isObject() || child.isArray();
          if (!container || a.size() != in.size() || taken.contains(j)) {
            continue;
          }
          i = j;
        }
        path.add(j);
        JsonNode r = walk(child, in.get(i));
        path.removeLast();
        if (r != child) {
          a.set(j, r);
        }
      }
    }

    /** Each element's projection hash and its index, or -1 if another element has the same one. */
    private static java.util.Map<Long, Integer> projections(JsonNode array) {
      java.util.Map<Long, Integer> map = new java.util.HashMap<>();
      int i = 0;
      for (JsonNode element : array) {
        map.merge(projectionHash(element), i++, (x, y) -> -1);
      }
      return map;
    }

    /**
     * A hash of the node's double projection: numbers by their double value (bit for bit, so -0.0
     * and 0.0 differ), objects by their keys
     * in order, arrays in order, anything else by its JSON value.
     */
    static long projectionHash(JsonNode n) {
      if (n.isNumber()) {
        return mix(1, Double.doubleToLongBits(n.doubleValue()));
      }
      if (n.isObject()) {
        long h = 2;
        for (var e : n.properties()) {
          h = mix(mix(h, e.getKey().hashCode()), projectionHash(e.getValue()));
        }
        return mix(h, n.size());
      }
      if (n.isArray()) {
        long h = 3;
        for (JsonNode c : n) {
          h = mix(h, projectionHash(c));
        }
        return mix(h, n.size());
      }
      if (n.isString()) {
        return mix(4, n.asString().hashCode());
      }
      return mix(5, n.hashCode());
    }

    private static long mix(long h, long v) {
      long x = (h ^ v) * 0x9E3779B97F4A7C15L;
      return x ^ (x >>> 31);
    }

    /** Whether two nodes have the same double projection (see {@link #projectionHash}). */
    static boolean sameProjection(JsonNode a, JsonNode b) {
      if (a.isNumber() || b.isNumber()) {
        return a.isNumber()
            && b.isNumber()
            && Double.doubleToLongBits(a.doubleValue()) == Double.doubleToLongBits(b.doubleValue());
      }
      if (a.isObject()) {
        if (!b.isObject() || a.size() != b.size()) {
          return false;
        }
        var ia = a.properties().iterator();
        var ib = b.properties().iterator();
        while (ia.hasNext()) {
          var ea = ia.next();
          var eb = ib.next();
          if (!ea.getKey().equals(eb.getKey()) || !sameProjection(ea.getValue(), eb.getValue())) {
            return false;
          }
        }
        return true;
      }
      if (a.isArray()) {
        if (!b.isArray() || a.size() != b.size()) {
          return false;
        }
        for (int k = 0; k < a.size(); k++) {
          if (!sameProjection(a.get(k), b.get(k))) {
            return false;
          }
        }
        return true;
      }
      return a.equals(b);
    }

    private String pathText() {
      StringBuilder b = new StringBuilder("payload");
      for (Object step : path) {
        if (step instanceof Integer i) {
          b.append('[').append(i).append(']');
        } else {
          b.append('.').append(step);
        }
      }
      return b.toString();
    }
  }

  /**
   * What a script's valueAt, previous, previousByType and previousByName get: a JSON text, or null
   * when there is no such value or hop (out of range, no such name or type). A hop whose payload
   * the history does not keep (core's modcron.message.history-payload-bytes) has no payload, says
   * payloadNotKept, and carries core's words under the random mark, for the prelude to throw when
   * the script reads .payload. Any other failure (a path that is not valid, PayloadNotKept from a
   * history[...] path) is not hidden: it comes back as the mark, the error's name and its words,
   * which the prelude throws as an ordinary JavaScript Error.
   */
  private static Object hopLookup(Message in, String kind, String arg, String refusal) {
    try {
      if (kind.equals("valueAt")) {
        return capped(stringOrNull(in.valueAt(arg)), "That value");
      }
      Hop hop =
          switch (kind) {
            case "previous" -> in.previous(hopsBack(arg));
            case "previousByType" -> in.previousByType(arg);
            case "previousByName" -> in.previousByName(arg);
            default -> throw new IllegalArgumentException("unknown lookup " + kind);
          };
      if (hop == null) {
        return null;
      }
      ObjectNode o = JSON.createObjectNode();
      o.put("nodeId", hop.nodeId());
      o.put("nodeName", hop.nodeName());
      o.put("nodeTypeId", hop.nodeTypeId());
      o.put("output", hop.output());
      o.put("at", hop.at() == null ? null : hop.at().toString());
      Hop.NotKept notKept = hop.payloadNotKept();
      if (notKept == null) {
        o.set("payload", hop.payloadIfKept() == null ? JSON.nullNode() : hop.payloadIfKept());
      } else {
        ObjectNode why = o.putObject("payloadNotKept");
        why.put("reason", notKept.reason());
        why.put("bytes", notKept.bytes());
        o.put(refusal, new PayloadNotKept(hop).getMessage());
      }
      ArrayNode tags = o.putArray("tags");
      if (hop.tags() != null) {
        hop.tags().forEach(tags::add);
      }
      o.put("priority", hop.priority());
      return capped(o.toString(), "That earlier message");
    } catch (TooLarge e) {
      throw e;
    } catch (PayloadNotKept e) {
      return refusal + "PayloadNotKept:" + e.getMessage();
    } catch (RuntimeException e) {
      String words = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
      return refusal + "Error:" + words;
    }
  }

  private static int hopsBack(String text) {
    try {
      return Integer.parseInt(text);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("previous(n) needs a whole number, not '" + text + "'");
    }
  }

  private static String stringOrNull(JsonNode n) {
    return n == null ? null : n.toString();
  }

  /**
   * What a context call answers, instead of a value, when the engine refuses the write because
   * context is full (ContextFull): the prelude turns it into an ordinary JavaScript Error
   * named ContextFull, which the script can catch with try/catch. (A host exception thrown through
   * the bridge would reach the script as an opaque host object, with no message to read.) A JSON
   * text never starts with this character, so it cannot be mistaken for a value.
   */
  private static Object contextCall(NodeHost<Config> host, Value[] args, String refusal) {
    try {
      return contextCall1(host, args);
    } catch (ContextFull e) {
      return refusal + e.getMessage();
    }
  }

  private static Object contextCall1(NodeHost<Config> host, Value[] args) {
    String op = args[0].asString();
    Context context =
        host.context(args[1].asString().equals("flow") ? Context.Level.FLOW : Context.Level.NODE);
    switch (op) {
      case "get" -> {
        return capped(
            stringOrNull(context.get(args[2].asString())),
            "The context value for " + args[2].asString());
      }
      case "set" -> {
        context.set(
            args[2].asString(),
            JSON.readTree(
                capped(args[3].asString(), "The context value for " + args[2].asString())));
        return null;
      }
      case "delete" -> {
        context.delete(args[2].asString());
        return null;
      }
      case "keys" -> {
        ArrayNode keys = JSON.createArrayNode();
        context.keys().forEach(keys::add);
        return keys.toString();
      }
      case "update" -> {
        Value f = args[3];
        JsonNode updated =
            context.update(
                args[2].asString(),
                old ->
                    JSON.readTree(
                        capped(
                            f.execute(old == null ? "null" : old.toString()).asString(),
                            "The updated context value for " + args[2].asString())));
        return stringOrNull(updated);
      }
      default -> throw new IllegalArgumentException("unknown context call " + op);
    }
  }

  /**
   * A check that ran out of time says nothing about the code: the server was busy. The deploy goes
   * through, and the code is checked again when it runs, where a syntax error leaves by the error
   * output.
   */
  private static Problem notCheckedInTime() {
    return Problem.warning(
        "code",
        "This code could not be checked in time because the server was busy; it will be checked"
            + " when it runs.");
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (config.code() == null || config.code().isBlank()) {
      problems.add(Problem.error("code", "The code is required."));
    } else {
      awaitWarmUp();
      Scripting scripting = SCRIPTING.acquire();
      // A draft check only parses the code; it has no node log, so its streams go nowhere.
      org.graalvm.polyglot.Context js =
          newContext(
              scripting.engine(),
              OutputStream.nullOutputStream(),
              OutputStream.nullOutputStream(),
              java.time.ZoneOffset.UTC);
      java.util.concurrent.atomic.AtomicBoolean outOfTime =
          new java.util.concurrent.atomic.AtomicBoolean();
      ScheduledFuture<?> cut =
          scripting
              .watchdog()
              .schedule(
                  () -> {
                    outOfTime.set(true);
                    js.close(true);
                  },
                  checkLimitMillis,
                  TimeUnit.MILLISECONDS);
      try {
        // The Function constructor only parses the body; it never runs it. Code that tries to
        // break out of the function body is a syntax error here, as it is at run time.
        js.getBindings("js")
            .getMember("Function")
            .newInstance("message", "context", "log", config.code());
      } catch (PolyglotException e) {
        if (outOfTime.get() || e.isCancelled() || e.isInterrupted()) {
          problems.add(notCheckedInTime());
        } else {
          problems.add(
              e.isSyntaxError()
                  ? Problem.error("code", e.getMessage())
                  : Problem.error("code", "The code could not be checked: " + e.getMessage()));
        }
      } catch (IllegalStateException e) {
        // The limit closed the context between two steps of the check.
        if (!outOfTime.get()) {
          throw e;
        }
        problems.add(notCheckedInTime());
      } finally {
        cut.cancel(false);
        try {
          js.close(true);
        } catch (RuntimeException ignored) {
          // Already closed by the watchdog.
        }
        SCRIPTING.release();
      }
    }
    if (config.timeoutMillis() != null && config.timeoutMillis() < 1) {
      problems.add(Problem.error("timeoutMillis", "The time limit is at least 1 millisecond."));
    }
    if (config.outputNames() != null) {
      for (String n : config.outputNames()) {
        if (n == null
            || !n.strip().matches("[A-Za-z][A-Za-z0-9_-]*")
            || n.strip().equals("error")) {
          problems.add(
              Problem.error(
                  "outputNames", "Not a usable output name: '" + n + "'. 'error' is taken."));
        }
      }
    }
    return problems;
  }
}
