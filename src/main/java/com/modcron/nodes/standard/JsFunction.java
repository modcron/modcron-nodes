// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.DraftView;
import com.modcron.node.ErrorRecord;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Snippet;
import com.modcron.node.Hop;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.PayloadNotKept;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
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
    category = "code",
    icon = "brand-javascript",
    outputs = {"out"},
    description =
        """
        Runs your JavaScript on each message, in a sandbox with no access to Java, files or the \
        network, and a time limit. The code is the body of a function with three arguments: \
        `message`, `context` and `log`. Return the message, an array of [outputName, message] \
        pairs to send to several outputs, or null to send nothing.

        ## Input

        - `message`: payload, tags, priority, id, traceId, parentId, `error` (the error record, \
        read-only, null unless the message left a node by its error output), and the methods \
        `valueAt(path)`, `previous(n)`, `previousByType(typeId)` and `previousByName(name)` \
        (the most recent hop through a node with that name) for earlier hops.
        - `context`: `context.node` and `context.flow`, each with get, set, delete, keys and \
        update.
        - `log`: debug, info, warn, error.
        - `store(name)`: a store the Stores field lists (see Stores).
        - `flowLog(name)`: a log the Logs field lists, to write entries to (see Logs).
        - `vars`: the variables of this node's namespace (Settings › Variables), as \
        deployed: `vars.threshold`, `vars.room`: always text; for a number write `Number(vars.limit)`, for JSON \
        `JSON.parse(vars.cfg)`; never secret (an API key goes in a secret). Read-only: \
        a change, `vars = …` included, throws a TypeError ("A variable \
        cannot be changed by a flow: change it in Settings › Variables."). One that is not set is \
        `undefined`, and the node's log says so once. Example: \
        `if (message.payload.temp > Number(vars.threshold)) { return [['alarm', message]]; } return message;`
        - `secrets`: not readable by a script. `secrets.x`, and `message.valueAt('secrets.x')`, \
        throw ("A script cannot read secrets: use them in a node's fields."). Put \
        `{{secrets.name}}` in the field of the node that needs it (an HTTP Request header).

        With the server setting `modcron.message.history-payload-bytes` an older hop may have \
        lost its payload: `previous(n)`, `previousByType` and `previousByName` still give its \
        nodeName, output, at and the rest, with `payloadNotKept` ({reason, bytes}) and no \
        payload, and reading its .payload throws an Error named `PayloadNotKept` (as does \
        `valueAt` of a history path to it); check `payloadNotKept` first where an old payload is\
         optional. A hop that does not exist gives null.

        ## Output

        Return the message (change `message.payload`, `message.tags` or `message.priority` \
        first), or an array of [outputName, message] pairs to send to several outputs, or null \
        to send nothing. A script that throws, runs past the time limit, or returns something \
        else leaves by the error output with the reason.

        Every console method and print write to the node log at info, console.debug at debug, \
        console.warn at warn, console.error, console.assert and printErr at error (arguments \
        joined by spaces, objects as JSON); nothing a script writes reaches the server's own \
        output.

        Numbers the script does not change are passed on exactly; numbers it computes with are \
        JavaScript doubles (whole numbers above 2^53 lose precision: carry big ids as text).

        ## Stores

        `store(name)` gives a store the Stores field lists (`orders` for the namespace's, \
        `server/rates` for the server's): records of a text key and a JSON value, kept on disk \
        and shared by every flow that lists the store. One value or a little state per node or \
        flow belongs in context; a collection of records looked up by key belongs in a store. \
        Its calls:

        - `get(key)`: the value (null when missing);
        - `has(key)`;
        - `record(key)`: `{key, value, updatedAt, expiresAt, version}`, or null;
        - `put(key, value, {forgetAfter: '30d', ifVersion})`: gives the record's new version;
        - `putIfAbsent(key, value, {forgetAfter})`: true if it was set;
        - `delete(key, {ifVersion})`: true if there was a record;
        - `increment(key, by, {field, start, forgetAfter})`: the new number, in one write; a \
        missing record starts at 0;
        - `update(key, fn, {forgetAfter})`: fn gets the value, null when missing, and returns \
        the new one, or null to delete it; it runs again if another write got there first, up to\
         5 times: fn may run more than once, so it must not send, count or call out;
        - `find({prefix, where, text, sortBy, descending, limit})`: a list of records, 100 when \
        no limit is given and at most 10,000; `cut` on the list is true when more matched;
        - `count({prefix, where, text})`.

        `where` tests fields of the value: `{status: 'open'}` or `{total: {'>': 10}}`, with `=`,\
         `!=`, `<`, `<=`, `>`, `>=`, `contains` and `exists`; `text` finds records with that \
        text anywhere in the value.

        ## Logs

        `flowLog(name).write(entry)` adds one entry to a log the Logs field lists (`signups` \
        for the namespace's, `server/signups` for the server's): what flows did, entry after \
        entry, kept by the server and shared by every flow that names the log. It is not the \
        node log (`log`). It takes an object to a JSON log; to a Text log, text as it is, or \
        any other value as one line of JSON. The server gives each entry its time and its \
        number, and notes which node wrote it. A script can write to a log, not read it; \
        `write` returns nothing; for a log whose Writes setting is Safe it returns once the \
        entry is on disk. Safe keeps an entry through a crash or power cut; not when its files \
        are deleted or the disk is taken away under the running server: the log says so within \
        30 seconds. Example: `flowLog('signups').write({ email: message.payload.email });`

        A message handled again after the server ended without a stop can write its entry twice. \
        A new name in the Logs field makes a JSON log in the namespace at deploy; a script that \
        writes text writes to a Text log made in Settings.

        ## Limits

        - Memory: while a script runs, the server's memory is checked every few \
        milliseconds. When it runs short (more than 87% still in use after the server has freed \
        what it can; 85% on a server that uses G1), the scripts running then that took a fifth \
        of the server's memory or more since they started are stopped, whatever their time \
        limit, and their messages go to the error output in words; the node takes the next \
        message as usual. A script that keeps growing ends in words, not in a stopped server, \
        except in the four cases below. A script that runs while something else fills the \
        memory is not stopped. One that runs beside a script that keeps growing can be stopped \
        with it. A stopped script normally lets go of its memory within a few milliseconds. Until \
        it has, the scripts that were already running are not stopped on its account; after 200 \
        milliseconds they are judged again. Four cases are not caught. One is one very large \
        text made in one step (`'x'.repeat(n)`, `join` of a long list, a long text doubled): \
        the server can run out of memory and exit. Instead of one large text, send large data on \
        in smaller messages, or keep it out of the script and let nodes that work a piece at a \
        time handle it (Stream Buffer, File Write). The second \
        is a script that keeps growing while other work already holds 60% or more of the \
        memory: the server can run out of memory before the script has taken a fifth of it, and \
        then exits. The third is several scripts that keep growing at the same time on a small \
        server, at a raised time limit: now and then the server runs out of memory before they \
        are stopped, and then exits. The fourth is texts and ordinary objects, which are not \
        asked for before they are made: a script that makes a great many of them very quickly \
        can stop the server before the node can step in.
        - Big arrays and buffers: when an array grows by a step to a new copy of about 0.5 MB or \
        more (the new copy and the old one are held at once while it is copied), or a script makes \
        a typed array or ArrayBuffer of about 0.5 MB or more (`transfer` to a larger length \
        too), the node's working memory is asked first (the size is 1 MB on a server started with 4 GB or more of memory). The block \
        stays held until the script returns, whether the script keeps it or not. A \
        script may hold at most `Big arrays and buffers (MB)` (8 MB unless set) in such blocks \
        at once, per worker; past it the script ends in words that name the setting. When the \
        server cannot give that now, even after freeing what it can, the script ends with a \
        RangeError, its message goes to the error output in words, and the node takes the next \
        message as usual. What a node is given depends on the server's memory, and is less while other scripts \
        run at the same time: a typed array or an array too large for it is refused in words, \
        and a server with more memory allows it.
        - Time: a script is stopped after the time limit. The limit counts the time from the \
        start of the script's run, its waits for stores and logs included, but not the time the \
        server makes it wait for its turn to compute while other scripts use the shared threads. \
        Setting up its environment first (on the first message after a start, a deploy or a \
        minute idle) is not counted either, and is given up to 30 seconds, past which the \
        message goes to the error output in words that say so. A script stopped while it waits \
        for the server (for example for a store on a slow disk) ends when that wait returns; \
        after 5 seconds the node log says so, and the time limits of other scripts go on.
        - Log: per message a script writes at most 1,000 lines or 256 KB to the log, its own log\
         included; one line then says how many more were left out.
        - Message size: the message handed to the script, the message it returns and each \
        context value it writes may be at most 16 million characters of JSON; more goes to the \
        error output, and a value near the cap takes up to about 4 times its size in memory.
        - Store keys and values: a key may be at most 256 characters and a value at most 256 KB \
        of JSON.
        - Log entries: an entry may be at most 256 KB of JSON.

        A server that runs out of memory exits, stopping every flow, and starts again only if \
        something restarts it (systemd, Docker); messages waiting in inboxes are lost, except for \
        nodes with Keep waiting messages on disk.

        The copies the node makes of the message are counted before the script runs (about 4 \
        bytes a character of its JSON, 8 when a text in it has a character outside Latin-1): a \
        message too big for the server's working memory goes to the error output in words. How \
        large a message a script is given depends on the server's memory and on what else it \
        holds; above that it is refused in words.

        What `find` and `get` (and `record` and `update`) return is charged to the node's \
        working memory like message data; a result too large for it is refused in words, never \
        an exit.

        ## Errors

        These are ordinary JavaScript Errors a script can catch with try/catch:

        - `ContextFull`: a `context.set` or `context.update` that would make a full node context\
         larger throws it (its message says what is full and what to do); the value before \
        stays. A delete, or a value no larger than the one it replaces, is never refused. A \
        script that does not catch it fails, and its message goes to the error output with those\
         words.
        - `StoreUnavailable`: a store that is not in the Stores list ("store 'x' is not in this \
        node's Stores list: add it there"), or a store that cannot be opened.
        - `StoreFull`: the store is full.
        - `ValueRefused`: a key or value the store refuses (empty, a key over 256 characters, a \
        value over 256 KB of JSON).
        - `VersionConflict`: a record that changed (`ifVersion`, or `update` after 5 tries).
        - `EntryRefused`: too large, or not what the log's Type takes.
        - `FlowLogNotWritten`: the server's disk or memory has no room for it now, or the disk \
        refused it.
        - `FlowLogUnavailable`: not in the Logs list, or the log is closed or missing (the words \
        say which). An error the script does not catch sends the message to the error output.
        - `NotEnoughMemory`: a read whose result is too large for the node's working memory.
        - `PayloadNotKept`: reading the payload of an older hop that lost it.

        ## Good to know

        A large result (many messages returned at once) is sent on a few messages at a time, as the nodes after it have room. The rest waits for as long as the nodes after it keep handling messages. If they handle none for the \
        result wait (the setting `modcron.inboxes.result-wait`, 30 seconds by default), the rest is not sent \
        and the message leaves by the error output, saying how many of how many were sent. If this node is \
        stopped or reset, or a deploy changes it, the wait ends at once and the rest is not sent in the \
        same way.

        Globals do not carry from one message to the next; keep state in context.

        Each worker keeps its JavaScript globals and built-ins from message to message, and \
        makes them anew after the time limit, a failure that is not the script's own error, \
        10,000 messages, or when the memory Java gives the server for its data is three quarters \
        full after Java has freed what it can. They are frozen, so nothing one message does is left for the next:

        - a name assigned without let, const or var (`total = 0`) is an error that names it, as \
        is setting a new global, and the draft check warns about such a name;
        - a change to a built-in or a global that is there is ignored (an error in strict mode),\
         and the draft check warns about one it can see (`Array.prototype.last = …`, \
        `Math.random = …`);
        - a script that changes a built-in through another name (`var m = Math; m.random = …`) \
        sees the change ignored without an error.

        A script's own let, const, var and functions are its message's; keep state in \
        `context.flow` or `context.node`. A worker's globals are let go after a minute without a\
         message. The first message after a start, or after a minute idle, takes a little longer\
         (up to about half a second, more on a small or busy machine) while the script's \
        environment is set up; the time limit does not count it.

        In a JS Function, local-time methods of Date follow the server's time zone setting \
        (`modcron.time-zone`), and so does Intl.

        - The script may change context, so this node is not safe to simulate.
        - With several workers, scripts updating node context must use `update`, not get then set.
        - The draft check warns about a `store('x')` in the code that the Stores list does not \
        have, and about a `flowLog('x')` that the Logs list does not have.
        - In a simulated run, store writes go to a scratch copy that is thrown away, and log \
        entries are not written; a write a log would refuse is refused there too.""")
public class JsFunction implements ProcessNode<JsFunction.Config> {

  /**
   * What a new node's Code field starts with, as the JSON text the field takes: a few lines that
   * work, showing where to change them. A saved node keeps its own code (and one saved without
   * code runs {@code return message;}, as before).
   */
  static final String STARTING_SCRIPT_JSON =
      "\"// Runs once for each message that arrives.\\n"
          + "const payload = message.payload; // what arrived\\n"
          + "\\n"
          + "// Change the message here, for example:\\n"
          + "// message.payload = { ...payload, checked: true };\\n"
          + "// message.tags.push('js');\\n"
          + "\\n"
          + "// Return the message to send it on, or null to send nothing.\\n"
          + "return message;\\n\"";

  public record Config(
      @Field(
              label = "Code",
              kind = FieldKind.CODE,
              language = "javascript",
              required = true,
              defaultValue = "\"return message;\"",
              newNodeValue = STARTING_SCRIPT_JSON,
              reference = JsFunctionReference.TEXT,
              snippets = {
              @Snippet(
                  label = "Read a payload value, with a fallback",
                  group = "Message",
                  code = "const name = message.payload?.name ?? 'unknown';\n"),
              @Snippet(
                  label = "Add a tag",
                  group = "Message",
                  code = "message.tags.push('checked');\n"),
              @Snippet(
                  label = "Send to one named output",
                  group = "Outputs",
                  code = "return [['out', message]];\n"),
              @Snippet(
                  label = "Send to several outputs",
                  group = "Outputs",
                  code = "return [['out', message], ['other', message]];\n"),
              @Snippet(
                  label = "Send a copy to every output",
                  group = "Outputs",
                  code = "const outputs = ['out', 'other'];\nreturn outputs.map((name) => [name, message]);\n"),
              @Snippet(
                  label = "Send nothing",
                  group = "Outputs",
                  code = "return null;\n"),
              @Snippet(
                  label = "Get a node context value",
                  group = "Context",
                  code = "const count = context.node.get('count') ?? 0;\n"),
              @Snippet(
                  label = "Set a node context value",
                  group = "Context",
                  code = "context.node.set('last', message.payload);\n"),
              @Snippet(
                  label = "Get a flow context value",
                  group = "Context",
                  code = "const shared = context.flow.get('shared') ?? null;\n"),
              @Snippet(
                  label = "Set a flow context value",
                  group = "Context",
                  code = "context.flow.set('shared', message.payload);\n"),
              @Snippet(
                  label = "Count in node context",
                  group = "Context",
                  code = "const count = context.node.update('count', (n) => (n ?? 0) + 1);\n"),
              @Snippet(
                  label = "Catch ContextFull",
                  group = "Context",
                  code = """
                try {
                  context.node.set('last', message.payload);
                } catch (e) {
                  if (e.name !== 'ContextFull') throw e;
                  log.warn('The node context is full: ' + e.message);
                }
                """),
              @Snippet(
                  label = "Get the previous hop's payload",
                  group = "History",
                  code = """
                const hop = message.previous(1);
                const before = hop && !hop.payloadNotKept ? hop.payload : null;
                """),
              @Snippet(
                  label = "Get the payload from a named node",
                  group = "History",
                  code = """
                const named = message.previousByName('Fetch');
                const fetched = named && !named.payloadNotKept ? named.payload : null;
                """),
              @Snippet(
                  label = "Log info with a value",
                  group = "Log",
                  code = "log.info('payload: ' + JSON.stringify(message.payload));\n"),
              @Snippet(
                  label = "Get a record",
                  group = "Stores",
                  code = "const order = store('orders').get('order-1');\n"),
              @Snippet(
                  label = "Put a record that is forgotten after 30 days",
                  group = "Stores",
                  code = "store('orders').put('order-1', message.payload, { forgetAfter: '30d' });\n"),
              @Snippet(
                  label = "Find records where a field has a value",
                  group = "Stores",
                  code = "const open = store('orders').find({ where: { status: 'open' }, limit: 10 });\n"),
              @Snippet(
                  label = "Throw to the error output with words",
                  group = "Errors",
                  code = "throw new Error('The payload has no name');\n"),
              @Snippet(
                  label = "Read the error on a message",
                  group = "Errors",
                  code = "const why = message.error ? message.error.what : null;\n"),
              },
              help =
                  """
                  The body of a function (`message`, `context`, `log`). Return the message, an \
                  array of [output, message] pairs, or null.

                  Globals and built-ins cannot be changed: keep state in context.flow or \
                  context.node. A script is stopped at its time limit, or when the server's \
                  memory runs short while it runs.""")
          String code,
      @Field(
              label = "Stores",
              kind = FieldKind.STORE,
              help =
                  """
                  The stores this script may use with `store('name')`.

                  A new name makes a namespace store at deploy. A server store is \
                  `Server › name` here and `store('server/name')` in code.""")
          List<String> stores,
      @Field(
              label = "Logs",
              kind = FieldKind.FLOW_LOG,
              help =
                  """
                  The logs this script may write to with `flowLog('name')`.

                  A new name makes a namespace JSON log at deploy. A log of the server is \
                  `server/name`, here and in code: `flowLog('server/name')`.""")
          List<String> flowLogs,
      @Field(
              label = "Output names",
              kind = FieldKind.LIST,
              help = "The outputs of this node. The default is a single output named out.")
          List<String> outputNames,
      @Field(
              label = "Script time limit (milliseconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "1000",
              help =
                  "A script still running after this long is stopped and the message goes to the"
                      + " error output."
                      + " Setting up the script's environment first is not counted.")
          Integer timeoutMillis,
      @Field(
              label = BIG_ARRAYS_LABEL,
              kind = FieldKind.NUMBER,
              defaultValue = "" + BIG_ARRAYS_UNSET_MB,
              newNodeValue = "" + BIG_ARRAYS_NEW_NODE_MB,
              help =
                  "The most memory this node may hold at once in big arrays and buffers (about 0.5"
                      + " MB or more each) while it handles a message (with several workers, each message"
                      + " counts on its own). Default 8 MB; 0 means no limit beyond what the server"
                      + " can give.")
          Integer bigArraysMb) {
    /** As before the big arrays setting: its default. */
    public Config(String code, List<String> stores, List<String> outputNames, Integer timeoutMillis) {
      this(code, stores, null, outputNames, timeoutMillis, null);
    }

    /** As before the Logs field: none. */
    public Config(
        String code,
        List<String> stores,
        List<String> outputNames,
        Integer timeoutMillis,
        Integer bigArraysMb) {
      this(code, stores, null, outputNames, timeoutMillis, bigArraysMb);
    }
  }

  /** The label of {@link Config#bigArraysMb}, as the words of a refusal name it. */
  static final String BIG_ARRAYS_LABEL = "Big arrays and buffers (MB)";

  /** What a new node's {@link Config#bigArraysMb} starts at: 8 MB. */
  static final int BIG_ARRAYS_NEW_NODE_MB = 8;

  /**
   * What a node saved without {@link Config#bigArraysMb} gets (one saved before the setting
   * existed): a separate choice from a new node's start. 0: no limit beyond what the server can give.
   */
  static final int BIG_ARRAYS_UNSET_MB = 8;

  /** The limit in bytes for this config; 0: none beyond what the server can give. */
  static long bigArraysBytes(Config c) {
    int mb = c.bigArraysMb() == null ? BIG_ARRAYS_UNSET_MB : c.bigArraysMb();
    return Math.max(0, mb) * Sizes.MIB;
  }

  private static final JsonMapper JSON = Json.MAPPER;

  /**
   * The script engine and its watchdog. Shared by the running nodes and gone when the last one
   * stops, so a replaced plugin's class loader is not kept alive.
   */
  private record Scripting(
      Engine engine, ScheduledThreadPoolExecutor watchdog, MemoryWatch memory) {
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
      withoutSecondLoaderNotice();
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
      return new Scripting(engine, watchdog, new MemoryWatch(watchdog));
    }

    /**
     * After an update on a running server the old plugin's loader still holds the library's native
     * part, which the JVM gives to one loader only, and the library prints that its optimised
     * runtime is unavailable. Scripts run in the interpreter either way on a JDK without JVMCI
     * (docs/GRAALVM-CHECK.md). The property is for the whole JVM and also silences a failure to
     * load at a first start: look again if a runtime with a compiler is ever used.
     */
    private static void withoutSecondLoaderNotice() {
      String action = "polyglotimpl.AttachLibraryFailureAction";
      if (System.getProperty(action) == null) System.setProperty(action, "ignore");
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
      memory.close();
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
   * Copies of the message's JSON text that are held at once while a script handles it, in bytes of
   * a Java string (one a character for Latin-1, two otherwise): the text as it is built from its
   * pieces and the text, the script engine's copy of it, the parsed message's texts inside the
   * script, and of a large text returned, Java's copy (texts of {@link #APART_FROM} characters or
   * more are returned apart from the JSON, so the returned JSON is never built around them).
   * Measured as the smallest heap (Serial) a script adding one number to a message and returning it
   * needs beyond an empty message, less the message itself: 2.5 copies for 2 MiB of text with
   * characters outside Latin-1, 3.5 for 4 MiB, 2.9 for 8 MiB of plain ASCII. Before the pieces and
   * the apart texts it was 4.4 and 4.1.
   */
  static final int TEXT_COPIES = 4;

  /**
   * Bytes held for each value of the message (an object, a list, a text, a number) besides its
   * text: the script's object for it and the value read back. Measured the same way with lists of
   * small records ({@code {"i":1,"v":"ab"}}, 0.25 and 0.5 MiB): 275 and 370 bytes a value.
   */
  static final int VALUE_BYTES = 384;

  /**
   * The words for a script the memory watch ended, given the room the heap had for it when it
   * started. The watch cannot tell which script filled the memory, so they are true for one that
   * grew and for one that ran beside it.
   */
  static String memoryWords(long room) {
    String what =
        room < Sizes.MIB
            ? "The script was stopped because the server was already short of memory when it"
                + " started."
            : "The script was stopped because the server ran short of memory while it ran (about "
                + Sizes.words(room)
                + " were free for it when it started).";
    return what
        + " If the script builds a lot, build less at once (work through the list in parts); or"
        + " give the server more memory.";
  }

  /** What the person can do when there is no room. */
  static final String MEMORY_HINT = "A smaller message asks for less.";

  /** A script that may read the namespace variables: it names {@code vars} somewhere. */
  static final java.util.regex.Pattern READS_VARS = java.util.regex.Pattern.compile("\\bvars\\b");

  /** The working memory a script's handling of a message of this size takes, by the figures above. */
  static long workingMemory(JsonSize size) {
    return TEXT_COPIES * size.bytesPerChar() * size.chars() + VALUE_BYTES * size.values();
  }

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
  static final class TooLarge extends RuntimeException {
    TooLarge(String message) {
      super(message, null, false, false);
    }
  }

  /** The value's JSON text, built from pieces (see {@link LargeText.PieceWriter}). */
  static String jsonText(JsonNode value) {
    LargeText.PieceWriter w = new LargeText.PieceWriter();
    JSON.writeValue(w, value);
    return w.text();
  }

  /**
   * Texts of this many characters or more that a script returns are handed over apart from its
   * returned JSON (see {@link Returned}).
   */
  static final int APART_FROM = 64 * 1024;

  /**
   * What a script returned: its JSON text, in which each text of {@link #APART_FROM} characters or
   * more is a mark (the message's refusal mark, {@code apart:} and its place in {@code apart}), and
   * those texts; {@code chars} is the length of the JSON with the texts in place. The JSON is never
   * built around a large text, so returning a message with a large text holds the script's copy
   * and Java's, not also the builder's. {@code apartChars} is the length of those texts.
   */
  record Returned(String json, List<String> apart, long chars, long apartChars) {}

  /** What the script returned, or null; the script's values are not kept past this call. */
  private static Returned returned(Value result, String mark) {
    if (result.isNull()) return null;
    if (result.getArrayElement(0).isNull()) {
      // the prelude stopped building the JSON once it was over the cap
      throw new TooLarge(
          "The returned message is more than "
              + MAX_JSON_CHARS / 1_000_000
              + " million characters of JSON; a script takes at most "
              + MAX_JSON_CHARS / 1_000_000
              + " million");
    }
    String json = result.getArrayElement(0).asString();
    Value big = result.getArrayElement(1);
    long chars = json.length();
    long apartChars = 0;
    long n = big.getArraySize();
    List<String> apart = new ArrayList<>((int) n);
    for (long i = 0; i < n; i++) {
      // checked before each copy, so a script returning many large texts is refused before they
      // are all copied
      if (chars > MAX_JSON_CHARS) break;
      String t = big.getArrayElement(i).asString();
      chars += t.length() + 2 + escapes(t) - (mark.length() + 8 + Long.toString(i).length());
      apartChars += t.length();
      apart.add(t);
    }
    if (chars > MAX_JSON_CHARS) throw new TooLarge(tooLarge("The returned message", chars));
    return new Returned(json, apart, chars, apartChars);
  }

  /**
   * The working memory held for a returned message from the moment it is read until the engine
   * has made its copies of it: its JSON text, the value read from it with the engine's copies of
   * its lists and objects, counted from the text by its shape ({@link Json#treeEstimate}: a list
   * of records with longer texts takes far less a character than one of tiny records), and the
   * texts handed back apart (held already and not read: once, at 2 bytes a character). The value's
   * estimate is within a few per cent of what it measured, either way on records of longer texts:
   * a thirty-second more keeps it from ever being under.
   */
  static long held(Returned back) {
    String json = back.json();
    long value = Json.treeEstimate(json);
    return LargeText.held(json.length(), LargeText.wide(json))
        + value
        + value / 32
        + back.apartChars() * 2L;
  }

  /** The characters a text's JSON escapes add (as {@link JsonSize} counts them). */
  private static long escapes(String s) {
    long n = 0;
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c == '"' || c == '\\' || c == '\b' || c == '\f' || c == '\n' || c == '\r' || c == '\t') n += 1;
      else if (c < 0x20) n += 5;
    }
    return n;
  }

  /** Puts the texts handed over apart back in the places of their marks. */
  static JsonNode putBack(JsonNode v, String mark, List<String> apart) {
    if (apart.isEmpty()) return v;
    String prefix = mark + "apart:";
    if (v.isString()) return textFor(v, prefix, apart);
    Deque<JsonNode> todo = new ArrayDeque<>();
    todo.push(v);
    while (!todo.isEmpty()) {
      JsonNode c = todo.pop();
      if (c instanceof ObjectNode o) {
        for (var e : o.properties()) {
          if (e.getValue().isString()) e.setValue(textFor(e.getValue(), prefix, apart));
          else if (e.getValue().isContainer()) todo.push(e.getValue());
        }
      } else if (c instanceof ArrayNode a) {
        for (int i = 0; i < a.size(); i++) {
          JsonNode x = a.get(i);
          if (x.isString()) a.set(i, textFor(x, prefix, apart));
          else if (x.isContainer()) todo.push(x);
        }
      }
    }
    return v;
  }

  private static JsonNode textFor(JsonNode v, String prefix, List<String> apart) {
    String s = v.asString();
    if (!s.startsWith(prefix)) return v;
    return JSON.getNodeFactory().textNode(apart.get(Integer.parseInt(s.substring(prefix.length()))));
  }

  static String capped(String text, String what) {
    if (text != null && text.length() > MAX_JSON_CHARS) {
      throw new TooLarge(tooLarge(what, text.length()));
    }
    return text;
  }

  private static String tooLarge(String what, long chars) {
    return what
        + " is "
        + String.format(java.util.Locale.ROOT, "%.1f", Math.floor(chars / 100_000.0) / 10)
        + " million characters of JSON; a script takes at most "
        + MAX_JSON_CHARS / 1_000_000
        + " million";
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

  /**
   * One warm-up: the thread, the latches that say how far it has come, and what a stop ends it
   * with. A node's stop ends it and waits for the thread (a few seconds at most): the server then
   * drops the plugin's class loader, and a thread still running in it would fail on a class it can
   * no longer load.
   */
  static final class WarmUp {
    /** Counted down when the warm-up has ended, well or not. */
    final java.util.concurrent.CountDownLatch warmed = new java.util.concurrent.CountDownLatch(1);

    /**
     * Counted down when the warm-up has parsed a script as a draft check does, before it makes a
     * realm (which takes longer): a check waits only for this.
     */
    final java.util.concurrent.CountDownLatch checkWarmed =
        new java.util.concurrent.CountDownLatch(1);

    volatile Thread thread;
    volatile boolean cancelled;
    /** Set when the thread has begun the warm-up's work (for tests). */
    volatile boolean begun;
    volatile org.graalvm.polyglot.Context check;
    volatile Realm realm;

    /** Set when the warm-up's realm was built and ran its made-up message (for tests). */
    volatile boolean primed;

    /** Set when the warm-up has ended a script once (for tests). */
    volatile boolean endedOnce;

    /** Whether the script the warm-up ends on purpose has begun (for tests). */
    boolean endOnceRunning() {
      Realm r = realm;
      return r != null && r.endOnceRunning;
    }

    /** Whether the warm-up's realm is closed, its context too (for tests). */
    boolean realmClosed() {
      Realm r = realm;
      if (r == null || !r.closed) {
        return false;
      }
      try {
        r.js.eval("js", "1");
        return false;
      } catch (IllegalStateException closed) {
        return true;
      } catch (PolyglotException e) {
        return e.isCancelled(); // closed by cancelling what ran in it
      }
    }

    /** What ended the warm-up early, if anything did (for tests). */
    volatile Throwable failure;

    void start() {
      try {
        Thread t = Thread.ofPlatform().daemon().name("modcron-js-warmup").unstarted(this::run);
        thread = t;
        t.start();
      } catch (RuntimeException | OutOfMemoryError e) {
        checkWarmed.countDown(); // no thread: nothing to wait for
        warmed.countDown();
      }
    }

    /** Set by the first {@link #end}: the nodes that stop after it do not wait again. */
    private final java.util.concurrent.atomic.AtomicBoolean ended =
        new java.util.concurrent.atomic.AtomicBoolean();

    void end() {
      end(WARM_UP_END_WAIT_MILLIS);
    }

    /**
     * Ends the warm-up and waits for its thread, so that nothing of it runs on afterwards. Only the
     * first stop waits (up to {@code waitMillis}); a warm-up stuck in the engine's build would
     * otherwise hold every node's stop for the whole wait.
     */
    void end(long waitMillis) {
      cancelled = true;
      org.graalvm.polyglot.Context c = check;
      if (c != null) {
        try {
          c.close(true);
        } catch (RuntimeException ignored) {
          // Already closed.
        }
      }
      Realm r = realm;
      if (r != null) {
        try {
          r.close();
        } catch (RuntimeException ignored) {
          // Already closed.
        }
      }
      Thread t = thread;
      if (t != null && t != Thread.currentThread() && ended.compareAndSet(false, true)) {
        try {
          t.join(waitMillis);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }

    /**
     * Parses a tiny script the way a draft check does, then makes a realm and runs it there the way
     * a message does, then lets the engine go. Errors are ignored: the warm-up is only a head
     * start, and what it would have reported shows again where the script really runs.
     */
    private void run() {
      Scripting scripting = null;
      try {
        scripting = SCRIPTING.acquire();
        begun = true;
        if (cancelled) return;
        // A draft check's parse, in a context of its own as a check has.
        org.graalvm.polyglot.Context ctx =
            newContext(
                scripting.engine(),
                OutputStream.nullOutputStream(),
                OutputStream.nullOutputStream(),
                java.time.ZoneOffset.UTC);
        check = ctx;
        ScheduledFuture<?> cutCheck =
            scripting
                .watchdog()
                .schedule(() -> ctx.close(true), WARM_UP_LIMIT_MILLIS, TimeUnit.MILLISECONDS);
        try {
          if (!cancelled) {
            ctx.getBindings("js")
                .getMember("Function")
                .newInstance("message", "context", "log", "return message;");
          }
        } finally {
          cutCheck.cancel(false);
          try {
            ctx.close(true);
          } catch (RuntimeException ignored) {
            // Already closed by the watchdog.
          }
          checkWarmed.countDown();
        }
        if (cancelled) return;
        // Then a realm made as a message's is, which runs a made-up message through it.
        Realm r =
            new Realm(
                scripting,
                java.time.ZoneOffset.UTC,
                c -> {
                  check = c; // a stop closes it
                  if (cancelled) {
                    c.close(true);
                  }
                });
        realm = r;
        primed = true;
        if (!cancelled) {
          r.endOnce();
          endedOnce = !cancelled; // a stop may have ended it instead
        }
        r.close();
      } catch (RuntimeException | LinkageError e) {
        // Only a head start: kept for tests, so a warm-up that warms nothing is seen.
        failure = e;
      } finally {
        try {
          if (scripting != null) {
            SCRIPTING.release(false);
          }
        } catch (RuntimeException | LinkageError ignored) {
          // The plugin is being dropped under it: nothing is left to give back.
        }
        checkWarmed.countDown();
        warmed.countDown();
      }
    }
  }

  /** How long a stop waits for the warm-up's thread to end once it has been told to. */
  private static final long WARM_UP_END_WAIT_MILLIS = 5_000;

  private static volatile WarmUp warmUp;

  static {
    // The engine builds one node of each type when the plugin loads, which runs this. The first
    // script of a server start pays for the script engine warming up (over a second on an idle
    // core, much more on a busy one); that is paid here, in the background, so no deploy and no
    // message does. Starting never waits for it.
    startWarmUp();
  }

  private static void startWarmUp() {
    WarmUp w = new WarmUp();
    warmUp = w;
    w.start();
  }

  /** Ends the warm-up that is running, if one is, and waits for its thread (a node's stop). */
  static void endWarmUp() {
    warmUp.end();
  }

  /** The warm-up's thread, for tests (null if none was made). */
  static Thread warmUpThread() {
    return warmUp.thread;
  }

  /** Whether the warm-up has begun its work or has ended, for tests. */
  static boolean warmUpBegunOrEnded() {
    WarmUp w = warmUp;
    return w.begun || w.warmed.getCount() == 0;
  }

  /** The latest warm-up, for tests. */
  static WarmUp currentWarmUp() {
    return warmUp;
  }

  /**
   * Starts a new warm-up as the plugin's load does (for tests). The warm-up it replaces is ended
   * first. One left running (the class's own, when a test is the first to use the class) would
   * take the settings the test changes for the new one, and might run for minutes.
   */
  static void restartWarmUp() {
    warmUp.end();
    startWarmUp();
  }

  /**
   * Waits for the warm-up's parse if it is still running, so that the time limit of a draft check
   * only counts the script's own time and not the engine's warming up. It would have been paid
   * either way; this makes it no one's limit. The wait is short: a draft check holds the draft
   * lock, which every draft write and deploy waits for. Past it the check runs anyway, and a check
   * that is still too slow is only a warning.
   */
  private static void awaitWarmUp() {
    try {
      warmUp.checkWarmed.await(CHECK_WARM_UP_WAIT_MILLIS, TimeUnit.MILLISECONDS);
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
    while (warmUp.warmed.getCount() > 0 && System.nanoTime() < end) {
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
          warmUp.warmed.await(100, TimeUnit.MILLISECONDS);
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

  /** This worker's realm, kept from message to message; null until a message needs one. */
  private final java.util.concurrent.atomic.AtomicReference<Realm> realm =
      new java.util.concurrent.atomic.AtomicReference<>();

  /**
   * True once this node was stopped: a handler still running then gives the engine back for good,
   * with no linger, or a replaced plugin would stay loaded for the linger.
   */
  private volatile boolean stopped;

  /**
   * How many watchdog tasks for a time limit or a check are queued now (an idle release and the
   * memory watch's look are not counted), 0 when no node is running (for tests).
   */
  static int watchdogQueued() {
    Scripting rt = SCRIPTING.current();
    return rt == null
        ? 0
        : (int)
            rt.watchdog().getQueue().stream()
                .filter(t -> !IDLE_LOOKS.contains(t) && !rt.memory().isLook(t))
                .count();
  }

  /**
   * How many scripts the memory watch is watching now, 0 when no engine is. A test seam: unused in
   * production; it exists only so tests can wait for a script to be watched.
   */
  static int memoryRunning() {
    Scripting rt = SCRIPTING.current();
    return rt == null ? 0 : rt.memory().runningCount();
  }

  /**
   * Run in place of an ask for a collection of the whole heap, when set. A test seam: always null
   * in production; it exists only so tests can give the figure such an ask would bring.
   */
  static volatile Runnable memoryCollect;

  /** How many whole-heap collections the memory watch asked for, 0 when no engine is (for tests). */
  static long memoryChecks() {
    Scripting rt = SCRIPTING.current();
    return rt == null ? 0 : rt.memory().checks.get();
  }

  /** The memory watch's {@code peak} and {@code keptGrowth} in MB, "" when no engine is (for tests). */
  static String memoryFigures() {
    Scripting rt = SCRIPTING.current();
    return rt == null
        ? ""
        : "highest whole-heap figure while scripts ran: " + (rt.memory().peak.get() >> 20)
            + " MB; most growth of a script not stopped: " + (rt.memory().keptGrowth.get() >> 20)
            + " MB";
  }

  /** How many scripts the memory watch ended on the engine in use, 0 when none is (for tests). */
  static long memoryEnded() {
    Scripting rt = SCRIPTING.current();
    return rt == null ? 0 : rt.memory().ended.get();
  }

  /** The idle releases scheduled and not yet run or cancelled, to tell them apart (for tests). */
  private static final Set<Object> IDLE_LOOKS = java.util.concurrent.ConcurrentHashMap.newKeySet();

  /** Whether the memory watch's looks are scheduled now: not while no script runs (for tests). */
  static boolean memoryLooking() {
    Scripting rt = SCRIPTING.current();
    return rt != null && rt.memory().looking();
  }

  @Override
  public void start(NodeHost<Config> host) {
    stopped = false;
    hold.take();
  }

  @Override
  public void stop(NodeHost<Config> host) {
    stopped = true;
    endWarmUp(); // before the plugin's class loader can be closed under the warm-up thread
    dropRealm();
    hold.drop();
  }

  /**
   * Run once when a realm is made: installs console, print and printErr, freezes the built-ins and
   * the globals (when {@code __freeze} is true), and returns {@code [run, compile]}. {@code
   * compile(code)} turns the node's code into a function; {@code run} handles one message with it.
   * Everything a message sees (message, context, log, console's counts and timers) is made afresh
   * in {@code run}; what is made here is shared by the realm's messages and is frozen.
   */
  static final String PRELUDE =
      """
      (function(__freeze){
        'use strict';
        var __parse = JSON.parse, __stringify = JSON.stringify, __Error = Error,
            __TypeError = TypeError, __String = String, __Proxy = Proxy, __Function = Function,
            __now = Date.now, __define = Object.defineProperty, __describe = Object.getOwnPropertyDescriptor,
            __frozen = Object.freeze, __protoOf = Object.getPrototypeOf, __keys = Reflect.ownKeys,
            __set = Reflect.set, __isArray = Array.isArray;
        var __sink = null; // the log of the message being handled
        var __forget = /(?:)/;
        var __write = function(level, text){ if (__sink !== null) { __sink(level, text); } };
        var parse = function(s){ return s === null || s === undefined ? null : __parse(s); };
        var __fail = function(name, text){
          var e = new __Error(text);
          __define(e, 'name', { value: name, writable: true, enumerable: true, configurable: true });
          return e;
        };
        var show = function(v){
          if (typeof v === 'string') { return v; }
          if (v !== null && typeof v === 'object' && !(v instanceof __Error)) {
            try { var j = __stringify(v); if (j !== undefined) { return j; } } catch (e) {}
          }
          return __String(v);
        };
        var join = function(args, from){
          var parts = [];
          for (var i = from; i < args.length; i++) { parts.push(show(args[i])); }
          return parts.join(' ');
        };
        var line = function(level){ return function(){ __write(level, join(arguments, 0)); }; };
        var counts = {}, timers = {}; // made afresh for every message
        var label = function(l){ return l === undefined ? 'default' : __String(l); };
        var quiet = function(){};
        var con = { log: line('info'), info: line('info'), debug: line('debug'),
          trace: function(){ __write('info', 'Trace: ' + join(arguments, 0)); },
          dir: line('info'), dirxml: line('info'), table: line('info'),
          warn: line('warn'), error: line('error'),
          assert: function(ok){ if (!ok) { var m = join(arguments, 1);
            __write('error', 'Assertion failed' + (m ? ': ' + m : '')); } },
          count: function(l){ l = label(l); counts[l] = (counts[l] || 0) + 1;
            __write('info', l + ': ' + counts[l]); },
          countReset: function(l){ delete counts[label(l)]; },
          time: function(l){ timers[label(l)] = __now(); },
          timeLog: function(l){ l = label(l); if (l in timers) {
            var m = join(arguments, 1);
            __write('info', l + ': ' + (__now() - timers[l]) + ' ms' + (m ? ' ' + m : '')); } },
          timeEnd: function(l){ l = label(l); if (l in timers) {
            __write('info', l + ': ' + (__now() - timers[l]) + ' ms'); delete timers[l]; } },
          group: line('info'), groupCollapsed: line('info'), groupEnd: quiet,
          clear: quiet, timeStamp: quiet, profile: quiet, profileEnd: quiet };
        var anyLine = line('info');
        // Any other console method writes to the log at info too, so none is missing or escapes.
        globalThis.console = new __Proxy(con, { get: function(t, k){
          return k in t ? t[k] : (typeof k === 'string' ? anyLine : undefined); } });
        globalThis.print = line('info');
        globalThis.printErr = line('error');

        // store(name): the stores the node's Stores field lists, through the bridge of the message
        // being handled. Values cross as JSON text; a refusal comes back as the message's mark,
        // the error's name and its words, and is thrown here as an ordinary Error of that name.
        var __st = null, __mark = null;
        var __storeCall = function(name, op, args, fn){
          if (__st === null) {
            throw __fail('StoreUnavailable', 'A store can be used only while the script handles a message');
          }
          var r = __st(name, op, args === null ? null : __stringify(args), fn === undefined ? null : fn);
          if (typeof r === 'string' && r.indexOf(__mark) === 0) {
            var rest = r.substring(__mark.length);
            var i = rest.indexOf(':');
            var name2 = rest.substring(0, i), words = rest.substring(i + 1);
            throw name2 === 'TypeError' ? new __TypeError(words) : __fail(name2, words);
          }
          return r;
        };
        var __key = function(k){
          if (typeof k === 'string') { return k; }
          if (typeof k === 'number' && isFinite(k)) { return __String(k); }
          throw new __TypeError('A store key is text (or a number, used as text), not ' + (k === null ? 'null' : typeof k));
        };
        var __opts = function(o, call){
          if (o === undefined || o === null) { return {}; }
          if (typeof o !== 'object') { throw new __TypeError(call + "'s options are an object, such as { forgetAfter: '30d' }"); }
          return o;
        };
        var __value = function(v, call){
          if (v === undefined) { throw new __TypeError(call + ' needs a value: use null for none, or delete(key) to remove the record'); }
          return v;
        };
        var __records = function(t){
          var f = __parse(t), list = f.records;
          __define(list, 'cut', { value: f.cut, enumerable: false });
          return list;
        };
        globalThis.store = function(name){
          if (typeof name !== 'string' || name === '') {
            throw new __TypeError("store(name) needs a store's name as text, such as store('orders') or store('server/rates')");
          }
          __storeCall(name, 'open', null);
          return __frozen({
            name: name,
            get: function(k){ return parse(__storeCall(name, 'get', [__key(k)])); },
            has: function(k){ return __storeCall(name, 'has', [__key(k)]) === 'true'; },
            record: function(k){ return parse(__storeCall(name, 'record', [__key(k)])); },
            put: function(k, v, o){
              return __parse(__storeCall(name, 'put', [__key(k), __value(v, 'put'), __opts(o, 'put')]));
            },
            putIfAbsent: function(k, v, o){
              return __storeCall(name, 'putIfAbsent', [__key(k), __value(v, 'putIfAbsent'), __opts(o, 'putIfAbsent')]) === 'true';
            },
            delete: function(k, o){ return __storeCall(name, 'delete', [__key(k), __opts(o, 'delete')]) === 'true'; },
            increment: function(k, by, o){
              if (by === undefined || by === null) { by = 1; }
              if (typeof by !== 'number' || !isFinite(by)) { throw new __TypeError('increment adds a number, not ' + typeof by); }
              return __parse(__storeCall(name, 'increment', [__key(k), by, __opts(o, 'increment')]));
            },
            update: function(k, f, o){
              if (typeof f !== 'function') {
                throw new __TypeError('update(key, fn) needs a function that gets the value (null when missing) and returns the new one');
              }
              return parse(__storeCall(name, 'update', [__key(k), __opts(o, 'update')], function(s){
                var r = f(parse(s));
                if (r === undefined) {
                  throw new __TypeError("update's function returned nothing: return the new value, or null to delete the record");
                }
                return r === null ? null : __stringify(r);
              }));
            },
            find: function(q){ return __records(__storeCall(name, 'find', [__opts(q, 'find')])); },
            count: function(q){ return __parse(__storeCall(name, 'count', [__opts(q, 'count')])); }
          });
        };

        // flowLog(name): the logs the node's Logs field lists, write only, through the bridge of
        // the message being handled. The entry crosses as JSON text (a text as itself); a refusal
        // comes back as the message's mark, the error's name and its words, as for stores. A
        // script's own flowLog (let, const, var, function) is declared in the function's body and
        // so wins over this one, as it did before the name was taken.
        var __fl = null;
        var __flowLogCall = function(name, entry){
          if (__fl === null) {
            throw __fail('FlowLogUnavailable', 'Write to a log only while the script handles a message.');
          }
          var r = __fl(name, entry);
          if (typeof r === 'string' && r.indexOf(__mark) === 0) {
            var rest = r.substring(__mark.length);
            var i = rest.indexOf(':');
            throw __fail(rest.substring(0, i), rest.substring(i + 1));
          }
        };
        globalThis.flowLog = function(name){
          if (typeof name !== 'string' || name === '') {
            throw new __TypeError("flowLog(name) needs a log's name as text, such as flowLog('signups') or flowLog('server/signups')");
          }
          __flowLogCall(name, null);
          return __frozen({
            name: name,
            write: function(entry){
              if (entry === undefined) {
                throw new __TypeError('write needs an entry, such as an object or a text');
              }
              // only what JSON cannot hold at all is the script's mistake here; any other value
              // goes to the log, which takes it or refuses it by its Type
              var kind = typeof entry;
              if (kind === 'function' || kind === 'symbol' || kind === 'bigint') {
                throw new __TypeError('write takes a JSON value, not a ' + kind);
              }
              var text = __stringify([entry]);
              __flowLogCall(name, text);
            }
          });
        };

        // vars: the namespace variables (Node API 0.18, path root vars), read-only. Fetched from the
        // message being handled at its first use in that message only, so a script that does not
        // use them pays nothing. Frozen and wrapped in a proxy that refuses a
        // write in words, in sloppy code too (where a frozen object alone ignores it).
        var __has = Reflect.has;
        var READ_ONLY = 'A variable cannot be changed by a flow: change it in Settings › Variables.';
        var __hopNow = null, __varsNow;
        var __refuse = function(){ throw new __TypeError(READ_ONLY); };
        var __varsAt = function(path){
          var r = __hopNow('valueAt', path);
          if (typeof r === 'string' && __mark !== null && r.indexOf(__mark) === 0) {
            var rest = r.substring(__mark.length), i = rest.indexOf(':');
            throw __fail(rest.substring(0, i), rest.substring(i + 1));
          }
          return r;
        };
        var __top = { set: __refuse, deleteProperty: __refuse, defineProperty: __refuse,
          setPrototypeOf: __refuse, preventExtensions: __refuse,
          get: function(t, k, receiver){
            if (typeof k === 'string' && !__has(t, k) && k !== 'toJSON' && k !== 'then'
                && __hopNow !== null) {
              __varsAt('vars[' + __stringify(k) + ']'); // said in the node's log, once
              return undefined;
            }
            return t[k];
          } };
        // values are text only: one flat object, frozen, wrapped in the proxy
        var __sealed = function(o){ __frozen(o); return new __Proxy(o, __top); };
        __define(globalThis, 'vars', { enumerable: false, configurable: false,
          get: function(){
            if (__varsNow === undefined) {
              var all = __hopNow === null ? null : parse(__varsAt('vars'));
              __varsNow = __sealed(all === null || typeof all !== 'object' ? {} : all);
            }
            return __varsNow;
          },
          set: __refuse });
        // secrets: never readable by a script (Node API 0.19, path root secrets). The name is
        // taken, so a script that tries says why instead of "secrets is not defined".
        var NO_SECRETS = "A script cannot read secrets: use them in a node's fields."; // JsFunction.NO_SECRETS
        var __noSecrets = function(){ throw new __Error(NO_SECRETS); };
        // an empty, frozen object whose every named property throws the words when read: reading
        // the global itself (a walk over the globals, typeof) is no error, secrets.x is
        var __noSecretsObject = new __Proxy(__frozen(Object.create(null)), {
          get: function(t, k){
            if (typeof k === 'string' && k !== 'toJSON' && k !== 'then') __noSecrets();
            return undefined;
          },
          has: function(t, k){ if (typeof k === 'string') __noSecrets(); return false; },
          set: __noSecrets, deleteProperty: __noSecrets, defineProperty: __noSecrets });
        __define(globalThis, 'secrets', { enumerable: false, configurable: false,
          get: function(){ return __noSecretsObject; }, set: __noSecrets });

        var BIG = 65536; // JsFunction.APART_FROM
        var MAX = 16000000; // JsFunction.MAX_JSON_CHARS
        var run = function(__fn, __msg, __hop, __ctx, __log, __refusal, __names, __store, __flowLogs){
          __sink = __log;
          __st = __store === undefined ? null : __store;
          __fl = __flowLogs === undefined ? null : __flowLogs;
          __mark = __refusal;
          __hopNow = __hop;
          __varsNow = undefined;
          counts = {};
          timers = {};
          // The engine keeps every property name it has met for as long as the server runs, as
          // the text it was read from: names met first in the small text of the same shape (the
          // message with its texts emptied) keep that, not the whole message.
          var __first = __names == null ? null : __parse(__names);
          var message = __parse(__msg());
          // Read after the message's parse, so the shape's parse stays reachable until then (a call
          // to a function that does nothing could be dropped by a compiler; a comparison cannot).
          if (__first === message) { return null; }
          if (message.error !== null && message.error !== undefined) { __frozen(message.error); }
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
              __define(h, 'payload', { enumerable: false, configurable: true,
                get: function(){ throw __fail('PayloadNotKept', words); } });
            }
            return h;
          };
          message.valueAt = function(p){ return parse(__lookup('valueAt', p)); };
          message.previous = function(n){ return __hopOf(__lookup('previous', __String(n))); };
          message.previousByType = function(t){ return __hopOf(__lookup('previousByType', t)); };
          message.previousByName = function(n){ return __hopOf(__lookup('previousByName', n)); };
          var __call = function(){
            var r = __ctx.apply(null, arguments);
            if (typeof r === 'string' && r.indexOf(__refusal) === 0) {
              throw __fail('ContextFull', r.substring(__refusal.length));
            }
            return r;
          };
          var level = function(l){ return {
            get: function(k){ return parse(__call('get', l, k)); },
            set: function(k, v){ __call('set', l, k, __stringify(v === undefined ? null : v)); },
            delete: function(k){ __call('delete', l, k); },
            keys: function(){ return __parse(__call('keys', l)); },
            update: function(k, f){ return parse(__call('update', l, k, function(s){
              var r = f(parse(s)); return __stringify(r === undefined ? null : r); })); }
          }; };
          var context = { node: level('node'), flow: level('flow') };
          var log = { debug: function(m){ __log('debug', __String(m)); },
                      info: function(m){ __log('info', __String(m)); },
                      warn: function(m){ __log('warn', __String(m)); },
                      error: function(m){ __log('error', __String(m)); } };
          try {
            var result = __fn(message, context, log);
            if (result === undefined || result === null) { return null; }
            // Texts of BIG characters or more are handed over apart, each in place of a mark, so
            // the returned JSON is never built around them (a copy, and the builder's growth).
            // The characters the JSON will have are counted as it is built, at least (escapes,
            // commas and the like are not), and building stops once they are over the cap: a
            // large value is refused before its JSON is a copy of it.
            var big = [], chars = -3, over = {};
            var apart = function(k, v){
              var t = typeof v;
              if (v === undefined || t === 'function' || t === 'symbol') { return v; }
              if (!__isArray(this)) { chars += k.length + 3; }
              chars += t === 'string' ? v.length + 2
                  : t === 'number' ? __String(v).length
                  : t === 'boolean' ? 4
                  : 2;
              if (chars > MAX) { throw over; }
              if (t === 'string' && v.length >= BIG) {
                big.push(v);
                return __refusal + 'apart:' + (big.length - 1);
              }
              return v;
            };
            try {
              return [__stringify(result, apart), big];
            } catch (e) {
              if (e === over) { return [null, big]; }
              throw e;
            }
          } finally {
            // RegExp.lastMatch, RegExp.$1 and the like keep the last string a regular expression
            // ran on, which may be the message's whole payload: a match on '' lets it go.
            __forget.exec('');
            __st = null;
            __fl = null;
            __hopNow = null;
            __varsNow = undefined;
          }
        };
        var compile = function(code){
          var f = new __Function('message', 'context', 'log', code);
          // Nothing hangs on the function either (arguments.callee in a sloppy script).
          if (__freeze) { __frozen(f.prototype); __frozen(f); }
          return f;
        };
        if (!__freeze) { return [run, compile]; }

        // From here on the realm's globals and built-ins cannot be changed, so nothing a message
        // does is left for the next one.
        var keepHint = ' (To keep a value between messages use context.flow or context.node.)';
        var __ReferenceError = ReferenceError;
        var notDeclared = function(k){
          var name = __String(k);
          return new __ReferenceError('`' + name + '` is not declared: write `let ' + name + ' = …`.' + keepHint);
        };
        // A script may still give its own objects a property that a built-in prototype has, such
        // as e.name = 'Mine' or obj.toString = ...: an assignment through a frozen prototype would
        // fail, so these become accessors whose setter makes the property the object's own.
        var own = function(holder, where, names){
          for (var i = 0; i < names.length; i++) {
            (function(k){
              var d = __describe(holder, k);
              if (!d || !('value' in d) || !d.configurable) { return; }
              var v = d.value;
              __define(holder, k, { enumerable: d.enumerable, configurable: false,
                get: function(){ return v; },
                set: function(nv){
                  if ((typeof this !== 'object' && typeof this !== 'function') || this === null) {
                    return; // a primitive's property: nothing to keep, as before
                  }
                  if (this === holder) {
                    throw new __TypeError(where + '.' + k + ' is a built-in, and built-ins cannot be changed.' + keepHint);
                  }
                  __define(this, k, { value: nv, writable: true, enumerable: true, configurable: true });
                } });
            })(names[i]);
          }
        };
        // Only names a script assigns on its own objects and seldom calls in a loop: an accessor
        // costs a call on every read.
        own(Object.prototype, 'Object.prototype', ['constructor', 'toLocaleString', 'toString',
          'valueOf']);
        own(Function.prototype, 'Function.prototype', ['toString']);
        own(Array.prototype, 'Array.prototype', ['toString']);
        own(Error.prototype, 'Error.prototype', ['constructor', 'message', 'name', 'toString']);
        var errors = ['EvalError', 'RangeError', 'ReferenceError', 'SyntaxError', 'TypeError',
          'URIError', 'AggregateError'];
        for (var i = 0; i < errors.length; i++) {
          var E = globalThis[errors[i]];
          if (typeof E === 'function') {
            own(E.prototype, errors[i] + '.prototype', ['constructor', 'message', 'name']);
          }
        }
        own(Promise.prototype, 'Promise.prototype', ['constructor']);
        // The symbol registry is the engine's, shared by every realm and never emptied: a key given
        // to Symbol.for stays for the life of the server, so new keys would grow it without end.
        __define(Symbol, 'for', { writable: false, enumerable: false, configurable: false,
          value: function(){
            throw new __TypeError('Symbol.for keeps every key for the life of the server, so a JS'
              + ' Function cannot use it: use a local Symbol() or a string key.');
          } });
        // A name that is not a global cannot become one, also in a script that is not in strict
        // mode: `total = 0` with no declaration would set a global, and says so instead.
        var g = globalThis;
        Object.setPrototypeOf(g, new __Proxy(__protoOf(g), { set: function(t, k, v, receiver){
          if (receiver === g) { throw notDeclared(k); }
          return __set(t, k, v, receiver);
        } }));
        // Every object reachable from the globals is frozen, the global object included: a global
        // that is there cannot be changed (ignored, or an error in strict mode, as for any
        // built-in).
        var seen = new Set(), stack = [g];
        while (stack.length > 0) {
          var o = stack.pop();
          if ((typeof o !== 'object' && typeof o !== 'function') || o === null || seen.has(o)) {
            continue;
          }
          seen.add(o);
          __frozen(o);
          var ds = Object.getOwnPropertyDescriptors(o), ks = __keys(ds);
          for (var j = 0; j < ks.length; j++) {
            var dj = ds[ks[j]];
            if ('value' in dj) { stack.push(dj.value); } else { stack.push(dj.get, dj.set); }
          }
          stack.push(__protoOf(o));
        }
        return [run, compile];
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

  /**
   * Whether a realm's globals and built-ins are frozen when it is made (see the prelude). Not a
   * setting.
   */
  static final boolean FREEZE = true;

  /** A realm is replaced after this many messages. Not a setting; a test lowers it. */
  static volatile int realmMessages = 10_000;

  /**
   * A realm is replaced after a message when the heap the server holds after its latest garbage
   * collection is above this part of its largest heap. The polyglot library cannot say how much of
   * the heap one realm holds, so the server's own figure stands in for it: when the heap is that
   * full, a realm that has handled {@link #heapRealmMessages} messages gives back whatever it holds.
   * Not a setting; a test changes it.
   */
  static volatile double heapBound = 0.75;

  /**
   * The fewest messages a realm handles before the heap may replace it, so a heap that stays full
   * for another reason makes a realm at most once per this many messages: about 0.5 ms a message,
   * what a context per message cost before. Not a setting; a test changes it.
   */
  static volatile int heapRealmMessages = 10;

  /**
   * A realm no message has used for this long is closed, so a node that is idle holds no realm
   * (one holds about 100 KB). Not a setting; a test shortens it.
   */
  static volatile long realmIdleMillis = 60_000;

  /**
   * Run when a realm has been built and set up, within its bound and before any message uses it: a
   * test makes it slow.
   */
  static volatile Runnable realmBuilt;

  /** Given each message's bridge to its logs as it is made: a test watches that it is let go. */
  static volatile java.util.function.Consumer<Object> flowLogsMade;

  /**
   * How long building and setting up a realm, and compiling the node's code in it, may take: the
   * script's time limit does not count it, but a server too busy to do it in this time refuses the
   * message in words. Not a setting; a test lowers it.
   */
  static volatile long realmStartMillis = 30_000;

  /** Run when the node's code has been compiled, before the time limit starts: a test makes it slow. */
  static volatile Runnable codeCompiled;

  /**
   * Run before the node lets the memory watch know it has let go of a realm the watch ended: a test
   * holds it back, as a node that waits for a carrier thread does.
   */
  static volatile Runnable memoryReleasing;

  /** How many realm builds or compiles the bound cut off (for tests). */
  static final java.util.concurrent.atomic.AtomicLong startsCut =
      new java.util.concurrent.atomic.AtomicLong();

  /**
   * Set once a script has been ended in its loop after the warm-up's error ({@link Realm#endOnce}):
   * the classes an end loads are loaded. Until then a worker's first new realm does it, should the
   * warm-up have been cut short (a server so short of CPU that the warm-up ran past its bound).
   */
  static volatile boolean endPathWarm;

  /** How many times a worker's new realm warmed the end path instead of the warm-up (for tests). */
  static final java.util.concurrent.atomic.AtomicLong endPathWarmedOnClaim =
      new java.util.concurrent.atomic.AtomicLong();

  /** How long the warm-up's script runs before it is ended (see {@link Realm#endOnce}); tests change it. */
  static volatile long endOnceAfterMillis = 20;

  /**
   * When the warm-up's script is ended even if it never reached its loop (see {@link
   * Realm#endOnce}); tests change it.
   */
  static volatile long endOnceBackstopMillis = WARM_UP_LIMIT_MILLIS;

  /** The made-up message a new realm runs once (see {@link Realm#prime}). */
  private static final String PRIMING_MESSAGE =
      "{\"id\":\"p\",\"parentId\":null,\"traceId\":\"p\",\"payload\":{\"n\":1,\"text\":\"a\","
          + "\"list\":[1,2],\"ok\":true},\"tags\":[],\"priority\":0,\"error\":null}";

  /** Setting up the script took longer than its bound: the message is refused in words. */
  static final class StartTooSlow extends RuntimeException {
    StartTooSlow(long boundMillis, Throwable cause) {
      super(startWords(boundMillis), cause);
    }
  }

  static String startWords(long boundMillis) {
    String bound =
        boundMillis % 1000 == 0 ? Sizes.seconds(boundMillis / 1000) : boundMillis + " ms";
    return "Starting the script took longer than "
        + bound
        + ", so it did not run: the server is very busy or slow. This is not the script's time"
        + " limit; the next message tries again.";
  }

  /**
   * How long the close of an ended script may wait before the node says so. It is the server's own
   * figure for a write to disk that is late (its alarm "Saving to disk has taken 5 seconds"), so
   * when a disk holds both, the node's line and the server's alarm come together; {@code
   * JsFunctionEndAsideTest} pins the two together.
   */
  static final long STILL_WAITING_NANOS = TimeUnit.SECONDS.toNanos(5);

  /** {@link #STILL_WAITING_NANOS}, which a test shortens. */
  static volatile long stillWaitingNanos = STILL_WAITING_NANOS;

  /** The closes running on threads of their own now ({@link #closeOnOwnThread}; for tests). */
  static final java.util.concurrent.atomic.AtomicInteger closesAside =
      new java.util.concurrent.atomic.AtomicInteger();

  /** Run before a close's thread is started ({@link Realm#closeAside}): a test makes it fail. */
  static volatile Runnable closerStarting;

  /** The name of the threads {@link Realm#closeAside} closes on. */
  static final String CLOSER = "modcron-js-end";

  private static final System.Logger SERVER_LOG = System.getLogger(JsFunction.class.getName());

  /**
   * Runs {@code close} (which counts itself down from {@link #closesAside} when it returns) on a
   * platform thread of its own, so the watchdog's thread never waits in a close. If no thread can
   * be started, it runs here, and the server log says that the time limits wait meanwhile.
   */
  static void closeOnOwnThread(Runnable close) {
    closesAside.incrementAndGet();
    try {
      Runnable starting = closerStarting;
      if (starting != null) starting.run();
      Thread.ofPlatform().daemon().name(CLOSER).start(close);
    } catch (RuntimeException | OutOfMemoryError e) {
      SERVER_LOG.log(
          System.Logger.Level.WARNING,
          "JS Function could not start a thread to end a script, so it ends it on the thread"
              + " of the time limits: until that script has left the server's wait it is in,"
              + " the time limits of other scripts wait too.",
          e);
      close.run();
    }
  }

  /**
   * The node log's line when an ended script is still in a wait of the server. Written by the
   * watchdog's thread, outside the message, so the line carries no message id of its own: the
   * words name it.
   */
  static String stillWaitingWords(String messageId, String ended, long seconds) {
    return "The script for message "
        + messageId
        + " "
        + ended
        + " "
        + Sizes.seconds(seconds)
        + " ago while it was waiting for the server (for example for a store), and ends as soon as"
        + " that wait returns. The time limits of other scripts go on meanwhile.";
  }

  /** After the words of a script the node said ended late ({@link #stillWaitingWords}). */
  static String lateWords(long seconds) {
    return "It ended "
        + Sizes.seconds(seconds)
        + " after that: it was waiting for the server (for example for a store) when it was"
        + " stopped.";
  }

  /**
   * Run when a new realm has become this worker's and its idle release is scheduled, before the
   * message that asked for it runs: a test makes it slow.
   */
  static volatile Runnable realmKept;

  /** How many realms ran their made-up message when they were built (for tests). */
  static final java.util.concurrent.atomic.AtomicLong realmsPrimed =
      new java.util.concurrent.atomic.AtomicLong();

  /** How many realms were made since the plugin loaded (for tests). */
  static final java.util.concurrent.atomic.AtomicLong realmsMade =
      new java.util.concurrent.atomic.AtomicLong();

  /** How many looks the time limits of scripts that may be held up in line made (for tests). */
  static final java.util.concurrent.atomic.AtomicLong timeLimitLooks =
      new java.util.concurrent.atomic.AtomicLong();

  /**
   * One script's time limit while it runs, on the watchdog's thread. The time the server holds the
   * script up in line, waiting for its turn to compute ({@link TimeHeldUp}), is left out: the limit
   * is the script's own time. Without that call (an older server) it is one timer at the limit.
   *
   * <p>A look ends the call once nothing is left, whether the script stands in line or not: what
   * it used up was its own doing, and a server that has the line lets an ended script leave it.
   * While something is left it looks again after that long, but no sooner than {@link
   * LargeBlocks#WAIT_MARGIN_NANOS} once the script has been held up: a script in line with almost
   * nothing left would otherwise be looked at again and again on the one thread every time limit
   * shares, and a script ends at most that much late.
   */
  private static final class TimeLimit implements Runnable {
    private final Realm r;
    private final Object token;
    private final ScheduledThreadPoolExecutor watchdog;
    private final long runFrom;
    private final long limitNanos;
    private final java.util.function.Supplier<java.time.Duration> heldUp;
    private volatile ScheduledFuture<?> look;
    private volatile boolean over;

    TimeLimit(
        Realm r,
        Object token,
        ScheduledThreadPoolExecutor watchdog,
        long runFrom,
        long limitMillis,
        java.util.function.Supplier<java.time.Duration> heldUp) {
      this.r = r;
      this.token = token;
      this.watchdog = watchdog;
      this.runFrom = runFrom;
      this.limitNanos = TimeUnit.MILLISECONDS.toNanos(limitMillis);
      this.heldUp = heldUp;
    }

    void start() {
      if (heldUp == null) {
        look = watchdog.schedule(() -> r.end(token), limitNanos, TimeUnit.NANOSECONDS);
      } else {
        look = watchdog.schedule(this, limitNanos, TimeUnit.NANOSECONDS);
      }
    }

    @Override
    public void run() {
      if (over || r.call.get() != token) {
        return; // the call has returned or was ended: nothing left to time
      }
      timeLimitLooks.incrementAndGet();
      // The clock first: read the other way round, a script in line could seem to have used up
      // its limit in the time between the two readings.
      long now = System.nanoTime();
      long held = heldUpNanos(heldUp);
      long left = limitNanos + held - (now - runFrom);
      if (left <= 0) {
        r.end(token);
        return;
      }
      long next = held > 0 ? Math.max(left, LargeBlocks.WAIT_MARGIN_NANOS) : left;
      try {
        look = watchdog.schedule(this, next, TimeUnit.NANOSECONDS);
      } catch (java.util.concurrent.RejectedExecutionException e) {
        return; // the engine is being closed, and the script with it
      }
      if (over) {
        look.cancel(false); // returned meanwhile: the cancel may have met the look before
      }
    }

    /** The call has returned: no more looks. */
    void cancel() {
      over = true;
      look.cancel(false);
    }
  }

  /**
   * What {@code heldUp} tells now, in nanoseconds; zero when there is none or it fails, so the
   * limit is then what it was without the call.
   */
  static long heldUpNanos(java.util.function.Supplier<java.time.Duration> heldUp) {
    if (heldUp == null) {
      return 0;
    }
    try {
      java.time.Duration d = heldUp.get();
      return d == null || d.isNegative() ? 0 : d.toNanos();
    } catch (RuntimeException e) {
      return 0;
    }
  }

  /**
   * One worker's JavaScript realm: a polyglot context (not a Modcron context) with its globals and
   * built-ins, the prelude run once, and the node's code compiled once. It is kept from message to
   * message and replaced after a forced close (the time limit, a stop), after a message that could
   * not run (any failure but the script's own throw, which a frozen realm cannot keep anything
   * of), after {@link #realmMessages} messages, when the heap is full ({@link #heapBound}), or when
   * the engine or the server's time zone changed. A new node instance (a deploy, a reset) makes its
   * own. Used by one worker, one message at a time.
   */
  private static final class Realm {
    /** Marks a call that the watchdog ended. */
    private static final Object ENDED = new Object();

    /** Marks a call that the memory watch ended. */
    private static final Object OUT_OF_ROOM = new Object();

    final Scripting scripting;
    final java.time.ZoneId zone;
    final org.graalvm.polyglot.Context js;
    final Redirect out = new Redirect();
    final Redirect err = new Redirect();
    final Value run;
    final Value compile;

    /** The call the watchdog may still end, {@link #ENDED} once it did, or null between calls. */
    final java.util.concurrent.atomic.AtomicReference<Object> call =
        new java.util.concurrent.atomic.AtomicReference<>();

    private String code;

    /** When a message last took it (System.nanoTime). */
    volatile long used = System.nanoTime();

    /** The idle release's next look, if one is scheduled. */
    volatile ScheduledFuture<?> idle;

    /** Closed: the idle release has nothing left to look at. */
    volatile boolean closed;
    private Value function;
    int handled;

    Realm(Scripting scripting, java.time.ZoneId zone) {
      this(scripting, zone, c -> {});
    }

    /**
     * Builds the realm and runs one made-up message through it, so that the first real message
     * finds the engine's side of a message (the prelude's run, the JSON both ways) already set up:
     * the time limit then counts only the script's own run. All of it is bounded by {@link
     * #realmStartMillis}; past it the realm is closed and {@link StartTooSlow} is thrown. {@code
     * building} is given the context as soon as it exists, so a stop can close it.
     */
    Realm(
        Scripting scripting,
        java.time.ZoneId zone,
        java.util.function.Consumer<org.graalvm.polyglot.Context> building) {
      this.scripting = scripting;
      this.zone = zone;
      this.js = newContext(scripting.engine(), out, err, zone);
      long bound = realmStartMillis;
      java.util.concurrent.atomic.AtomicBoolean cutOff =
          new java.util.concurrent.atomic.AtomicBoolean();
      ScheduledFuture<?> cut;
      try {
        cut =
            scripting
                .watchdog()
                .schedule(
                    () -> {
                      cutOff.set(true);
                      startsCut.incrementAndGet();
                      close();
                    },
                    bound,
                    TimeUnit.MILLISECONDS);
      } catch (RuntimeException e) {
        close(); // the engine is being closed: no watchdog left
        throw e;
      }
      try {
        building.accept(js);
        Value made = js.eval(prelude()).execute(FREEZE);
        this.run = made.getArrayElement(0);
        this.compile = made.getArrayElement(1);
        prime();
        Runnable slow = realmBuilt;
        if (slow != null) {
          slow.run();
        }
      } catch (RuntimeException e) {
        cut.cancel(false);
        close();
        if (cutOff.get()) {
          throw new StartTooSlow(bound, e);
        }
        throw e;
      }
      cut.cancel(false);
      if (cutOff.get()) {
        close();
        throw new StartTooSlow(bound, null);
      }
      realmsMade.incrementAndGet();
    }

    /** One made-up message through {@code run}, its output dropped and nothing of it kept. */
    private void prime() {
      ProxyExecutable none = args -> null;
      ProxyExecutable message = args -> PRIMING_MESSAGE;
      Value back =
          run.execute(compile.execute("return message;"), message, none, none, none, "p:", null, null);
      // counted only when the message really went through and came back (for tests)
      if (back.hasArrayElements()
          && back.getArrayElement(0).isString()
          && back.getArrayElement(0).asString().contains("\"traceId\":\"p\"")) {
        realmsPrimed.incrementAndGet();
      }
    }

    /** Set once the warm-up's script of {@link #endOnce} has begun (for tests). */
    volatile boolean endOnceRunning;

    /**
     * Runs a script that never returns and ends it from another thread, as the memory watch and the
     * time limit end one, and builds the words the node then says; the realm is closed afterwards.
     * For the warm-up: the classes an end needs (stopping the script, its stack trace, the error
     * the node is handed, the words) are loaded now, while the heap has room. They are loaded under
     * one lock for the whole plugin, and an end comes when the heap is nearly full: on a server
     * short of CPU, a class loaded then took longer than the heap lasted, and every script being
     * ended waited for it. Once per JVM is enough: a class stays loaded.
     */
    void endOnce() {
      // An end that comes while the script is inside a regular expression names the expression
      // in the stack trace, which loads one class of the regular-expression engine. No script can
      // be ended reliably inside an expression to warm it, so it is loaded by name; first, as
      // nothing can cut it short.
      try {
        Class.forName(REGEX_SOURCE_WORDS, false, JsFunction.class.getClassLoader());
      } catch (ClassNotFoundException | LinkageError e) {
        // another engine version: nothing more to warm
      }
      ProxyExecutable none = args -> null;
      ProxyExecutable message =
          args -> {
            endOnceRunning = true;
            return PRIMING_MESSAGE;
          };
      // the script says so once it has thrown its error through two calls and is about to
      // loop: only then is it ended, in its loop, however slowly it got there
      var looping = new java.util.concurrent.atomic.AtomicBoolean();
      ProxyExecutable log =
          args -> {
            if (looping.compareAndSet(false, true)) {
              scripting
                  .watchdog()
                  .schedule(this::close, endOnceAfterMillis, TimeUnit.MILLISECONDS);
            }
            return null;
          };
      ScheduledFuture<?> backstop = null;
      try {
        // should the script never reach its loop, it is ended all the same
        backstop =
            scripting
                .watchdog()
                .schedule(this::close, endOnceBackstopMillis, TimeUnit.MILLISECONDS);
        // an error thrown through two calls and caught first: its stack trace, made as it passes
        // the calls, is what an end that comes while a script is inside a call makes too
        Value loop =
            compile.execute(
                "try { (function a() { (function b() { null.x; })(); })(); } catch (e) { e.stack; }"
                    + " console.info('looping'); for (;;) {} return message;");
        run.execute(loop, message, none, none, log, "p:", null, null);
      } catch (PolyglotException e) {
        if (e.isCancelled() || e.isInterrupted()) {
          // the words the node says for a script the memory watch ended (they load Sizes)
          memoryWords(Sizes.MIB);
          endPathWarm = looping.get();
        }
      } catch (RuntimeException e) {
        // no watchdog left (the engine is being closed), or closed by a stop: nothing to warm
      } finally {
        if (backstop != null) {
          backstop.cancel(false);
        }
        close();
      }
    }

    /** The class an end inside a regular expression loads (see {@link #endOnce}). */
    private static final String REGEX_SOURCE_WORDS = "com.oracle.truffle.regex.tregex.util.DebugUtil";

    /** The node's code as a function, compiled once while the code stays the same. */
    Value function(String text) {
      if (function == null || !text.equals(code)) {
        function = null;
        function = compile.execute(text);
        code = text;
      }
      return function;
    }

    /**
     * Ends the call now, unless it has ended; true if this ended it. For the watchdog: the call is
     * marked ended here, on its thread, and only the close goes aside ({@link #closeAside}).
     */
    boolean end(Object token) {
      if (call.compareAndSet(token, ENDED)) {
        closeAside();
        return true;
      }
      return false;
    }

    /**
     * Said, with the mark of who ended the call ({@link #ENDED} or {@link #OUT_OF_ROOM}), when its
     * close is still waiting {@link #stillWaitingNanos} after it began; null between calls.
     */
    volatile java.util.function.Consumer<Object> stillWaiting;

    /** When {@link #closeAside} began (System.nanoTime). */
    volatile long endedAt;

    /** Whether {@link #stillWaiting} was said for this realm's ended call. */
    volatile boolean saidStillWaiting;

    private volatile boolean closeReturned;

    /**
     * Closes the realm on a platform thread of its own and returns at once. A close waits until the
     * script's thread has left the script, and a script inside a wait of the server (a store's
     * write or its lock, a turn on a shared thread) leaves only when that wait returns. Every
     * time limit and the memory watch's looks share the one watchdog thread, so a close there
     * would hold them all for as long. Platform, not virtual: scripts in a loop hold the shared
     * threads, and a close on a virtual thread would wait for one of them.
     *
     * <p>No pool and no cap. Only an ended call's realm is closed here, once (the call is marked
     * first, and a realm whose call was ended is not used again), so the closes waiting at once are
     * at most the realms whose script was ended and is still in a wait of the server: one per
     * worker of a JS Function node. A close that does not wait ends its thread within milliseconds.
     */
    void closeAside() {
      endedAt = System.nanoTime();
      ScheduledFuture<?> look = null;
      try {
        look =
            scripting
                .watchdog()
                .schedule(this::lookStillWaiting, stillWaitingNanos, TimeUnit.NANOSECONDS);
      } catch (java.util.concurrent.RejectedExecutionException e) {
        // the engine is being closed: nobody is left to tell
      }
      ScheduledFuture<?> said = look;
      Runnable close =
          () -> {
            try {
              close();
            } finally {
              closeReturned = true;
              if (said != null) {
                said.cancel(false);
              }
              closesAside.decrementAndGet();
            }
          };
      closeOnOwnThread(close);
    }

    private void lookStillWaiting() {
      java.util.function.Consumer<Object> say = stillWaiting;
      if (closeReturned || say == null) {
        return;
      }
      saidStillWaiting = true;
      say.accept(call.get());
    }

    /** Whether the memory watch ended the call. */
    boolean outOfRoom() {
      return call.get() == OUT_OF_ROOM;
    }

    void close() {
      closed = true;
      ScheduledFuture<?> look = idle;
      if (look != null) {
        look.cancel(false);
        IDLE_LOOKS.remove(look);
      }
      try {
        js.close(true);
      } catch (RuntimeException ignored) {
        // Already closed (by the watchdog, or with its engine).
      }
    }
  }

  /**
   * A realm's output or error stream: it writes to the stream of the message being handled, and
   * drops what comes between messages.
   */
  private static final class Redirect extends OutputStream {
    private volatile OutputStream to;

    void to(OutputStream stream) {
      to = stream;
    }

    @Override
    public void write(int b) throws java.io.IOException {
      OutputStream s = to;
      if (s != null) {
        s.write(b);
      }
    }

    @Override
    public void write(byte[] b, int off, int len) throws java.io.IOException {
      OutputStream s = to;
      if (s != null) {
        s.write(b, off, len);
      }
    }
  }

  /**
   * The heap the server held after its latest garbage collection, read from the collectors' own
   * figures only when a collection has happened since the last look.
   */
  static final class HeapAfterCollection {
    private static final java.util.List<java.lang.management.GarbageCollectorMXBean> COLLECTORS =
        java.lang.management.ManagementFactory.getGarbageCollectorMXBeans();
    private static final java.util.Set<String> HEAP_POOLS =
        java.lang.management.ManagementFactory.getMemoryPoolMXBeans().stream()
            .filter(p -> p.getType() == java.lang.management.MemoryType.HEAP)
            .map(java.lang.management.MemoryPoolMXBean::getName)
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
    private static final long MAX = Runtime.getRuntime().maxMemory();
    private static volatile long collections = -1;
    private static volatile long used;
    private static volatile boolean whole;

    /** Whether the heap after the latest collection is above the part of the largest heap. */
    static boolean above(double part) {
      return MAX > 0 && MAX != Long.MAX_VALUE && used() > part * MAX;
    }

    /** A figure a test sets in place of the collectors' own ({@link #given}). */
    record Figure(long used, boolean whole, long count) {}

    /**
     * The figures the memory watch sees, in place of the collectors', when set. A test seam: always
     * null in production (one volatile read per figure); it exists only so tests can set the heap's
     * figures and show each rule of the watch without depending on when the JVM collects.
     */
    static volatile Figure given;

    static long used() {
      Figure f = given;
      if (f != null) {
        return f.used();
      }
      long count = 0;
      for (var c : COLLECTORS) {
        count += Math.max(0, c.getCollectionCount());
      }
      if (count != collections) {
        long latest = -1;
        long total = 0;
        boolean all = false;
        for (var c : COLLECTORS) {
          if (c instanceof com.sun.management.GarbageCollectorMXBean g) {
            var info = g.getLastGcInfo();
            if (info != null && info.getEndTime() >= latest) {
              long sum = 0;
              for (var e : info.getMemoryUsageAfterGc().entrySet()) {
                if (HEAP_POOLS.contains(e.getKey())) {
                  sum += e.getValue().getUsed();
                }
              }
              latest = info.getEndTime();
              total = sum;
              all = wholeHeap(c.getName());
            }
          }
        }
        used = total;
        whole = all;
        collections = count;
      }
      return used;
    }

    /**
     * Whether the latest collection was of the whole heap: only then is {@link #used} what the heap
     * holds. After a collection of the young generation alone it also counts what the old
     * generation holds that is no longer used, until the old generation is collected.
     */
    static boolean whole() {
      Figure f = given;
      if (f != null) {
        return f.whole();
      }
      used();
      return whole;
    }

    /** How many collections there have been, as of the latest figure. */
    static long count() {
      Figure f = given;
      if (f != null) {
        return f.count();
      }
      used();
      return collections;
    }

    /** Whether the server runs on G1. */
    static boolean g1() {
      return COLLECTORS.stream().anyMatch(c -> c.getName().startsWith("G1 "));
    }

    /** The collectors of the whole heap (Serial, Parallel, G1 and ZGC name theirs so). */
    static boolean wholeHeap(String collector) {
      return collector.contains("MarkSweep") || collector.contains("Old") || collector.contains("Major");
    }
  }

  /**
   * The part of the largest heap that, held after a collection of the whole heap while a script
   * runs, ends the scripts that grew it ({@link MemoryWatch}). Measured on the smallest server (128 MB,
   * Serial): a Split of 40,000 parts holds up to 85% beside a fair script (stopped at 85%, never at
   * 87%), and eight scripts growing at once go from about 87% to running out within one full
   * collection (missed at 90%, caught at 87%), so 87%. G1 gives a growing array its space in whole
   * regions at once and needs more room left, so 85%.
   */
  static volatile double memoryBound = HeapAfterCollection.g1() ? 0.85 : 0.87;

  /**
   * When the heap is past {@link #memoryBound}, a script is ended only if the heap has grown by
   * this part of the largest heap since it began: from the least the heap held after a collection
   * while it ran. A script that did not grow the heap is never ended, however full the heap is.
   * Measured at 128 MB on 2 cores, quiet and loaded: a fair script beside a Split of 40,000 parts
   * had grown it by 11 to 16 MB when the heap passed the bound; scripts growing without bound by 34
   * MB or more (one that began while the ones ended before it were still being let go of) and
   * mostly by 90 MB or more. So a fifth: 25 MB at 128 MB, 51 MB at 256 MB.
   */
  static volatile double memoryGrowth = 0.2;

  /**
   * The memory watch asks for a collection of the whole heap at most this often, when a collection
   * of the young generation alone leaves the heap past {@link #memoryBound}.
   */
  static volatile long memoryCheckNanos = 1_000_000_000L;

  /**
   * Sooner than {@link #memoryCheckNanos} when a young figure has grown by this part of the largest
   * heap since the figure that made it ask the last time.
   */
  static volatile double memoryCheckGrowth = 0.05;

  /**
   * The longest a script the memory watch ended may go unreleased before the scripts that were
   * running before it can be ended on their growth again. Until it is let go of, what it holds may
   * still count in their growth; but a script ended on a heap in back-to-back full collections can
   * take seconds to leave (seen: 2.7 s, while six others each grew the heap by 106 MB of 128 MB and
   * ran it out). A let-go takes a few milliseconds on a quiet server.
   */
  static volatile long memoryPendingNanos = 200_000_000L;

  /** How long after the last ended script is let go of the memory watch asks for a collection. */
  static final long RELEASE_COLLECT_MILLIS = 20;

  /** How many looks in a row that find no script running end the memory watch's looks. */
  static final int MEMORY_IDLE_LOOKS = 20;

  /** How often the memory watch looks while a script runs. */
  static volatile long memoryLookMicros = 5_000;

  /**
   * The memory watch: while a script runs, it looks every few milliseconds at the heap the server
   * held after its latest garbage collection. Past {@link #memoryBound} of the largest heap, the
   * scripts running that grew the heap by {@link #memoryGrowth} since they began are ended as the
   * time limit ends one, before the heap runs out, whatever their time limit. What a script
   * allocates cannot be told apart per script (scripts run on virtual threads, which do not count
   * it), and would not tell either: an interpreter allocates much and keeps little; the growth of
   * the heap while it ran can, and it is what a script that grows without bound shows and a fair
   * one beside other work that fills the heap does not. One per server, on the watchdog's thread;
   * it looks only while a script runs.
   */
  static final class MemoryWatch {
    /** One running script: its realm and call, and when it began (System.nanoTime). */
    private static final class Running {
      private final Realm realm;
      private final Object token;
      private final long since;

      /** The least the heap held after a collection since it began. */
      private volatile long low;

      Running(Realm realm, Object token, long since, long low) {
        this.realm = realm;
        this.token = token;
        this.since = since;
        this.low = low;
      }

      Realm realm() {
        return realm;
      }

      Object token() {
        return token;
      }

      long since() {
        return since;
      }
    }

    /** When it last ended a script (System.nanoTime). */
    private volatile long lastEnd = System.nanoTime() - Long.MAX_VALUE / 2;

    /** When it ended a script while none it ended was waiting to be let go of (System.nanoTime). */
    private volatile long pendingSince = lastEnd;

    private final ScheduledThreadPoolExecutor watchdog;
    private final Set<Running> running = java.util.concurrent.ConcurrentHashMap.newKeySet();
    /**
     * Guards {@link #look} alone. Not {@code this}: a look holds {@code this} while it asks for a
     * collection of the whole heap, and a script starting then would wait for all of it in {@link
     * #watch} without giving back its share of the server's work. Never taken while holding {@code
     * this}, nor the other way round. {@link #look} is not volatile instead: {@link #idle} could
     * cancel the look while a starting script still saw it, and that script would run unwatched.
     */
    private final Object scheduling = new Object();

    private ScheduledFuture<?> look; // guarded by scheduling
    private int idleLooks; // the watchdog's thread only
    private final java.util.concurrent.atomic.AtomicInteger closing =
        new java.util.concurrent.atomic.AtomicInteger();

    /** Set once the server ignored an ask for a collection: young figures count as they are. */
    private volatile boolean askIgnored;

    /** Whether a collection of the whole heap has come since then (the watchdog's thread). */
    private volatile boolean wholeSinceEnded = true;

    /** The collections there had been when the last scripts it ended were let go of. */
    private volatile long endedAt = -1;

    /** How many scripts it ended (for tests). */
    final java.util.concurrent.atomic.AtomicLong ended = new java.util.concurrent.atomic.AtomicLong();

    /** The most the heap held after a collection of the whole heap while scripts ran (for tests). */
    final java.util.concurrent.atomic.AtomicLong peak = new java.util.concurrent.atomic.AtomicLong();

    /**
     * The most a script had grown the heap when the heap was past the bound, of the scripts not
     * ended (for tests).
     */
    final java.util.concurrent.atomic.AtomicLong keptGrowth = new java.util.concurrent.atomic.AtomicLong();

    /** How many collections of the whole heap it asked for (for tests). */
    final java.util.concurrent.atomic.AtomicLong checks = new java.util.concurrent.atomic.AtomicLong();

    /** When it last asked for one (System.nanoTime); only its own thread uses it. */
    private long checked = System.nanoTime() - Long.MAX_VALUE / 2;

    /** The figure that made it ask the last time; only its own thread uses it. */
    private long checkedUsed;

    /** Told of every collection, on the JVM's own thread, so a full heap is seen at once. */
    private final javax.management.NotificationListener collected =
        (notification, handback) -> {
          if (!running.isEmpty()) {
            look(false);
          }
        };

    MemoryWatch(ScheduledThreadPoolExecutor watchdog) {
      this.watchdog = watchdog;
      for (var c : java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()) {
        if (c instanceof javax.management.NotificationEmitter e) {
          e.addNotificationListener(collected, null, null);
        }
      }
    }

    /** Stops hearing of collections: the JVM's beans must not keep the plugin's classes. */
    void close() {
      for (var c : java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()) {
        if (c instanceof javax.management.NotificationEmitter e) {
          try {
            e.removeNotificationListener(collected);
          } catch (javax.management.ListenerNotFoundException ignored) {
            // not added
          }
        }
      }
    }

    /** How many scripts it watches now (for tests). */
    int runningCount() {
      return running.size();
    }

    /** Whether its looks are scheduled now (for tests). */
    boolean looking() {
      synchronized (scheduling) {
        return look != null;
      }
    }

    /** Whether {@code task} is its look (for tests). */
    boolean isLook(Object task) {
      synchronized (scheduling) {
        return task == look;
      }
    }

    /**
     * What the heap can give a script that starts now: from what the heap held after the latest
     * collection up to {@link #memoryBound} of the largest heap.
     */
    static long room() {
      long max = Runtime.getRuntime().maxMemory();
      if (max <= 0 || max == Long.MAX_VALUE) {
        return 0;
      }
      return Math.max(0, (long) (memoryBound * max) - HeapAfterCollection.used());
    }

    /** Watches the call's script from now until the returned task is run. */
    Runnable watch(Realm realm, Object token) {
      Running r = new Running(realm, token, System.nanoTime(), HeapAfterCollection.used());
      running.add(r);
      synchronized (scheduling) {
        if (look == null) {
          try {
            look =
                watchdog.scheduleWithFixedDelay(
                    this::look, memoryLookMicros, memoryLookMicros, TimeUnit.MICROSECONDS);
          } catch (RuntimeException e) {
            // the engine is being closed: nothing left to watch
          }
        }
      }
      return () -> running.remove(r);
    }

    /**
     * The looks stop after {@link #MEMORY_IDLE_LOOKS} in a row find no script running: a node
     * handling one message after another keeps one look going rather than one per message.
     */
    private void idle() {
      if (++idleLooks < MEMORY_IDLE_LOOKS) {
        return;
      }
      synchronized (scheduling) {
        if (running.isEmpty() && look != null) {
          look.cancel(false);
          look = null;
        }
      }
    }

    /** One look: ends the scripts running when the heap is too full. */
    private void look() {
      if (running.isEmpty()) {
        idle();
        return;
      }
      idleLooks = 0;
      look(true);
    }

    /**
     * Ends the scripts running when the heap is too full; {@code mayCollect}: it may ask for a
     * collection of the whole heap first (not when told of a collection).
     */
    private synchronized void look(boolean mayCollect) {
      long max = Runtime.getRuntime().maxMemory();
      long seen = lows();
      // an ended script not yet let go of, for no longer than memoryPendingNanos
      boolean pending = closing.get() > 0 && System.nanoTime() - pendingSince < memoryPendingNanos;
      if (HeapAfterCollection.whole() && !running.isEmpty()) {
        peak.accumulateAndGet(seen, Math::max);
      }
      if (max <= 0
          || max == Long.MAX_VALUE
          || (pending && !begunSinceLastEnd()) // the figure is from before they ended
          || HeapAfterCollection.count() <= endedAt // nor is it newer than they are
          || HeapAfterCollection.used() <= memoryBound * max) {
        return;
      }
      if (!HeapAfterCollection.whole() && askIgnored && endedAt >= 0 && !wholeSinceEnded) {
        // what the last ended scripts held still counts in a young figure until the old
        // generation is collected, which a server that ignores the ask does only when it must
        return;
      }
      if (HeapAfterCollection.whole()) {
        wholeSinceEnded = true;
      }
      if (!HeapAfterCollection.whole() && !askIgnored) {
        if (!mayCollect) {
          return;
        }
        // After a young collection the figure counts what the old generation no longer uses too
        // (ordinary work, such as a large Split, takes it past the bound): one collection of the
        // whole heap says what it holds, at most once per memoryCheckNanos.
        long now = System.nanoTime();
        long young = HeapAfterCollection.used();
        if (!askNow(now - checked, young - checkedUsed, max)) {
          return;
        }
        checked = now;
        checkedUsed = young;
        collect();
        if (!askIgnored
            && (!HeapAfterCollection.whole() || HeapAfterCollection.used() <= memoryBound * max)) {
          return;
        }
      }
      // All at once: ended one at a time, the others go on filling the heap while the first
      // unwinds.
      long used = lows();
      long grown = (long) (memoryGrowth * max);
      List<Running> end = new ArrayList<>();
      for (Running r : running) {
        if (pending && r.since() - lastEnd <= 0) {
          continue; // what the ones it ended hold may still count in its growth
        }
        if (used - r.low >= grown) {
          end.add(r);
        } else {
          keptGrowth.accumulateAndGet(used - r.low, Math::max);
        }
      }
      for (Running r : end) {
        end(r);
      }
    }

    /**
     * Whether to ask for a collection of the whole heap, given the time since the last ask and how
     * much the young figure has grown since the figure that made it ask: once per {@link
     * #memoryCheckNanos}, or sooner once it has grown by {@link #memoryCheckGrowth} of the largest
     * heap (a heap filling fast would run out between two asks a second apart).
     */
    static boolean askNow(long sinceNanos, long grownBytes, long max) {
      return sinceNanos >= memoryCheckNanos || grownBytes >= memoryCheckGrowth * max;
    }

    /** Lowers each running script's {@link Running#low} to the latest figure; returns that figure. */
    private long lows() {
      long used = HeapAfterCollection.used();
      for (Running r : running) {
        if (used < r.low) {
          r.low = used;
        }
      }
      return used;
    }

    /** Whether a script running now began after the last one it ended. */
    private boolean begunSinceLastEnd() {
      for (Running r : running) {
        if (r.since() - lastEnd > 0) {
          return true;
        }
      }
      return false;
    }

    /**
     * Ends the script without waiting for it: closing a realm waits until its thread has left the
     * script, which takes a while on a full heap, and the others must be ended meanwhile. Until the
     * node has let go of each ({@link #released}), the watch ends only scripts that began after it
     * (what the ended ones hold may count in the growth of the others), for at most {@link
     * #memoryPendingNanos} from the first of them not yet let go of. The close goes aside ({@link
     * Realm#closeAside}) on a platform thread: scripts run on virtual threads, and a script in a
     * loop never gives its carrier back, so on a server with few cores a close on a virtual thread
     * would wait behind the very scripts it is to end while they fill the heap.
     */
    private void end(Running r) {
      if (!r.realm().call.compareAndSet(r.token(), Realm.OUT_OF_ROOM)) {
        return; // it ended meanwhile
      }
      running.remove(r);
      lastEnd = System.nanoTime();
      ended.incrementAndGet();
      if (closing.incrementAndGet() == 1) {
        pendingSince = lastEnd;
      }
      r.realm().closeAside();
    }

    /**
     * Called by the node once it has let go of a realm the watch ended. When the last one is let
     * go, only a collection from then on says what the heap holds: one is asked for, and on a
     * server that ignores the ask, the next one it makes counts.
     */
    void released() {
      synchronized (closing) {
        if (closing.get() == 1) {
          endedAt = HeapAfterCollection.count();
          wholeSinceEnded = false;
          try {
            // on the watchdog's thread, once the node's handler has returned
            watchdog.schedule(this::collect, RELEASE_COLLECT_MILLIS, TimeUnit.MILLISECONDS);
          } catch (RuntimeException e) {
            // the engine is being closed
          }
        }
        closing.decrementAndGet();
      }
    }

    /**
     * One collection of the whole heap. A server that ignores the ask (-XX:+DisableExplicitGC)
     * makes no collection: from then on the watch takes the figure of any collection as it is.
     */
    private void collect() {
      long before = HeapAfterCollection.count();
      Runnable instead = memoryCollect;
      if (instead != null) {
        instead.run();
      } else {
        System.gc();
      }
      checks.incrementAndGet();
      if (HeapAfterCollection.count() == before) {
        askIgnored = true;
      }
    }
  }

  /**
   * {@code e} as the cause of the node's error, or null when the script made big blocks: a script's
   * failure keeps its frames, and so its blocks, reachable while it is kept (seen at 512 MB: four
   * blocks of 100 MB still live after a full collection while the error was on its way out), and
   * the blocks' lease is given back once the handler is done. A lease given back while its blocks
   * are still reachable lets the server give the room again at once, to a reservation waiting for
   * it, and the heap runs out.
   */
  private static Throwable blocksKept(Throwable e) {
    return LargeBlocks.LEASE.get() == null ? e : null;
  }

  /**
   * This worker's realm, taken for one call ({@code token}): the idle release can no longer close
   * it until the call gives it back. A new one when there is none, when it cannot serve this
   * message (another engine, another time zone) or when the idle release took it first; a new one
   * is the call's from the start, before the release can look at it, and counts as used from then.
   */
  private Realm claim(Scripting scripting, java.time.ZoneId zone, Object token) {
    Realm r = realm.get();
    if (r != null
        && r.scripting == scripting
        && r.zone.equals(zone)
        && r.call.compareAndSet(null, token)) {
      r.used = System.nanoTime();
      return r;
    }
    if (r != null) {
      r.close(); // another engine or time zone, or closed by the idle release
    }
    if (!endPathWarm) {
      // the warm-up was cut short: the end path is warmed here, once, before the script's time
      // limit starts
      try {
        new Realm(scripting, zone).endOnce();
        endPathWarmedOnClaim.incrementAndGet();
      } catch (RuntimeException e) {
        // too slow or the engine is closing: the next new realm tries again
      }
    }
    r = new Realm(scripting, zone);
    r.call.set(token); // nobody else has seen it yet
    r.used = System.nanoTime();
    realm.set(r);
    idleCheck(r, realmIdleMillis);
    Runnable slow = realmKept;
    if (slow != null) {
      slow.run();
    }
    return r;
  }

  /**
   * Looks at the realm after {@code delayMillis} on the watchdog's thread: one that no call holds
   * and that no message has used for {@link #realmIdleMillis} is closed and let go; otherwise the
   * look comes again when it could be idle. The realm is taken for the close as a call takes it
   * ({@link Realm#call}), so a message and the release never both have it.
   */
  private void idleCheck(Realm r, long delayMillis) {
    if (r.closed) {
      return;
    }
    var self = new java.util.concurrent.atomic.AtomicReference<ScheduledFuture<?>>();
    try {
      ScheduledFuture<?> look =
          r.scripting
              .watchdog()
              .schedule(
                  () -> {
                    try {
                      idleLook(r);
                    } finally {
                      ScheduledFuture<?> me = self.get();
                      if (me != null) {
                        IDLE_LOOKS.remove(me);
                      }
                    }
                  },
                  delayMillis,
                  TimeUnit.MILLISECONDS);
      self.set(look);
      IDLE_LOOKS.add(look);
      if (look.isDone()) {
        IDLE_LOOKS.remove(look); // it ran already
      }
      r.idle = look;
      if (r.closed && look.cancel(false)) {
        IDLE_LOOKS.remove(look); // closed meanwhile
      }
    } catch (java.util.concurrent.RejectedExecutionException e) {
      // The engine is gone: so is the realm.
    }
  }

  private void idleLook(Realm r) {
    if (r.closed) {
      return;
    }
    long idleFor = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - r.used);
    long idle = realmIdleMillis;
    if (idleFor < idle || r.call.get() != null) {
      idleCheck(r, Math.max(1, idle - idleFor));
    } else if (r.call.compareAndSet(null, Realm.ENDED)) {
      realm.compareAndSet(r, null);
      r.close();
    }
  }

  /** Whether this instance holds a realm now (for tests). */
  boolean hasRealm() {
    return realm.get() != null;
  }

  /** Closes this worker's realm, if it has one. */
  private void dropRealm() {
    Realm r = realm.getAndSet(null);
    if (r != null) {
      r.close();
    }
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

    // Reserved before any copy of the message is made.
    JsonSize size = JsonSize.of(view);
    if (size.chars() > MAX_JSON_CHARS) {
      throw new NodeError(tooLarge("The message", size.chars()));
    }
    long need = workingMemory(size);
    // the namespace variables, if the script names them: read whole as JSON text and parsed in the
    // realm on first use, so reserved with the message
    JsonNode namespaceVars = READS_VARS.matcher(code).find() ? in.namespaceVariables() : null;
    if (namespaceVars != null) {
      need += workingMemory(JsonSize.of(namespaceVars));
    }
    MemoryLease lease;
    try {
      // holding nothing yet, so it may wait for room
      lease = WorkWait.reserve(host.memory(), need, MEMORY_HINT);
    } catch (Overloaded e) {
      throw new NodeError(
          "JS Function cannot run the script on this message: the message is "
              + Sizes.count(size.chars())
              + " characters of JSON and needs "
              + Sizes.words(need)
              + " of working memory. "
              + e.getMessage(),
          e);
    }
    try {
      // Not closed on a result: the engine copies the result under it after the handler returns,
      // and the server gives it back then.
      return run(in, host, scripting, view, lease, code, limit, outputNames);
    } catch (NodeError | RuntimeException | Error e) {
      lease.close();
      throw e;
    }
  }

  /**
   * Says that a script ended by the time limit or the memory watch is still in a wait of the server
   * ({@link Realm#stillWaiting}): once in the node log, and once in the server log with where the
   * script's thread waits. On the watchdog's thread.
   */
  private static void stillWaiting(
      NodeHost<Config> host, String messageId, long limit, Object by, Thread caller) {
    String ended =
        by == Realm.OUT_OF_ROOM
            ? "was stopped because the server ran short of memory"
            : "passed its time limit of " + limit + " ms";
    String words =
        stillWaitingWords(messageId, ended, TimeUnit.NANOSECONDS.toSeconds(stillWaitingNanos));
    try {
      host.log().warn(words);
    } catch (RuntimeException e) {
      // the node was stopped meanwhile: the server log below still says it
    }
    StringBuilder where = new StringBuilder(words).append(" The script's thread waits at:");
    for (StackTraceElement f : caller.getStackTrace()) {
      where.append("\n\tat ").append(f);
    }
    SERVER_LOG.log(System.Logger.Level.WARNING, where.toString());
  }

  /** The words of an ended call, with {@link #lateWords} when the node said its end was late. */
  private static String late(Realm r, String words) {
    if (!r.saidStillWaiting) {
      return words;
    }
    long seconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - r.endedAt);
    return (words.endsWith(".") ? words : words + ".") + " " + lateWords(seconds);
  }

  private Outputs run(
      Message in,
      NodeHost<Config> host,
      Scripting scripting,
      ObjectNode view,
      MemoryLease lease,
      String code,
      long limit,
      List<String> outputNames)
      throws NodeError {
    // A different random mark for every message, which the script never sees: stored data
    // cannot be mistaken for a refusal.
    String refusal = java.util.UUID.randomUUID() + ":";
    ProxyExecutable hop = args -> hopLookup(in, args[0].asString(), args[1].asString(), refusal);
    ProxyExecutable ctx = args -> contextCall(host, args, refusal);
    ScriptStores stores = new ScriptStores(host, lease, refusal);
    ProxyExecutable st = stores::call;
    ScriptFlowLogs flowLogs = new ScriptFlowLogs(host, refusal);
    java.util.function.Consumer<Object> made = flowLogsMade;
    if (made != null) made.accept(flowLogs);
    ProxyExecutable fl = flowLogs::call;
    ScriptOutput output = new ScriptOutput(host.log());
    ProxyExecutable log =
        args -> {
          output.line(args[0].asString(), args[1].asString());
          return null;
        };

    String text;
    try {
      text = capped(jsonText(view), "The message");
    } catch (TooLarge e) {
      throw new NodeError(e.getMessage(), e);
    }
    // The script takes the message's text once, to parse it: neither side holds it afterwards, so
    // it is let go before the script builds its result.
    String shape = names(view, text);
    java.util.concurrent.atomic.AtomicReference<String> handed = new java.util.concurrent.atomic.AtomicReference<>(text);
    text = null;
    ProxyExecutable msg = args -> handed.getAndSet(null);
    Returned back;
    Object token = new Object();
    Realm r;
    try {
      // Made before the time limit starts: a new realm is not the script's time.
      r = claim(scripting, host.timeZone(), token);
    } catch (StartTooSlow e) {
      dropRealm();
      throw new NodeError(e.getMessage(), e);
    } catch (PolyglotException | IllegalStateException e) {
      dropRealm();
      throw new NodeError("The script could not run: " + Why.of(e), e);
    }
    // Compiling the node's code is not the script's time either: it has the realm's bound.
    long startBound = realmStartMillis;
    ScheduledFuture<?> startCut =
        scripting
            .watchdog()
            .schedule(
                () -> {
                  if (r.end(token)) {
                    startsCut.incrementAndGet();
                  }
                },
                startBound,
                TimeUnit.MILLISECONDS);
    TimeLimit cut = null;
    boolean started = false;
    boolean keep = false;
    Runnable unwatch = () -> {};
    long room = MemoryWatch.room();
    try {
      r.out.to(output.stream("info"));
      r.err.to(output.stream("warn"));
      Value function = r.function(code);
      Runnable slowCompile = codeCompiled;
      if (slowCompile != null) {
        slowCompile.run();
      }
      startCut.cancel(false);
      if (r.call.get() == Realm.ENDED) {
        throw new NodeError(startWords(startBound));
      }
      // The time limit: the script's own run, from here, leaving out the time the server holds
      // it up in line (asked for after the clock is read, as every look reads them)
      long runFrom = System.nanoTime();
      java.util.function.Supplier<java.time.Duration> heldUp = TimeHeldUp.of(host);
      Thread caller = Thread.currentThread();
      r.saidStillWaiting = false;
      r.stillWaiting = by -> stillWaiting(host, in.id(), limit, by, caller);
      cut = new TimeLimit(r, token, scripting.watchdog(), runFrom, limit, heldUp);
      cut.start();
      unwatch = scripting.memory().watch(r, token);
      started = true;
      // a large block the script makes is asked of the node's working memory first (LargeBlocks),
      // waiting for room no longer than the time limit leaves
      LargeBlocks.MEMORY.set(host.memory());
      LargeBlocks.DEADLINE.set(runFrom + TimeUnit.MILLISECONDS.toNanos(limit));
      LargeBlocks.HELD_UP.set(heldUp);
      long bigArrays = bigArraysBytes(host.config());
      if (bigArrays > 0) LargeBlocks.LIMIT.set(bigArrays);
      try {
        back = returned(r.run.execute(function, msg, hop, ctx, log, refusal, shape, st, fl), refusal);
      } catch (PolyglotException e) {
        // a stop or reset ended the wait for room of a big block: the server's to handle. Not when
        // the memory watch or the time limit ended the script during that wait: closing the realm
        // interrupts the waiting thread, and the server's wait then says it was cancelled, which it
        // was not; the script gets the watch's or the time limit's words below
        com.modcron.node.WaitCancelled cancelled = LargeBlocks.CANCELLED.get();
        if (cancelled != null && !r.outOfRoom() && r.call.get() != Realm.ENDED) {
          throw cancelled;
        }
        throw e;
      } finally {
        LargeBlocks.MEMORY.remove();
        LargeBlocks.LIMIT.remove();
        LargeBlocks.DEADLINE.remove();
        LargeBlocks.HELD_UP.remove();
        // the big blocks' lease is given back in the last finally below, once the script's
        // failure is let go of (blocksKept)
      }
      keep = true;
    } catch (TooLarge e) {
      keep = FREEZE; // refused in words: nothing ran, or the script has returned
      throw new NodeError(e.getMessage(), e);
    } catch (PolyglotException e) {
      if (r.outOfRoom()) {
        // no cause: it would keep what the script held
        throw new NodeError(late(r, memoryWords(room)));
      }
      if (r.call.get() == Realm.ENDED) {
        if (!started) {
          throw new NodeError(startWords(startBound), blocksKept(e));
        }
        throw new NodeError(
            late(r, "The script ran longer than the time limit of " + limit + " ms"));
      }
      if (e.isCancelled() || e.isInterrupted()) {
        throw new NodeError(closedWords());
      }
      if (e.isHostException() && e.asHostException() instanceof TooLarge big) {
        keep = FREEZE;
        throw new NodeError(big.getMessage(), big);
      }
      // The script's own throw (or a syntax error) keeps the realm: frozen, it cannot hold
      // anything the script left. Anything else (the engine's own failure, a stack or heap
      // exhausted) makes a new one.
      boolean own = e.isGuestException() && !e.isInternalError() && !e.isResourceExhausted();
      keep = own && FREEZE;
      if (e.isSyntaxError()) {
        throw new NodeError("Syntax error in the script: " + e.getMessage(), blocksKept(e));
      }
      if (e.isGuestException()) {
        // the plain name "Error" says nothing: a throw new Error('x') reads "x"; any other name stays
        String why = Why.of(e);
        if (why.startsWith("Error: ")) why = why.substring("Error: ".length());
        // an Error with no message is only its name: nothing follows the colon
        throw new NodeError(
            why.equals("Error") ? "The script failed." : "The script failed: " + why, blocksKept(e));
      }
      throw new NodeError("The script could not run: " + Why.of(e), blocksKept(e));
    } catch (IllegalStateException e) {
      // The realm was closed while the script was between steps: by the watchdog (the time
      // limit), or by something else, which must not be called the time limit.
      if (r.outOfRoom()) {
        // no cause: it would keep what the script held
        throw new NodeError(late(r, memoryWords(room)));
      }
      if (r.call.get() == Realm.ENDED) {
        if (!started) {
          throw new NodeError(startWords(startBound), e);
        }
        throw new NodeError(
            late(r, "The script ran longer than the time limit of " + limit + " ms"), e);
      }
      throw new NodeError(closedWords(), e);
    } finally {
      r.stillWaiting = null; // back: nothing more to say
      // the script's big blocks: no longer reachable from here (blocksKept), so their lease goes
      LargeBlocks.handlerReturned();
      startCut.cancel(false);
      if (cut != null) {
        cut.cancel();
      }
      unwatch.run();
      // Ended by the watchdog unless this call is still the realm's own.
      r.used = System.nanoTime();
      boolean ended = !r.call.compareAndSet(token, null);
      r.out.to(null);
      r.err.to(null);
      output.close();
      r.handled++;
      if (!keep
          || ended
          || stopped
          || r.handled >= realmMessages
          || (r.handled >= heapRealmMessages && HeapAfterCollection.above(heapBound))) {
        // A forced close, a failure that is not the script's own throw, the node stopping, the
        // realm's message count or a full heap: the next message gets a new realm.
        realm.compareAndSet(r, null);
        r.close();
      }
      if (r.outOfRoom()) {
        Runnable releasing = memoryReleasing;
        if (releasing != null) {
          releasing.run();
        }
        scripting.memory().released(); // let go of: what it held can be collected now
      }
    }
    if (back == null) {
      return Outputs.none();
    }
    String json = back.json();
    // what the message given held is held still: only the rest is asked for
    long more = Math.max(0, held(back) - lease.bytes());
    if (more > 0) {
      try {
        lease.grow(more); // holding already: never waits
      } catch (Overloaded e) {
        throw new NodeError(
            "The script ran (any context it changed stays changed), but the message it returned is"
                + " too big for the server's working memory now: it is "
                + Sizes.count(back.chars())
                + " characters of JSON, and reading it and the engine's copies of it need "
                + Sizes.words(more)
                + " more than the message given to it. "
                + e.getMessage()
                + " "
                + MEMORY_HINT,
            e);
      }
    }
    JsonNode returned;
    try {
      returned = putBack(JSON.readTree(json), refusal, back.apart());
    } catch (RuntimeException e) {
      if (Json.isTooDeep(e)) {
        throw new NodeError("The script returned JSON " + Json.TOO_DEEP_TEXT, e);
      }
      throw new NodeError("The script returned something that is not JSON", e);
    }
    return toOutputs(in, returned, outputNames, new Restorer(host.log()));
  }

  /**
   * From this many characters of message text a message's property names are met first in its
   * shape ({@link #names}). Below it a new name may keep the text of the message it came in, at
   * most this many characters a name, and the engine lets those go as it meets other names: 100,000
   * messages of 10 KiB, each with a new name, stayed within 17 MiB at 128 MB.
   */
  static final int NAMES_FROM = 64 * 1024;

  /**
   * The message's shape: the same JSON with every text empty and every number 0 (or 0.5), and of
   * the elements of a list one of each shape, so the same property names in the same order and
   * nesting, in a text the size of its names. Null for a small message.
   */
  static String names(JsonNode view, String text) {
    if (text.length() < NAMES_FROM) {
      return null;
    }
    return emptied(view).toString();
  }

  private static JsonNode emptied(JsonNode v) {
    if (v.isObject()) {
      ObjectNode o = JSON.createObjectNode();
      for (var e : v.properties()) {
        o.set(e.getKey(), emptied(e.getValue()));
      }
      return o;
    }
    if (v.isArray()) {
      // one element of each shape: the elements of a list of records mostly share theirs
      ArrayNode a = JSON.createArrayNode();
      Set<String> seen = new java.util.HashSet<>();
      StringBuilder key = new StringBuilder();
      for (JsonNode x : v) {
        key.setLength(0);
        shape(x, key);
        if (seen.add(key.toString())) {
          a.add(emptied(x));
        }
      }
      return a;
    }
    if (v.isString()) {
      return JSON.getNodeFactory().textNode("");
    }
    if (v.isIntegralNumber()) {
      return JSON.getNodeFactory().numberNode(0);
    }
    if (v.isNumber()) {
      return JSON.getNodeFactory().numberNode(0.5);
    }
    return v;
  }

  /** A value's shape as text: its property names and kinds, in order and nesting, no values. */
  private static void shape(JsonNode v, StringBuilder to) {
    if (v.isObject()) {
      to.append('{');
      for (var e : v.properties()) {
        to.append(e.getKey()).append(':');
        shape(e.getValue(), to);
        to.append(',');
      }
      to.append('}');
    } else if (v.isArray()) {
      to.append('[');
      for (JsonNode x : v) {
        shape(x, to);
        to.append(',');
      }
      to.append(']');
    } else {
      to.append(v.isString() ? 's' : v.isIntegralNumber() ? 'i' : v.isNumber() ? 'd' : v.isBoolean() ? 'b' : 'n');
    }
  }

  /** Words for a script whose realm was closed under it by anything but the time limit. */
  private String closedWords() {
    return stopped
        ? "The script was stopped: the node stopped while it ran."
        : "The script could not run: its JavaScript realm was closed while the message was being"
            + " handled (not by the time limit).";
  }

  private static Outputs toOutputs(
      Message in, JsonNode returned, List<String> outputNames, Restorer restorer) throws NodeError {
    if (returned.isArray()) {
      List<Outputs.Emission> emissions = new ArrayList<>();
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
        emissions.add(new Outputs.Emission(name, toMessage(in, pair.get(1), restorer)));
      }
      return emissions.isEmpty() ? Outputs.none() : Outputs.toAllAsRoomAllows(emissions);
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
        if (readsSecret(arg)) return refusal + "Error:" + NO_SECRETS;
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

  /** The words for a script's read of a secret: scripts never get one (Native Function may). */
  static final String NO_SECRETS = "A script cannot read secrets: use them in a node's fields.";

  /** Whether the path, parsed, reads a secret; a path that is not valid says so where it is read. */
  private static boolean readsSecret(String path) {
    try {
      return path != null && com.modcron.node.Path.parse(path).isSecret();
    } catch (IllegalArgumentException e) {
      return false;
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

  /**
   * The draft check's warnings for each store the code names in a literal {@code store('x')} that
   * the Stores field does not list: a warning, since such a script fails when it runs, and never an
   * error, since the deploy may go ahead (a name may be built at run time, or listed later).
   */
  static List<Problem> unlistedStores(String code, List<String> listed) {
    Set<String> have = new java.util.HashSet<>();
    if (listed != null) {
      for (String s : listed) {
        if (s != null) have.add(s.strip());
      }
    }
    List<String> missing = new ArrayList<>();
    for (String name : UndeclaredAssignments.storeLiterals(code)) {
      if (!have.contains(name)) missing.add(name);
    }
    List<Problem> out = new ArrayList<>();
    for (int k = 0; k < missing.size(); k++) {
      if (k == MAX_UNDECLARED_WARNINGS) {
        int more = missing.size() - k;
        out.add(
            Problem.warning(
                "stores",
                more
                    + (more == 1 ? " more store" : " more stores")
                    + " the code names that the Stores list does not have."));
        break;
      }
      out.add(Problem.warning("stores", unlistedWords(missing.get(k))));
    }
    return out;
  }

  /** The draft check's words for a store the code names that the Stores list does not have. */
  static String unlistedWords(String name) {
    return "The code uses store('"
        + name
        + "'), but store '"
        + name
        + "' is not in this node's Stores list: add it there, or the script gets"
        + " StoreUnavailable when it runs.";
  }

  /**
   * The draft check's warnings for each log the code names in a literal {@code flowLog('x')} that
   * the Logs field does not list: a warning, as for stores, since the deploy may go ahead.
   */
  static List<Problem> unlistedFlowLogs(String code, List<String> listed) {
    Set<String> have = new java.util.HashSet<>();
    if (listed != null) {
      for (String s : listed) {
        if (s != null) have.add(s.strip());
      }
    }
    List<String> missing = new ArrayList<>();
    for (String name : UndeclaredAssignments.callLiterals(code, "flowLog")) {
      if (!have.contains(name)) missing.add(name);
    }
    List<Problem> out = new ArrayList<>();
    for (int k = 0; k < missing.size(); k++) {
      if (k == MAX_UNDECLARED_WARNINGS) {
        int more = missing.size() - k;
        out.add(
            Problem.warning(
                "flowLogs",
                more
                    + (more == 1 ? " more log" : " more logs")
                    + " the code names that the Logs list does not have."));
        break;
      }
      out.add(Problem.warning("flowLogs", unlistedFlowLogWords(missing.get(k))));
    }
    return out;
  }

  /** The draft check's words for a log the code names that the Logs list does not have. */
  static String unlistedFlowLogWords(String name) {
    return "Add log '"
        + name
        + "' to this node's Logs list: the code uses flowLog('"
        + name
        + "'), or the script gets FlowLogUnavailable when it runs.";
  }

  /** At most this many names are warned about, then one warning counts the rest. */
  static final int MAX_UNDECLARED_WARNINGS = 5;

  /**
   * The draft check's warnings for names the code assigns without declaring them, in the words the
   * script gets at run time.
   */
  static List<Problem> undeclared(List<String> names, List<String> builtIns, Set<String> globals) {
    List<Problem> out = new ArrayList<>();
    List<String> all = new ArrayList<>(names);
    all.addAll(builtIns);
    for (int k = 0; k < all.size(); k++) {
      String name = all.get(k);
      if (out.size() == MAX_UNDECLARED_WARNINGS) {
        int more = all.size() - MAX_UNDECLARED_WARNINGS;
        out.add(
            Problem.warning(
                "code",
                more
                    + (more == 1 ? " more assignment" : " more assignments")
                    + " to an undeclared name or a built-in."));
        break;
      }
      if (k >= names.size()) {
        out.add(Problem.warning("code", builtInWords(name)));
        continue;
      }
      out.add(
          Problem.warning(
              "code",
              globals.contains(name)
                  ? "`"
                      + name
                      + "` is a global, and globals cannot be changed: write `let "
                      + name
                      + " = …` for a variable of your own."
                      + KEEP_HINT
                  : "`" + name + "` is not declared: write `let " + name + " = …`." + KEEP_HINT));
    }
    return out;
  }

  /** What a write to a built-in gets, in the draft check and at run time in strict mode. */
  static String builtInWords(String path) {
    return "`"
        + path
        + " = …` changes a built-in, and built-ins cannot be changed: the assignment is ignored"
        + " (an error in strict mode). Use a function or a variable of your own instead."
        + KEEP_HINT;
  }

  private static final String KEEP_HINT =
      " (To keep a value between messages use context.flow or context.node.)";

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
                    // aside: the parser stops for no cancel, so the close waits until the parse is
                    // done, and the time limits of running scripts must not wait for it
                    closeOnOwnThread(
                        () -> {
                          try {
                            js.close(true);
                          } catch (RuntimeException e) {
                            // already closed by the check itself
                          } finally {
                            closesAside.decrementAndGet();
                          }
                        });
                  },
                  checkLimitMillis,
                  TimeUnit.MILLISECONDS);
      try {
        // The Function constructor only parses the body; it never runs it. Code that tries to
        // break out of the function body is a syntax error here, as it is at run time.
        js.getBindings("js")
            .getMember("Function")
            .newInstance("message", "context", "log", config.code());
        problems.addAll(unlistedStores(config.code(), config.stores()));
        problems.addAll(unlistedFlowLogs(config.code(), config.flowLogs()));
        if (FREEZE) {
          Set<String> globals = new java.util.HashSet<>();
          Value names = js.eval("js", "Object.getOwnPropertyNames(globalThis)");
          for (long i = 0; i < names.getArraySize(); i++) {
            globals.add(names.getArrayElement(i).asString());
          }
          globals.addAll(
              Set.of("console", "print", "printErr", "store", "flowLog", "vars", "secrets"));
          problems.addAll(
              undeclared(
                  UndeclaredAssignments.in(config.code(), globals),
                  UndeclaredAssignments.builtInWrites(config.code(), globals),
                  globals));
        }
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
    if (config.bigArraysMb() != null && config.bigArraysMb() < 0) {
      problems.add(Problem.error("bigArraysMb", "The limit for big arrays and buffers is 0 (no limit) or more."));
    }
    if (config.timeoutMillis() != null && config.timeoutMillis() < 1) {
      problems.add(Problem.error("timeoutMillis", "The script time limit is at least 1 millisecond."));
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

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.script();
  }
}
