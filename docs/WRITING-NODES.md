# Writing node types for Modcron

A practical guide, written from building the standard nodes (`modcron-nodes`) and the Microsoft 365 plugin (`modcron-nodes-microsoft`) against the Node API (`com.modcron.node`; its specification, with that of paths, is in Modcron's core repository, which is not public yet). Every example is from a node that exists; the file is named so you can read the whole thing.

Words follow Modcron's glossary: a **node** is of a **node type**; a **trigger** has no inbox, a **processing node** has; a failed message leaves by the **error output**; shared settings are a **service**.

**Status:** the Node API is provisional. Everything here is in the API and was used by the nodes in this repo and `modcron-nodes-microsoft`; the sections on waiting, the inbox and services were checked on a real server.

## 1. The smallest node: one class

A node type is a public class with a public no-argument constructor, an annotation that describes it, and a config record. This is Delay without its path mode:

```java
@NodeType(id = "delay", name = "Delay", category = "flow-control", icon = "clock-pause",
    simulateSafe = true,
    description = "Delays each message, then passes it on unchanged by 'out'. ...")
public class Delay implements ProcessNode<Delay.Config> {

  public record Config(
      @Field(label = "Seconds", kind = FieldKind.NUMBER, defaultValue = "1",
             help = "How long to delay each message, in seconds. Fractions are allowed.")
          Double seconds) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    double seconds = host.config().seconds() == null ? 1 : host.config().seconds();
    if (seconds < 0) throw new NodeError("A delay cannot be negative: " + seconds);
    host.sleep(Duration.ofMillis((long) (seconds * 1000)));
    return Outputs.to("out", in);
  }
}
```

Rules that bite:

- **Name the interface on the concrete class** (`implements ProcessNode<Delay.Config>`). The engine finds the config type from that; a generic base class that implements the interface gives `NoConfig` and the node shows no fields. (Fixed in the engine since: a generic base class works, and a config type that cannot be found fails the load with the class named. Naming it on the concrete class is still the clearest.)
- **The id is permanent**: it is stored in every saved configuration. `[a-z][a-z0-9-]*`.
- **Handle nulls yourself.** `defaultValue` fills the form and the engine's binder, but a config can arrive with a field missing, and your unit tests build the record by hand. Every node here starts with `x == null ? default : x`.
- **The description is documentation and a contract.** The UI's Help tab is generated from it. In this repo every description says exactly what goes to the error output, and says "safe to simulate" or "not safe to simulate". A catalogue test (`CatalogueTest`) checks that every node type has a description, an icon and help on every field.
- **Icons are Tabler outline names** (`mail`, `world-upload`, `clock-pause`).
- **`category`** is the id of the palette group the type is listed under. The built-in groups, in palette order, are `basics`, `flow-control`, `code`, `data`, `files`, `web`, `network`, `security`, `stores` and `modcron-server`; there is no group for triggers or for outputs: a type is listed in the group of its subject, and the server puts inputs first and outputs last. It works the part out itself (`palettePart`: `input` for a trigger, `output` for a type with no outputs, otherwise `process`); a type whose job is to send the message somewhere else but that also passes it on declares `palettePart = PalettePart.OUTPUT`. A small plugin with one purpose joins the built-in group of its subject (a QR or XLSX node in `data`, an S3 or FTP node in `files`, an RSS node in `web`). A plugin that brings a subject of its own, a family of nodes, uses its own category (`microsoft-365`), which the palette lists after the built-in groups. Either way, the plugin's triggers sit in the same group as its other types.
- **Label your own category once per plugin** with `@NodeCategory(id = "microsoft-365", label = "Microsoft 365")`, in the plugin's `package-info.java` (the annotation processor indexes it; `<proc>full</proc>` needed). Without it the label is made from the id (`whatsapp` → "Whatsapp"). Built-in categories cannot be relabelled. Rules: `docs/spec/node-api.md`, "Palette categories".
- **`shortName`** (optional) is a shorter name for tight places such as the canvas.

## 2. Config records, field kinds, groups and show-when

The config is a Java record; its components with `@Field` are the schema. `FieldKind.AUTO` picks from the Java type (String → TEXT, numbers → NUMBER, Boolean → BOOLEAN, `List<String>` → LIST, `List<record>` → ROWS, `Map<String,String>` → KEY_VALUE, `JsonNode` → JSON, a nested record → GROUP). The kinds this repo uses:

| Kind | Used for | Example |
|---|---|---|
| `TEXT`, `MULTILINE` | strings, bodies | HTTP Request `body` |
| `NUMBER` | numbers (plain seconds, counts) | Batch `size` |
| `BOOLEAN` | switches | DNS `nxdomainIsError` |
| `SELECT` + `options` | operation, mode | every Microsoft node's `operation` |
| `PATH` | where in the message | Split `sourcePath` |
| `SECRET` | the *name* of a secret; read with `host.secret(name)` | HTTP Request `bearerSecret` |
| `LIST` | list of plain values | Mail `to`, `attach` |
| `KEY_VALUE` | headers, query | Graph Request `headers` |
| `ROWS` | list of records | Change `set` |
| `JSON` | a JSON value | Router `value` |

Things to know:

- **`defaultValue` is JSON text**, so a string default needs its quotes: `defaultValue = "\"payload\""`, a number is `"30"`, a boolean `"false"`.
- **`showWhen`** shows a field only in some cases: `showWhen = "mode=string"`, with several values `"operation=send|reply|forward"`, or `"operation!=list|delete"` for "unless". If the other field has no value its default counts. A hidden field keeps its value. The Microsoft nodes use it so each operation shows only its own fields; the catalogue tests check that a `showWhen` names a real field and, for a select, real options.
- **Help on every field** is required by convention and by test. Say what it does, in what unit, what empty means, and whether `{{path}}` works.
- **Share help text** between node types with a `static final String` constant (annotation values must be compile-time constants): see `MqttHelp` and the Microsoft `Help`.
- **Adding a component to a record changes its constructor**, and with it every test that builds one by hand. Put new fields last, and where a record is built in many tests add a second constructor with the old arity that passes `null` (done in `MqttIn.Config`).
- **Groups.** A record-typed component is a group of fields in the form (`FieldKind.GROUP`), bound as a nested object; its problems are named `group.field`. This repo kept MQTT's broker fields flat before groups existed and gathers them again in one record (`MqttBroker`) in code; with services (section 8) they move out of the nodes altogether.
- **Times** in config are plain numbers of seconds in the standard nodes (a decision, not a rule of the API; `FieldKind.DURATION` exists).

## 3. Outputs, the error output, `NodeError` and crashes

A processing node emits only by returning an `Outputs`:

```java
return Outputs.to("out", message);                         // one
return Outputs.toAll("out", parts);                        // many, to one output (Split)
return Outputs.to("out", a).and("other", b);               // to different outputs
return Outputs.none();                                     // drop (Filter when it blocks)
```

- **Output names** come from `@NodeType(outputs = {...})` (default `{"out"}`), or from `outputs(config)` when they depend on the config (Router's rules; WebSocket In's optional `connected` and `disconnected`). The error output is implicit and never listed.
- **`outputsNote`**: when a node type has `outputs(config)`, set `@NodeType(outputsNote = "...")` to one plain sentence (at most 200 characters) saying how its outputs come about, naming the fields as the form labels them (Router: "One output per rule's Output name, plus 'otherwise' unless Otherwise output is switched off..."). Agents read it from the catalogue instead of the prose. Leave it empty when the outputs are fixed.
- **An expected failure** is `throw new NodeError("what")`, or `return Outputs.error(message, "what")`. The message leaves by the error output with an error record. This is the normal way to say "the input is wrong" or "the outside world said no". Put the *cause* in the text, because the text is all the person wiring the error output will see: the Microsoft nodes give `Graph answered 404 ErrorItemNotFound: The specified object was not found.`
- **Anything else thrown is a crash**: the message goes to the error output marked "node crashed", and three in a row make the node hard failed. Do not let `NullPointerException` and `IllegalArgumentException` escape for bad input: wrap them (`catch (IllegalArgumentException e) { throw new NodeError(e.getMessage(), e); }`, as Change does for a bad path).
- **State what counts as an error in the description**, and offer a setting where it is a judgement: HTTP Request's "treat other statuses as normal", DNS's "treat NXDOMAIN as an error", Ping's "treat no reply as an error".
- **A trigger has no error output.** Its failures are logged, or reported with `host.fail(cause)` (a crash of the listener) when the trigger cannot go on. Say which in the description (the triggers here say "A trigger has no error output").

### Streams (Node API 0.6)

For bytes of any size, a node type declares stream connectors (`@NodeType(streamInputs = {"in"}, streamOutputs = {"stream"})`; the engine adds the output `ended`). See "Streams" in the Node API spec; File Read, File Write and Stream Buffer are the examples here.

```java
// opening a stream from a message (File Read): the writer runs on the stream's own thread after the result is accepted
return Outputs.none().andStream("stream", origin, new StreamInfo(name, type, size), out -> copy(file, out));

// reading one (implement StreamNode beside ProcessNode): once per stream, on its own thread
public void onStream(StreamIn in, StreamOuts outs, StreamHost<Config> host) throws Exception {
  host.files().file(target).write(WriteMode.REPLACE, out -> in.body().transferTo(out));   // in place only when whole
  host.send("out", in.origin().withPayload(result));   // waits while the flow has no room
}
```

- **Throwing fails the whole stream**: every node on it is told, and the origin leaves the error output of the node that threw. Throw `NodeError` in words; let `StreamFailed` (another node's failure, a stop) pass.
- **Each stream gets an instance of its own** (`start`/`stop` around it): keep no state between streams but in context or a service.
- **Simulate opens no stream**: whatever simulating should show (File Read's first 200 bytes), the message handler shows when `host.simulating()`, in a log line or a message.
- **Messages made of a stream** go through `host.send`, built from `in.origin()`: one hop from it, however long the stream; `send` waits for room, so the node reads only as fast as the flow takes them.

## 4. Messages, paths and templates

A message is immutable; every `with...` returns a new one. The payload is a Jackson 3 `JsonNode` (`tools.jackson.databind`) and **must be treated as read-only**: copy to change, or use `Path`.

**JSON from outside is parsed with `Json.MAPPER`**, never with a mapper of your own: it refuses nesting deeper than 200 levels (the Server API refuses the same). A trigger that answers an HTTP request says **400 "nested deeper than 200 levels"**; WebSocket In and MQTT In drop the frame and log a warning; a processing node throws a `NodeError` (error output).

```java
JsonNode v = Path.parse("payload.customer.id").read(in);      // null if absent
Message out = Path.parse("payload.result").write(in, value);   // creates objects on the way
String text = Path.render("Hello {{payload.name}}", in);       // templates in text fields
```

- **Paths** are validated with `Path.parse` (it throws `IllegalArgumentException`) and `Path.isValid`; `Path.templatePaths(text)` lists the `{{paths}}` of a text for validation. `Paths.checkPath` and `Paths.checkTemplate` in this repo wrap them for `validate`.
- **Reading** a missing path gives `null`; an explicit JSON `null` is a `NullNode`. Treat both as "no value" unless you care.
- **Writing** works under `payload`, plus `tags` and `priority` as a whole; `write(message, null)` removes the field. Writing past the end of an array throws.
- **Result paths.** Nodes that produce a result (HTTP Request, DNS, every Microsoft node) take a `resultPath` field, default `payload`. A result is `{items, count}` for a list and `{ok: true}` for nothing.
- **`{{path}}` in text fields.** Strings are inserted as they are, anything else as JSON. Id fields default to `{{payload.id}}` so nodes chain.
- **`{{path}}` in URL fields** is different: use `Path.renderUrl(template, message)` for a whole URL (HTTP Request) and `Path.renderUrlPath` for a path your node type puts after its own base address (the Graph, Google and GOWA Request nodes). Values in the path, query and fragment are percent-encoded; a field that is one placeholder is inserted as it is; `{{{path}}}` inserts a value raw anywhere; `{{path}}` in the scheme, user info, host or port is refused. Validate the field with `Path.checkUrlTemplate` / `Path.checkUrlPathTemplate`. A value meant as a sub-path needs `{{{…}}}`, since `/` is encoded. Rules: `docs/spec/paths.md`, "Templates in URLs".
- **A node that sends credentials checks the final address.** `renderUrlPath` cannot know your base, so build the address, parse it as a `URI` and refuse it unless scheme, host and port are exactly the base's (no user info, no `.`/`..` segments, also `%2e`-encoded). One helper per plugin, used by every call that carries a token (see `GraphClient.checkAddress`, `GowaClient.onServer`). A whole URL taken from an answer (Graph's `@odata.nextLink`) goes through the same check.
- **Tags** are the only carrier besides payload, priority and attachments. Split marks its parts with two tags (`split:<depth>:<index>:<count>:<kind>:<group>`), all of it in one class, `SplitParts`, so it can move if the model gets a metadata area.
- **Attachments**: `withAttachment(name, contentType, bytes)` copies the bytes; `attachment.copyBytes()` copies out; `bytesDoNotModify()` hands over the real array. Everything is in memory: there is no streaming, so large files are limited by the heap (HTTP Request caps answers at 10 MB itself).
- **History**: `in.previous(1)` is the hop before this node; its `at()` is when the previous node finished. For "when did this message arrive" use `in.arrivedAt()` (Delay, Join and Batch do, falling back to this only when it is null).
- **An earlier payload may not be kept**: With `modcron.message.history-payload-bytes` set, an earlier hop's payload may not be kept: `Hop.payload()` then throws `PayloadNotKept` (the message's error); when an earlier payload is optional use `hop.payloadIfKept()` (null when not kept) or check `hop.payloadNotKept()`. The hop's `nodeName()`, `output()` and `at()` still read as before. A JS Function script sees the same (see its help).
- **Use `host.now()` for every deadline and every comparison with message times.** It is the engine's clock, the one that stamps `arrivedAt` and the hop times; `Instant.now()` is another clock, and in `NodeHarness` (whose clock moves only with `h.advance`) the two are months apart. Triggers have it too. Where a time is really about the outside world (a timestamp sent to a provider) or about real waiting (the limit given to `awaitNext`, a network timeout), say so in a one-line comment next to the `Instant.now()` or `System.nanoTime()`.

## 5. Triggers: HTTP, schedule and WebSocket sources

A trigger has no inbox. It sets up a listener in `start`, which **must return promptly**, and emits through `host.emit(output, message)`. `host.newMessage(payload)` makes a message with new ids.

```java
// HTTP In
registration = host.http().listen(method, path, (request, reply) -> {
  Message m = host.newMessage(describe(request));
  host.emit("out", m.withReplyHandle(reply));   // a later node answers it
});

// The Microsoft delta triggers
registration = host.schedule().every(Duration.ofSeconds(60), run -> poll());

// Schedule: counts from its last run (kept in node context), across restarts and deploys
registration = host.schedule().every(interval, lastRun, run -> tick(host, run));
registration = host.schedule().cron(expression, zoneOrNull, lastRun, runMissed, run -> tick(host, run));

// WebSocket In
registration = host.webSocket().listen("/chat", new WebSocketHandler() {
  public void text(WebSocketConnection c, String text) { emit(host, "out", ...); }
});
```

- **Close what you open** in `stop` (`Registration.close()`). After a reset the engine makes a new instance of your class, so keep nothing you need in fields across a reset.
- **A disabled trigger is stopped:** `stop()` is called on disable and `start()` again on enable; its node context is kept, its HTTP and WebSocket paths answer "unavailable" meanwhile, and its schedules start at their next time. The new `start()` is on a new instance of your class (as after a reset), so fields start afresh and anything that must outlast a disable (a poller's place, a schedule's last run) goes in node context. So a trigger need not know it was disabled, and must not keep a connection, a subscription or a thread across one: `stop()` closes them, and the enable opens them again (MQTT In leaves the broker on a disable and joins it again on an enable; a poller polls at once on `start`, from its saved place). An instance the engine has stopped can no longer `emit`, change context or raise an alarm (`TriggerDisabled`); the engine ends the node's alarm itself.
- **A `NodeError` thrown from a trigger's run** (a scheduled tick, an HTTP or WebSocket handler) **is no longer a crash:** the engine logs it, raises the trigger's alarm and the trigger goes on; a trigger whose listener must start again calls `host.fail`.
- **Callbacks run on engine threads.** Only build a message and `emit`. `emit` on a disabled trigger throws `TriggerDisabled`: catch it and drop (frames) or keep your place and try again (pollers).
- **The scheduler deals with the clock**: intervals count elapsed time; cron schedules re-read the wall clock at least once a minute, run a scheduled time never twice for the same scheduled time, unless the clock itself was corrected by more than three hours (the engine then writes the event `clock-corrected`), and follow cron's rule for daylight saving. A null zone is the server's default time zone (`modcron.time-zone`). To keep "never twice" and "every N" across restarts, save the `scheduledAt` of each tick in node context and pass it back as `lastRun` at start, as Schedule does. A trigger by hand is not a tick: do not save it. Check a cron expression in `validate` with `Cron.check(expression)` (Node API): the scheduler's own parser, in plain words, refusing also one that can never run. Save what the schedule was beside it (Schedule keeps `lastRunSchedule`) and forget the last run when a deploy changes it, or a new schedule runs a time it has in the past as missed at once.
- **The schedule runs on time even if the last tick is still running**, so a poller needs its own guard (`DeltaPoller` uses a `tryLock`). The first tick comes after one interval: if you want a poll at start, start one yourself (on a virtual thread).
- **A trigger has no `host.sleep`, so a wait in a trigger must end when `stop()` is called.** Do not write a polling loop that sleeps. Either use the schedule (`host.schedule().every(...)`, closed by `Registration.close()`), or, for a retry inside a poll or a reconnect loop you own, wait in a way `stop()` can interrupt: a `Condition`/`CountDownLatch.await(timeout)` or `Thread.sleep` on a thread that `stop()` interrupts (keep the `Thread` or `Future` and `interrupt()` it), then check `closed` and return. **Why:** a stop, reset or deploy waits for the trigger's threads, so a sleep of minutes holds them up for the whole grace period and then the thread is abandoned running. `MqttShared` does this (waits in slices of at most 1 s and checks `closed`). A client shared with processing nodes takes the sleeper from its caller (a trigger passes its own interruptible wait).
- **Outside the engine's sources** (MQTT, DNS) a trigger may own its threads, as MQTT In does through `MqttShared`; it then owns reconnecting, back-off and logging. Report `host.fail(...)` only when it cannot recover, so a flapping broker does not drive the node to hard failed.
- **A long-lived connection of your own takes a place in the server's connections memory** (Modcron 0.3): declare it in `connections(config, services)` (a `ConnectionNeed(key, what, bytes, platformThreads)`: `key` a hash of what identifies the connection, never a secret, read from the services the config names through `services.service(name, type)` where it lives there (an MQTT client keys by its broker's settings, so nodes on one broker declare one connection, whatever their services are called); `bytes` what it holds open, measured; `platformThreads` what its client runs), and open exactly that need with `host.connections().open(need)` before connecting; `close()` the lease whenever it is not connected (a drop, a failed connect, `stop()`). The deploy counts the declared needs (each key once, server-wide) and warns when they will not fit; the `NodeHarness` fails your test if a node opens a need it did not declare. Nodes opening one key share one place. When the server has no room `open` throws `ConnectionsFull`: never fail the node for it; raise the alarm (its words name the setting) and try again at your growing wait. MQTT In and Out declare their broker's client (64 KB, 4 threads; keyed by the broker's settings) and each topic filter (8 KB); WebSocket In in connect mode declares `ConnectionNeed.outboundWebSocket(tls)` and the engine charges it when it connects. On a server before 0.3 `open` throws `UnsupportedOperationException`: connect without.
- **WebSocket**: put `connection.id()` in the message; a processing node answers with `host.webSockets().send(id, text)` or `sendToAll(path, text)` (WebSocket Out). The engine does not reconnect a connection made out; WebSocket In does, with back-off.
- **Telling a sender to come back later**: close with `close(1013, "…")` (since 0.3); the reason is seen by the other end, so keep node names and secrets out of it.
- **Optional outputs** (WebSocket In's `connected`/`disconnected`) come from `outputs(config)`.

### Trigger by hand: `Triggerable`

A person or a bot can make a trigger do **one run now** (the UI's button, `POST /nodes/{nodeId}/trigger`) if its type implements `Triggerable` next to `TriggerNode`. Without it the call is refused ("This trigger cannot be triggered by hand"), and the catalogue shows `triggerable: false`. Implement it for any trigger whose run can sensibly happen now: a schedule, a poller. Leave it off for triggers that wait for the outside world (HTTP In, WebSocket In, MQTT In, a push feed).

```java
public class Schedule implements TriggerNode<Schedule.Config>, Triggerable<Schedule.Config> {
  @Override
  public void trigger(TriggerHost<Config> host, JsonNode payload) throws NodeError {
    if (payload != null) throw new NodeError("This trigger takes no payload");
    host.emit("out", host.newMessage(payload(new ScheduledRun(host.now(), host.now()))));
  }
}

// A poller: the same code path and lock as a scheduled tick
@Override
public void trigger(TriggerHost<Config> host, JsonNode payload) throws NodeError {
  if (payload != null) throw new NodeError("This trigger takes no payload");
  poller.pollNow();   // tryLock, or throw new AlreadyBeingTriggered(); then the same round as a tick
}
```

- **The default `trigger`** emits the payload given (an empty object if none) on the first output. That is all the Manual core node does: it implements `Triggerable` and overrides nothing.
- **It runs on its own virtual thread and may take time**; the caller waits. It may emit nothing, one or many messages; the engine tells the caller each one, gives them the request's tags and priority, and marks them as triggered by hand. Emit from that thread (not from a thread you start), or they are not counted.
- **Do the same bookkeeping as a scheduled run.** Call the same round, under the same lock, so the saved place moves (or stays, on a failure) exactly as it would for a tick. If a poll is already running, throw `AlreadyBeingTriggered`: the caller gets 409 "It is already being triggered". The engine also never runs two triggers by hand of one node at once.
- **Report failures by throwing; never `host.fail`.** A throw from `trigger` is not a crash: the caller is told and the node log has it. Throw a `NodeError` with words for the caller (a 400): a Graph or API failure, "This trigger takes no payload". A failure that would stop a scheduled poll (no access, no such folder) is left to the next tick to deal with as usual.
- **Say so in the description:** "Can be triggered by hand: runs one poll now" (or "one run now").
- **Payloads:** take one only if it means something (Manual). Schedule and the pollers refuse any payload but null.
- **Test it** with `NodeHarness.trigger()` (it returns the messages emitted), or by calling `trigger` on a fake host.

## 6. Context and saved places

`host.context(Context.Level.NODE)` is key-value data that survives between messages and restarts (levels: node, flow, namespace, server). Filter keeps the last value per key in it; the Microsoft triggers keep their delta link in it.

```java
Context ctx = host.context(Context.Level.NODE);
JsonNode last = ctx.get("last:" + key);
ctx.set("last:" + key, value);
```

- **Save the place after the work it stands for**, page by page (`DeltaPoller` saves after each page), so a crash repeats at most one page and loses nothing.
- **Values you get back are shared**: treat them as read-only.
- **Simulate keeps no context changes**, which is why Filter is "not safe to simulate" by this repo's rule (it writes context).
- **A clone has its own node context.**
- **A write can be refused: `ContextFull`** (unchecked, not a `NodeError`, the value before stays; only growth is refused, never a delete or a same-size or smaller replace). Decide per write, and never lose or repeat a message for it. A trigger's **saved place** (cursor, delta link, page token): catch it, raise the node's alarm ("Context is full: the trigger's place could not be saved; …"), end the poll **without moving the place**, count nothing towards "stuck" or fail-after-5, try again next poll, `clearAlarm` on the next poll that works; items the page already sent are kept in memory (not in context) so the page read again sends none twice. A **replay memory** (WhatsApp In): send the event on all the same, raise the alarm, warn at most once in ten seconds, drop a replay from memory meanwhile. A **processing node** that cannot judge a message without its memory (Filter): `NodeError` with the words, so it goes to the error output unchanged; one whose write is not needed for the message (a conversation cursor, Schedule's last run): carry on, with the alarm and a warn line. Test with `NodeHarness.of(...).contextBytes(n)` and a ballast key; see each plugin's `ContextFullTest`.

## 7. Waiting inside the handler

A handler may block: `host.awaitNext(limit)` takes the next message from the node's own inbox (or returns `null` when the time is up), `host.sleep(duration)` waits. A handler may be processing several messages at once and returns **one `Outputs` for all of them**; messages it does not send on are absorbed (Batch). Waiting does not count to the per-message time limit.

```java
// Batch, essentially
List<Message> group = new ArrayList<>(List.of(first));
Instant end = Instant.now().plus(interval);   // real time: awaitNext waits in real time
while (group.size() < size) {
  Message next = host.awaitNext(Duration.between(Instant.now(), end));
  if (next == null) break;
  group.add(next);
}
return Outputs.to("out", first.withPayload(array).withTags(tags).withSources(group));
```

- **`withSources(messages)`** lists every source on the message built from several (Batch, Join).
- **`WaitCancelled`** (an `Error`) ends a wait on reset, deploy or stop. Do not catch it, and keep nothing in fields that you need afterwards. Where the messages being processed go depends on when it came:
  - **Inside the wait:** a stop of the server, a deploy that changes the node or a plugin update puts them back into the inbox, and your handler is run again from its start.
  - **Before the wait began,** while your handler was still working: the wait ends at once, the messages leave by the error output (they are lost if no error output is connected), and your handler is not run again for them.
  - **A reset** sends them to the error output in both cases.
- **`host.sleep` and `host.awaitNext` are points where your handler may be run again from its start after a stop:** do not put them after something that must not happen twice. If you must wait after such an action, keep what you did in node context, by message id, before the wait, and look there first when a message comes in.
- **Don't cut log text yourself.** The engine blanks secret values and then cuts each line (`max-line-length`, default 65,536 characters), so your own cut can split a secret and leak part of it. If you must bound what you build (to protect the heap), bound the input far above the engine's line length (JS Function: 1 MB) and blank nothing yourself.
- **Never write to `System.out` or `System.err`, and don't let a library you host do so.** Everything a node says goes through `host.log()`, which names the node, blanks secrets and cuts the line; the process streams have none of that, and a line there can pass for a server log line. JS Function, for example, gives its shared GraalVM engine null streams, sends each context's output and error streams to the node log line by line, maps the script's `console` and `print` to the node log, and limits what one message's script writes (1,000 lines or 256 KB including its own `log`, then one "…N more lines left out" line).
- **A throw sends every message being processed to the error output**, and so does `Outputs.error`. To fail only some, use `Outputs.andError(message, what)`.
- **You can only emit by returning**, so a node that waits with `awaitNext` cannot release a finished group while still waiting for another. Better, for nodes that must pick messages out of order, keep nothing processing between calls, as in the next section.
- **When simulated**, `awaitNext` returns `null` and `sleep` returns at once.

### The rule: in a processing node every wait goes through `host.sleep`

Never `Thread.sleep`, `Object.wait`, `TimeUnit.sleep` or a `CountDownLatch.await` in `onMessage`, and never in a client or helper that `onMessage` calls. **Why:** the time limit per message counts running time, and a `Thread.sleep` is running time, so a wait longer than the limit (10 minutes by default) is cut off as a crash, and three in a row hard-fail the node (Buffer did this with a gap over 10 minutes). `host.sleep` does not count, and the engine can end it: a reset, deploy or stop cannot interrupt a `Thread.sleep` until the grace period is over. Let `WaitCancelled` propagate.

- **Shared clients** (Graph, GOWA) are called from processing nodes and sometimes from triggers. Give the client a sleeper the caller supplies: `host::sleep` from `onMessage` (`GowaClients.of` does this and keeps a test override that is `null` in production). Never a client that sleeps on its own.
- **Keep a deadline or a rate across a restart of the instance** (a crash, a reset): in node context, as a time on `host.now()`, not in a field (Buffer keeps `buffer.nextAllowed` there).
- **A wait that must happen at a time** is carried by a handed-back message's recall (`Outputs.notYet(first, recallAfter)`), not by waiting or by hoping something else arrives to offer it again.

### Looking at the inbox, taking, and "not yet"

A handler can see what is waiting (`host.inbox()`: id, arrival time, priority, tags, payload; read-only), **take** particular messages by id (`host.take(ids)`), and hand back the message it was offered with `Outputs.notYet(message, recallAfter)`. A handed-back message returns to its place as it arrived and is offered again **only** when `recallAfter` has passed, when a handler takes it with `take`, or when the node starts afresh (reset, deploy). **An arrival does not re-offer handed-back messages**: the handler is called for the new message only, so it must do everything that arrival makes possible by looking at `host.inbox()` and taking what it needs. `recallAfter` `null` means "until a handler takes it": use it only when a later arrival's handler will find it through `inbox()` (Join with no time limit does). Nothing stays processing between calls, so everything waiting stays in the inbox: counted in its depth, saved at a soft shutdown, safe from a crash.

Join, in outline (`Join.java`): the offered part looks for the rest of its group in the inbox; if the group is complete it takes the others and sends the joined message; otherwise it hands itself back until the group's wait time limit, then joins what is there or fails the group with `andError`:

```java
List<String> ids = mates.stream().map(WaitingMessage::id).toList();
if (1 + mates.size() >= expected) {
  return Outputs.to("out", join(first, host.take(ids), ...));      // complete: others are taken
}
Instant deadline = oldest.plusMillis(timeoutMillis);
if (now.isBefore(deadline)) {
  return Outputs.notYet(first, Duration.between(now, deadline));   // back to its place; recalled later
}
Outputs out = Outputs.none().andError(first, "The group did not complete ...");
for (Message m : host.take(ids)) out = out.andError(m, "...");     // only this group goes to the error output
return out;
```

Delay with a delay read from a path does the same: the offered message looks at everything waiting, sends on whichever falls due first (taking it if it is not the offered one) and hands the offered one back until the next is due. A keyed Batch (a batch per topic) waits the same way.

Things to know: the inbox view only has the payload, tags and arrival time of the others, not the whole message (so a key path must be under payload); the offered message has its own `arrivedAt()` (the same clock as the waiting ones; null only for a trigger's new message, then `previous(1).at()` stands in); two arrivals with the same `arrivedAt` (common in `NodeHarness`, whose clock stands still) are ordered by `arrivalSeq()` (lower arrived earlier, within this inbox), so break ties by `(arrivedAt, arrivalSeq)` and never by "the offered one wins": the engine does not always offer in inbox order, because recall times differ (Delay does this); `take` works on handed-back messages and on a paused node; handing back or failing a message you are not processing is a crash; when simulated the inbox is empty.

### Requests that are not safe to repeat

**A node never repeats a request that is not safe to repeat (POST, PATCH, and any call with a side effect) once the server may have received it.** A timeout, a dropped connection or a 5xx tells you nothing about whether the work was done: a 504 after a `sendMail` means the mail may already be out, and repeating it sends two. Retry automatically only when:

- the request provably never arrived (connection refused, DNS failure);
- the answer is a 429 (the provider says it did nothing); or
- the call carries a provider idempotency key, so a repeat is harmless.

Anything else goes to the error output with the message unchanged, in words like "The request may or may not have been carried out (not repeated, as it is not safe to repeat)", so the flow author decides. **Safe to repeat is about effects, not the method:** a POST that only computes (an LLM completion, a search) may be retried; a POST that sends, creates or changes something may not. Reads (GET, HEAD) and PUT/DELETE of a known resource may be repeated. The standard nodes: HTTP Request does not retry at all; MQTT Out leaves QoS retransmits to the protocol; WebSocket Out sends once. Test it with a fake server that counts calls and hangs or answers 5xx.

### Nothing static may outlive the last node (replacing a plugin)

When a plugin is replaced, the server stops its nodes and drops its class loader. A **static** field that holds a thread, an executor, an HTTP client, a script engine, a shutdown hook or a thread-local keeps that loader (thousands of classes, about 18 MB of metaspace) alive for good: after a dozen updates a small server runs out of memory. So:

- Keep such things in a `Shared<T>` (standard plugin): the first `acquire` creates it, the last `release` closes it and drops the reference, the next `acquire` makes a new one. A node takes its hold in `start` and gives it back in `stop` (`Shared.Hold`); a handler that can run without `start` (a simulated run) acquires and releases around the call.
- A static that is only data (constants, maps of strings) is fine. A static that is a thread, a client, a cache of objects of your own classes or a connection is not.
- Libraries do this too: dnsjava's selector thread (`NioClient.close()` ends it), Graal's JVM shutdown hook (the JS Function sets its "already added" flag before the first engine), JDK `HttpClient` selector threads (shut the client down).
- `PluginUnloadTest` loads the plugin in a fresh class loader five times, runs the nodes that keep something static, drops the loaders and asserts that none is left. Add your node to `useOnce` when it keeps a static.

## 8. Services and access tokens

A **service** is a named, typed set of settings and credentials that nodes share (an MQTT broker, an API's address and key, a signed-in Microsoft 365 account). It belongs to the server or a namespace. A plugin defines a **service type** as a public record next to its node types; the annotation processor indexes both in the same file.

```java
@ServiceType(id = "mqtt-broker", name = "MQTT broker", icon = "router")
public record MqttBroker(
    @Field(label = "Broker address", kind = FieldKind.TEXT, ...) String url,
    @Field(label = "User name", ...) String username,
    @Field(label = "Password", kind = FieldKind.SECRET, ...) String password, ...) {}   // kept in the server's encrypted secrets file

// in the node's config
@Field(label = "Broker", kind = FieldKind.SERVICE, serviceType = "mqtt-broker", help = "...")
String broker

// in the node: settings with the secret filled in; works in start(), in handlers and on a trigger's own threads
MqttBroker b = host.service(host.config().broker(), MqttBroker.class);
```

- **The service record must be public**; a non-public one is refused when the plugin loads. Fields of kind `SECRET` are never in the configuration, never returned by the Server API and never exported.
- **Equal settings give equal records**, so a plugin can share one resource per distinct service: MQTT keeps one broker connection for every node whose service has the same settings (`MqttShared`).
- **OAuth.** A service type with `@OAuth(authorizationUrl, tokenUrl, scopes, scopesField, clientIdField, clientSecretField, pkce)` signs in with OAuth 2 (the server runs the sign-in and keeps the tokens). A node calls `host.accessToken(serviceName)`; it never sees the refresh token. `scopesField` names a field whose value replaces the default scopes, so the owner can trim or extend the consent. URLs may use `{{field}}` of the service, such as a tenant.
- **A node that predates services** (a draft made when MQTT nodes had their own address and key) has a service field that names no service. The nodes here say so in `validate`: "This node now takes its broker from a service: add an MQTT broker service and choose it here."
- **Testing** needs a host that answers `service(...)`; the `TestHost` here has a `services` map and answers `accessToken` from its secrets.
- **Plugins do not read `modcron.*` system properties.** The server refuses a `modcron.*` name it does not know at start. What a person may set goes in the service's or the node's fields. A test hook uses a name outside `modcron.*` (the Microsoft plugin's Graph address is `modcron-test.microsoft.graph-base`) or goes through the test harness.

## 9. Validation

`validate(config, draft)` runs while a person edits and at deploy. It is quick and does no I/O. Return `Problem.error(field, text)` for what cannot work and `Problem.warning` for what probably is a mistake; name the field the way the config does (`group.field` inside a group).

```java
@Override
public List<Problem> validate(Config c, DraftView draft) {
  List<Problem> problems = new ArrayList<>();
  if (c.intervalSeconds() != null && c.intervalSeconds() < 5)
    problems.add(Problem.error("intervalSeconds", "The shortest interval is 5 seconds."));
  Paths.checkPath("sourcePath", c.sourcePath(), problems);
  return problems;
}
```

`DraftView` answers whether a secret exists, whether a node type is upstream or downstream, and the configs of other nodes of the same type (HTTP In uses it to refuse a duplicate method and path).

## 10. `simulateSafe`

Simulate runs a node type on a message without delivering anything onward or keeping context changes, **but side effects outside Modcron still happen**. So `simulateSafe = true` only if handling a message has no effect outside Modcron and writes no context. Safe here: Change, Router, Transform, Split, Join, Batch, Delay (its waits return at once when simulated). Not safe: anything that calls out (HTTP Request, DNS, Ping, MQTT, Microsoft, WebSocket Out) and Filter (context). Say it in the description; the catalogue test of the Microsoft plugin checks the words "not safe to simulate".

## 11. Testing

**One message through the real engine** with `NodeTester` (artifact `modcron-engine`, test scope): this checks config binding and defaults as well as your code.

```java
SimulationResult r = NodeTester.run(Split.class, "{\"mode\":\"array\"}", "[1,2,3]");
assertThat(r.error()).isNull();
assertThat(r.outputs()).hasSize(3);
```

It simulates, so waits return at once and nodes that are not safe to simulate are confirmed for you.

**In a real engine with `NodeHarness`** (artifact `modcron-node-testing`, test scope), for state, time, triggers and waiting nodes: see "Testing a node type" in `docs/spec/node-api.md`. It also supplies services and access tokens (`.service(name, record)`, `.accessToken(name, token)`, `.accessTokenFails(name, why)`); `NodeTester` takes them through `.setUp(new TestServices().service(..).accessToken(..))` (`TestServices` is in `modcron-node-testing`).

**Directly**, in older tests: build the config record by hand and call `onMessage`/`start` with a fake host. This repo's `TestHost` (in `src/test`) records log lines, emitted messages, context, secrets, schedule ticks, WebSocket registrations, and has a scripted inbox for `awaitNext` and a list of `sleep`s, and a `clock` that `host.now()` reads (real time unless the test sets it, `advance(duration)` fixes it later); `TestMessage` is a minimal message. Copy both.

**Network nodes talk to something local, never the internet**: `com.sun.net.httpserver.HttpServer` for HTTP (HTTP Request, `FakeGraph` in the Microsoft plugin), a small UDP/TCP name server for DNS, an embedded Moquette broker for MQTT, a fake `ping` script for Ping. Run the retry paths with a stubbed sleeper so tests do not wait.

**A catalogue test** loads all your node types into an `Engine` and checks what the form will show:

```java
Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(Delay.class, ...).build();
engine.start();
List<NodeTypeInfo> types = engine.monitor().nodeTypes();   // fields, help, showWhen, shortName
```

## 12. Building and installing

The Node API is not public yet, so a plugin cannot be built from outside for now. With the Node API installed in the local Maven repository:

```sh
mvn package
```

- **Java 26 or newer**, `<release>26</release>`, `<parameters>true</parameters>`.
- **`<proc>full</proc>`** on the compiler plugin: on Java 23 and newer, annotation processors on the class path no longer run by default, and the Node API's processor is what writes the index `META-INF/modcron/node-types` (one class name per line). Without it the jar has no index and the engine falls back to scanning for classes.
- **Dependencies**: the Node API and Jackson are `provided` (the server has them); everything else is shaded into one jar (`maven-shade-plugin`, with `ServicesResourceTransformer`; keep `Multi-Release: true` if a library needs it, as GraalVM JS does). Watch the size: the standard nodes jar is about 38 MB because of GraalVM JS; the Microsoft plugin is about 150 KB because it uses only the JDK and Jackson.
- **Install** by copying the jar into `<dataDir>/plugins` and starting the server; plugins load at start-up, each in its own class loader (parent first, so the server's slf4j wins over a shaded copy). On a running server, upload it in the Plugins tab (`PUT /plugins/{name}`), or install it from its GitHub release (below).
- **Format** with google-java-format (2.0.0 works on JDK 27).

### Carrying a library of your own (`lib/`)

A plugin jar may carry other jars under `lib/`. Use it for a library that must stay **unmodified and replaceable**, such as a driver under the LGPL, instead of shading and relocating it into your jar.

- Only top-level `lib/<name>.jar` is taken. The name has letters, digits and `.` `_` `+` `-`, and never two dots in a row, a slash, a backslash or a space. Any other entry under `lib/` refuses the plugin, in words.
- At load, the server unpacks them into `<plugins folder>/.lib/plugin-<name>-<n>/`, puts them on your plugin's class loader **after** your own classes, and deletes them when your plugin is replaced or removed or the server stops. A class or file in both is yours.
- One plugin never sees another plugin's `lib/` jars.
- Limits: 32 jars, 64 MB each, 128 MB together (bytes unpacked).
- Your jar's checksum, node type index and contract check cover the outer jar only. `GET /plugins/{name}.jar` lists the jars a plugin carries (`libraries`: name and size).
- A library's own `META-INF/services` files work, since it is on your class loader. Do not leave its `java.sql.Driver` service file reachable through DriverManager: use the driver directly (see the databases plugin's README, "no DriverManager").
- In Maven: put the dependency at `provided` scope for compiling, and copy the jar unmodified into `target/classes/lib/` before the jar is packed (maven-dependency-plugin `copy`, phase `prepare-package`). Test that the copy is byte-identical to the published jar.
- A plugin with `lib/` jars needs a server of Node API 0.7 or newer; an older server does not read them. Declare Node API 0.7 in the descriptor, so an older server refuses the plugin in words instead of loading it and failing on the first class that lives in a `lib/` jar.
- Name the library, its version and its licence in NOTICE and the README.

### The plugin descriptor

The **plugin descriptor** says what the jar is: its id, display name, plugin version, the Node API version it was built for, and the GitHub repository it is released from. It is four entries in the jar's manifest (`META-INF/MANIFEST.MF`): the id, the name, the plugin version and the repository. The Node API version is not one of them: the annotation processor writes it into the jar as a file of its own (see below). The server reads all of it without loading any class. Write the four entries from the pom, so the plugin version is typed once (in `<version>`), and they are rewritten at every build:

```xml
<plugin>
  <groupId>org.apache.maven.plugins</groupId>
  <artifactId>maven-jar-plugin</artifactId>
  <version>3.5.1</version>
  <configuration>
    <archive>
      <manifestEntries>
        <Modcron-Plugin-Id>${project.artifactId}</Modcron-Plugin-Id>
        <Modcron-Plugin-Name>${project.name}</Modcron-Plugin-Name>
        <Modcron-Plugin-Version>${project.version}</Modcron-Plugin-Version>
        <Modcron-Plugin-Repository>modcron/modcron-nodes</Modcron-Plugin-Repository>
      </manifestEntries>
    </archive>
  </configuration>
</plugin>
```

- **Id**: lower case, digits, `.` and `-`; the same for every plugin version. A plugin installed from GitHub is kept as `<id>.jar`, and a newer plugin version replaces the plugin with the same id.
- **Plugin version**: Semantic Versioning (`1.2.0`, `1.3.0-rc.1`). Servers compare plugin versions to find updates and never go back automatically.
- **Node API version**: the version of `modcron-node-api` you compile against. The annotation processor writes it into the jar as `META-INF/modcron/node-api-version`, and a server reads it from there; the manifest carries no `Modcron-Node-API-Version` line. A server runs a plugin built for the same major version and a minor version no newer than its own: a 0.3 server runs plugins built for 0.0 to 0.3, not 0.4 or 1.x. An upload or GitHub install of a plugin built for a newer Node API is refused.
- **Repository**: `owner/repo` on GitHub. Optional for uploads; needed to install from GitHub and to get updates. A server refuses a GitHub release whose jar names another repository.
- `maven-shade-plugin` keeps these entries (the standard nodes jar shows them).
- A jar without `Modcron-Plugin-Id` has no descriptor: it still installs by upload, with no plugin version and no updates. Plugins from one source file never have one.

### Using a newer Node API call on older servers

A plugin built for a newer Node API is refused by an older server. To use one newer call and still run on older servers, keep building for the older Node API and look the call up when the plugin runs:

```java
/** TriggerHost.hardFail(String) of Node API 0.25, or null on a server without it. */
private static final MethodHandle HARD_FAIL = hardFail();

private static MethodHandle hardFail() {
  try {
    return MethodHandles.publicLookup()
        .findVirtual(TriggerHost.class, "hardFail", MethodType.methodType(void.class, String.class));
  } catch (NoSuchMethodException | IllegalAccessException e) {
    return null;
  }
}
```

- **Look it up by presence, once per class load** (a `static final` field, as above). Do not compare version numbers. Call it with `HARD_FAIL.invoke(host, why)`.
- **The fallback is your own old way:** what your plugin did before the call existed. It must not be something that does more harm than the old way. For `hardFail`, do not fall back to `host.fail`: the server starts a failed trigger again.
- **Take the old way too when the call throws `UnsupportedOperationException`.** A host that has the method but does not do it, such as a test host, can answer so. `invoke` gives you the exception as it is.
- **This does not work for a call that the server judges by the Node API the plugin was built for**, such as `pluginDataMark`. Such a call needs a plugin built for that Node API.
- The types in the call's signature must be in the Node API you build for.
- Test both ways on real servers: one without the call and one with it.

### Releasing on GitHub

A server installs a plugin from a **GitHub release** of its repository, and looks for newer GitHub releases to update it. Each repo here has `release.sh`:

```sh
./release.sh --dry-run      # build, check, and say what would be released
./release.sh                # tag v<version> and create the GitHub release with the jar attached
```

It builds with the tests (`mvn clean verify`), reads the descriptor back from the built jar, checks that the repository it names is this one and that the tag `v<version>` is new, and creates the GitHub release with exactly one plugin jar attached. To release a new plugin version, raise `<version>` in the pom, commit, push, and run it. A version with a pre-release part (`1.3.0-rc.1`) becomes a GitHub pre-release, which servers install only when asked for by tag.

What a server checks before it loads anything from a GitHub release: it fetches only from GitHub's API and download hosts over HTTPS; the jar is within its size limit (50 MB by default); its SHA-256 matches the digest GitHub publishes for the asset; it is a valid jar with a descriptor naming the repository it was fetched from, and the tag is its plugin version; it was built for a Node API version the server supports; and it declares at least one node type or service type. The release must have exactly one plugin jar (sources and javadoc jars are ignored).

These checks prove the jar is a well-formed plugin from the repository it names. They cannot prove it is safe: a plugin is Java with the server's full rights. Servers install without a confirmation only from their **trusted sources**, GitHub accounts the server's owner lists in the Plugins tab (a new server starts with `modcron`); a private repository needs a read token for its trusted source there; for any other account its name must be typed again, and its plugins cannot auto-update.

## 13. Rough edges

Where the Node API made something awkward or surprising, honestly, in rough order of how much it cost. Written during the v0.2 build; the notes in italics say what has changed since.

1. **`showWhen` was one `field=value`.** I wrote `mode!=...` in Batch and Join before noticing it silently never matched, and for a while forms showed every operation's fields. Several values and `!=` have since landed in the UI. A wrong `showWhen` (unknown field, value not among the options) is still not reported anywhere; only the catalogue tests here catch it. *The engine should reject it at load.* *Since fixed: the engine refuses a malformed `showWhen`, one naming an unknown field, or a value a select or boolean cannot have, when the node type loads (the plugin problem names the class and field).*
2. **Config detection through a generic base class** gave `NoConfig` and a node with no fields, with no error or warning. *Fixed in the engine since.*
3. **`Outputs.error` and a `NodeError` are all-or-nothing for the messages being processed.** *Fixed for the new waiting style by `andError`; it remained true for `awaitNext` handlers until then, and Join as first written had to join an incomplete group instead of failing it.*
4. **You can only emit by returning**, so a node using `awaitNext` cannot release a finished group while waiting for another. *Inbox look/take/"not yet" is the answer, and Join, Delay-from-a-path and keyed Batch now use it; I would prefer it to be the only way to write such nodes, as `awaitNext` is easy to use wrongly.* The offered message's arrival time is `Message.arrivedAt()`, the same clock as the waiting messages' (`previous(1).at()` only if it is null).
5. **No official fake host.** `NodeTester` runs one message in simulate mode; anything about waiting, time, triggers, context, retries or WebSocket needs a hand-written `TestHost` (about 300 lines here, copied into two repos, plus `TestMessage`). When simulated `awaitNext` returns `null`, so `NodeTester` cannot exercise a waiting node at all. An officially supported test host would save every plugin author this. *Since fixed for most of it: `NodeHarness` (artifact `modcron-node-testing`) runs one node type in a real engine with scripted inputs, a controllable clock and fake HTTP, schedule and WebSocket sources, and handles waiting nodes and triggers. Services and access tokens followed. Still missing: faked outbound WebSocket connections.*
6. **Defaults are not applied to a config you build by hand**, only by the binder. Every node therefore repeats `x == null ? default : x`, and the default lives twice (in `@Field(defaultValue)` and in code), in JSON-in-a-string form: `defaultValue = "\"payload.reply\""`. Easy to get out of step. *Partly fixed: `Configs.defaults(type)` and `Configs.build(type, values)` build a record exactly as the binder does, so tests no longer have to repeat defaults. Node code still needs `x == null ? default : x` for anything not built that way, and the default is still JSON-in-a-string.*
7. **Records are positional.** Adding a config field breaks every test that builds the record, in every repo. I added secondary constructors with the old arity; the binder coped, but nothing says it is supported. *Partly fixed: tests that use `Configs.build(type, Map.of(...))` name their fields and are not broken by a new one. Node code and tests that call the constructor still are.*
8. **Nested records** were shown as a raw JSON box before groups; repeating the same fields in two nodes (MQTT In and Out) means duplicating the components and sharing the help through constants. *Groups fix most of it.*
9. **`Path`**: `read` returns Java `null` for absent but a `NullNode` for a JSON null, and `write(message, null)` removes while `write(message, NullNode)` sets null: two similar-looking nothings. Reading from `history[...]` returns copies. No way to ask for a value *with a default*.
10. **A message has no metadata area.** To carry Split's group/index/count I used tags, which are meant for routing and show in the UI. The reserved tag format works but is a convention, not a feature (already logged as a design question).
11. **No arrival time on a message.** Delay measures from `previous(1).at()`, the time the previous node finished, which is close but not the same (it includes time in the inbox, which is what I wanted, but also anything before that). *Since fixed: `Message.arrivedAt()` gives when the message entered this node's inbox.*
12. **Triggers have no first-run hook and no overlap protection.** `schedule().every` runs after one interval and on time even if the last tick still runs, so every poller writes its own immediate first poll and its own lock.
13. **Failing a trigger is blunt.** `host.fail` counts as a crash and three make the trigger hard failed. There is no "unhealthy, still trying" status for a trigger that is retrying a broker or an API. I made MQTT In and the delta pollers log and retry, and fail only for errors that cannot go away; Monitor shows nothing of the retrying.
14. **Services** arrived and removed the repeated broker/endpoint fields. Two small things: `NodeTester` has no way to supply a service, so a node that needs one cannot be run through it (I dropped those engine tests and rely on the catalogue test and a hand-made host); and a service record that is not `public` is refused at load, which the compiler does not tell you. *The first is fixed: `NodeTester` and `NodeHarness` supply services and access tokens. The second still stands.*
15. **Everything is in memory.** Attachments are byte arrays; there is no stream-through for a download from one place to an upload to another. The nodes cap or document sizes (HTTP Request 10 MB, Mail attachments 3 MB, Files upload pieces of 3.75 MB), but a flow that moves a 500 MB file will not work.
16. **`Context` values are shared `JsonNode`s** with no copy on read; a node that mutates one corrupts what the next message sees. The rule is "read-only" and nothing enforces it.
17. **Logging has no per-message context in a trigger**, and `Logger` has no structured fields; lines are only strings.
18. **Annotation processing needs `<proc>full</proc>` on JDK 23+**, easy to miss; without it the jar loads through the fallback scan, hiding the mistake until the index is needed.
19. **Time units are not uniform**: standard nodes use plain seconds in `Integer`/`Double` fields (a logged decision) while `FieldKind.DURATION` and `java.time.Duration` exist; Microsoft's polling interval is seconds, Delay's is a fractional `Double`. A plugin author cannot tell which is the house style.
20. **Jar size has no guard.** The standard nodes jar is 38 MB because GraalVM JS is shaded in, and every plugin author has to watch their own size by hand.
