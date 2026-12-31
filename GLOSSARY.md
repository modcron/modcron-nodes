# Glossary

The words of the standard nodes, as their help, settings and errors use them. Modcron's own glossary (node, node type, message, path and so on) comes first; these are the terms of this plugin's node types.

**Aggregate** (List) — Turns a list of records into one list per field (`{"total": [3, 4]}`). Making one list out of several messages is Batch or Join.
_Avoid_: merge

**Attachments** (node) — A processing node that works on a message's attachments, one operation per node: rename (also sets the content type), remove, to-attachment (a value in the payload becomes an attachment), to-payload (an attachment becomes a value in the payload), list, or split (one message for each attachment, marked the way Split marks its parts, so Join counts them). It never changes an attachment's content: Zip, Compress and Encrypt do that.
_Avoid_: files (an attachment is data on a message, not a file in a file area), Attachment Manager

**Caller key** (HTTP In, HTTP Stream In) — The text a caller sends to be let in, when *Callers need a key* is on. It is looked up as the key of a record in the store of caller keys; if there is a record, the caller is let in, and the record's value is the message's `payload.caller`. Not an access key, which opens Modcron's own API.
_Avoid_: access key, API key (except as an example in help), token

**Combine Lists** — A processing node that makes one list of two lists of one message: append, by-position (the shorter list decides) or by-key (Keep: only-matches, all-of-a, everything). When both elements have a field, B's value wins.
_Avoid_: merge, join (Join is the node that puts messages together)

**Compare Lists** — A processing node that matches two lists of one message on a key field and sends each set on its own output: in-both, only-in-a, only-in-b and different (`{a, b}` pairs). An empty set sends nothing.
_Avoid_: diff, merge

**Can never fit** (JSON body or message) — One that this server can never take, however much is free: its value needs more working memory than the server can ever give one node, or the message is larger than all the inboxes may hold. HTTP In and HTTP Stream In answer 413 with no `Retry-After`; WebSocket In closes with 1009. A 503 (WebSocket: 1013) means "try again later"; this does not.
_Avoid_: too big, too large (except in the status names), rejected

**Element** — One value of a list in a message. A **field** of an element is a path inside it, such as `customer.id` or `tags[0]`; an empty field is the element itself.
_Avoid_: item, entry

**List** (node) — A processing node that works on the list at a path in the message: sort, limit, remove duplicates, aggregate (one list per field) or summarize (count, sum, average and so on, over the whole list or per group). The result is written at a path; one message leaves.
_Avoid_: items, Item Lists

**Not read** (MQTT In) — A message the server cannot hold (at QoS 1 or 2: no room in its connections memory until the flow takes it; at QoS 0: no working memory while it is read and built on) is not read: the connection to the broker is closed before the message's body arrives, the message is not acknowledged, and the node says its size, topic and why. Not dropped: a dropped message was read (and, at QoS 1 or 2, acknowledged).
_Avoid_: rejected, too big

**markdown-to-html** (Transform) — Turns Markdown into HTML: CommonMark with GitHub's tables and strikethrough. HTML written in the Markdown is shown as text unless *Allow raw HTML* is on.

**Stores** (JS Function) — The list of stores a script may use with `store('name')`: `orders` for a store of the flow's namespace, `server/orders` (`Server › orders` in the field) for one of the server. A store (Modcron's term: a named set of records, each a text key and a JSON value) not in the list throws `StoreUnavailable`. Never filled from the code; the draft check warns about a `store('x')` it does not list.
_Avoid_: database, table, bucket, collection, key-value store

**Summarize** (List) — Works out figures over a list (count, count-unique, sum, average, min, max, concatenate), optionally per value of Group by.

**Script time limit** (JS Function) — How long the script's own run may take on one message (1,000 ms by default); past it the script is stopped and the message goes to the error output. Setting up the script's environment and compiling the code are not counted: they have a bound of their own, 30 seconds. The time the server makes the script wait for its turn to compute is not counted either (on a server that makes scripts take turns); waits the script asks for itself (a store, a log) are. The node's time limit per message ("Time limit per message (seconds)" in its Engine settings tab) still applies to the node's whole handling of the message, starting included; whichever ends first stops it. A script stopped while it waits for the server ends only when that wait returns; the stop itself does not hold up the stopping of other scripts.
