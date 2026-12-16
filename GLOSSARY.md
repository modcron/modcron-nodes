# Glossary

The words of the standard nodes, as their help, settings and errors use them. Modcron's own glossary (node, node type, message, path and so on) comes first; these are the terms of this plugin's node types.

**Aggregate** (List) — Turns a list of records into one list per field (`{"total": [3, 4]}`). Making one list out of several messages is Batch or Join.
_Avoid_: merge

**Combine Lists** — A processing node that makes one list of two lists of one message: append, by-position (the shorter list decides) or by-key (Keep: only-matches, all-of-a, everything). When both elements have a field, B's value wins.
_Avoid_: merge, join (Join is the node that puts messages together)

**Compare Lists** — A processing node that matches two lists of one message on a key field and sends each set on its own output: in-both, only-in-a, only-in-b and different (`{a, b}` pairs). An empty set sends nothing.
_Avoid_: diff, merge

**Element** — One value of a list in a message. A **field** of an element is a path inside it, such as `customer.id` or `tags[0]`; an empty field is the element itself.
_Avoid_: item, entry

**List** (node) — A processing node that works on the list at a path in the message: sort, limit, remove duplicates, aggregate (one list per field) or summarize (count, sum, average and so on, over the whole list or per group). The result is written at a path; one message leaves.
_Avoid_: items, Item Lists

**markdown-to-html** (Transform) — Turns Markdown into HTML: CommonMark with GitHub's tables and strikethrough. HTML written in the Markdown is shown as text unless *Allow raw HTML* is on.

**Memory watch** (JS Function) — While a script runs, a check every few milliseconds of the heap the server holds after a garbage collection; when it is past its bound (90% of the largest heap, 85% on G1), the scripts running then are stopped, whatever their time limit, and their messages go to the error output in words. One for the whole server, and it looks only while a script runs. It cannot tell which script filled the memory, so its words are true for any script it stops.
_Avoid_: memory limit, heap limit (no script has a fixed amount)

**Stores** (JS Function) — The list of stores a script may use with `store('name')`: `orders` for a store of the flow's namespace, `server/orders` (`Server › orders` in the field) for one of the server. A store (Modcron's term: a named set of records, each a text key and a JSON value) not in the list throws `StoreUnavailable`. Never filled from the code; the draft check warns about a `store('x')` it does not list.
_Avoid_: database, table, bucket, collection, key-value store

**Summarize** (List) — Works out figures over a list (count, count-unique, sum, average, min, max, concatenate), optionally per value of Group by.

**Script time limit** (JS Function) — How long the script's own run may take on one message (1,000 ms by default); past it the script is stopped and the message goes to the error output. Setting up the script's environment and compiling the code are not counted: they have a bound of their own, 30 seconds. The engine's time limit per message (an engine setting every node has) still applies to the node's whole handling of the message, starting included; whichever ends first stops it.
