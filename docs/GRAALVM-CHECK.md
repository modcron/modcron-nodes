# GraalVM JavaScript check (2026-12-02)

Checked for the JS Function node. Code: a throwaway Maven project, not kept.

**Setup:** Temurin 27.0.1.1 (a standard Java runtime, not GraalVM), `org.graalvm.polyglot:polyglot` and `js-community` 25.0.1 from Maven Central, compiled with release 26.

| Question | Result |
|---|---|
| Does it run on Java 27? | **Yes.** It runs in interpreter-only mode (no Graal compiler on this runtime). The JVM prints `sun.misc.Unsafe` deprecation warnings from Truffle; they are harmless. Set `engine.WarnInterpreterOnly=false` to silence the engine's own warning. |
| Speed | Calling a small function 10,000 times: 708 ms in a fresh context (cold), 43 to 70 ms once warm. Roughly 5 µs per call warm. Fine for v0.1. |
| Startup cost | A shared `Engine` with `Source` caching keeps new contexts cheap. One context per node, one engine per plugin. |
| Sandbox: Java classes | Blocked by default: `Java` and `require` are not defined. Keep `allowAllAccess(false)` and `allowHostAccess` off. |
| Script time limit | Works without a paid edition: a watchdog calls `context.close(true)` after the limit. The script ends with `PolyglotException.isCancelled()` true (measured 506 ms for a 500 ms limit). |
| Memory limit and statement limit | **Not available.** `sandbox.MaxHeapMemory`, `sandbox.MaxCPUTime` and `sandbox.MaxStatements` need Truffle Enterprise (Oracle GraalVM only). A runaway allocation can still exhaust the server's heap; only the time limit is enforced. |

**Consequence for JS Function:** the node enforces a time limit per message itself (watchdog). Memory was not limited at first; the node now has a script memory check of its own (README, JS Function). The engine's own time limit per message (10 minutes by default) is the outer bound.
