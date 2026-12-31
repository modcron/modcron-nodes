// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** One realm per worker, kept from message to message, with frozen globals and built-ins. */
class JsFunctionRealmTest {
  final JsFunction node = new JsFunction();

  @AfterEach
  void bounds() {
    JsFunction.realmMessages = 10_000;
    JsFunction.realmIdleMillis = 60_000;
    JsFunction.realmBuilt = null;
    JsFunction.realmKept = null;
  }

  JsFunction.Config cfg(String code) {
    return new JsFunction.Config(code, null, null, JsTestLimits.GENEROUS_MILLIS);
  }

  JsonNode payload(String code) throws Exception {
    return node.onMessage(TestMessage.of("{}"), new TestHost<>(cfg(code)))
        .emissions()
        .getFirst()
        .message()
        .payload();
  }

  NodeError error(String code) {
    try {
      node.onMessage(TestMessage.of("{}"), new TestHost<>(cfg(code)));
    } catch (NodeError e) {
      return e;
    } catch (Exception e) {
      throw new AssertionError(e);
    }
    throw new AssertionError("no error for: " + code);
  }

  long made() {
    return JsFunction.realmsMade.get();
  }

  @Test
  void aWorkerKeepsOneRealmFromMessageToMessage() throws Exception {
    var host = new TestHost<>(cfg("message.payload.n = (message.payload.n || 0) + 1; return message;"));
    node.onMessage(TestMessage.of("{}"), host);
    long before = made();
    for (int i = 0; i < 200; i++) {
      var out = node.onMessage(TestMessage.of("{\"n\":" + i + "}"), host);
      assertThat(out.emissions().getFirst().message().payload().get("n").asInt()).isEqualTo(i + 1);
    }
    assertThat(made()).isEqualTo(before);
  }

  @Test
  void anUndeclaredNameIsAnErrorThatNamesItAlsoInASloppyScript() throws Exception {
    String hint = " (To keep a value between messages use context.flow or context.node.)";
    assertThat(error("total = 0; return message;").getMessage())
        .isEqualTo(
            "The script failed: ReferenceError: `total` is not declared: write `let total = …`."
                + hint);
    assertThat(error("for (i = 0; i < 2; i++) {} return message;").getMessage())
        .contains("`i` is not declared: write `let i = …`.");
    assertThat(error("globalThis.seen = []; return message;").getMessage())
        .contains("`seen` is not declared");
    assertThat(error("this.seen = []; return message;").getMessage())
        .contains("`seen` is not declared");
    // a global that is there is a built-in: changing it is ignored, or an error in strict mode
    assertThat(payload("JSON = null; console = null; return {payload: typeof JSON};").asString())
        .isEqualTo("object");
    assertThat(error("'use strict'; JSON = null; return message;")).hasMessageContaining("TypeError");
    assertThat(error("Object.defineProperty(globalThis, 'x', {value: 1}); return message;"))
        .hasMessageContaining("TypeError");
    // in strict mode JavaScript says it first
    assertThat(error("'use strict'; total = 0; return message;").getMessage())
        .contains("ReferenceError")
        .contains("total");
  }

  @Test
  void theDraftCheckWarnsAboutAnUndeclaredNameInTheSameWords() {
    var problems = node.validate(cfg("total = 0; total++; JSON = 1; return message;"), null);
    assertThat(problems).hasSize(2);
    assertThat(problems)
        .allSatisfy(
            p -> {
              assertThat(p.severity()).isEqualTo(com.modcron.node.Severity.WARNING);
              assertThat(p.field()).isEqualTo("code");
            });
    assertThat(problems.get(0).message())
        .isEqualTo(
            "`total` is not declared: write `let total = …`. (To keep a value between messages"
                + " use context.flow or context.node.)");
    assertThat(problems.get(1).message()).startsWith("`JSON` is a global, and globals cannot");
    assertThat(node.validate(cfg("let total = 0; total++; return message;"), null)).isEmpty();
    // a new name on the global object gets the run time's words, not a built-in's
    assertThat(node.validate(cfg("globalThis.gx = 1; return message;"), null))
        .extracting(com.modcron.node.Problem::message)
        .containsExactly(
            "`gx` is not declared: write `let gx = …`. (To keep a value between messages use"
                + " context.flow or context.node.)");
    // at most five names, then one line for the rest
    var many = node.validate(cfg("a=1; b=1; c=1; d=1; e=1; f=1; g=1; return message;"), null);
    assertThat(many).hasSize(6);
    assertThat(many.getLast().message())
        .isEqualTo("2 more assignments to an undeclared name or a built-in.");
  }

  @Test
  void theDraftCheckWarnsAboutAChangeToABuiltInWhichIsIgnored() throws Exception {
    String code =
        "Array.prototype.last = function(){ return this[this.length - 1]; };"
            + " Math.random = function(){ return 4; }; JSON.secret = 1;"
            + " String.prototype.trim = null; Object.prototype.x = 1;"
            + " return {payload: [[1, 2].last === undefined, Math.random() !== 4, JSON.secret]};";
    var problems = node.validate(cfg(code), null);
    assertThat(problems).extracting(com.modcron.node.Problem::message)
        .containsExactly(
            JsFunction.builtInWords("Array.prototype.last"),
            JsFunction.builtInWords("Math.random"),
            JsFunction.builtInWords("JSON.secret"),
            JsFunction.builtInWords("String.prototype.trim"),
            JsFunction.builtInWords("Object.prototype.x"));
    assertThat(JsFunction.builtInWords("Math.random"))
        .isEqualTo(
            "`Math.random = …` changes a built-in, and built-ins cannot be changed: the assignment"
                + " is ignored (an error in strict mode). Use a function or a variable of your own"
                + " instead. (To keep a value between messages use context.flow or context.node.)");
    // at run time the writes are ignored, as the words say
    assertThat(payload(code).toString()).isEqualTo("[true,true,null]");
    // a script's own object, or a name it declares, is not a built-in
    assertThat(
            node.validate(
                cfg("var Math = {}; Math.random = 1; var o = {}; o.prototype = 1;"
                    + " message.payload.JSON = 1; return message;"),
                null))
        .isEmpty();
  }

  @Test
  void symbolForIsRefusedInWordsAndSymbolsOtherwiseWork() throws Exception {
    assertThat(error("Symbol.for('k'); return message;").getMessage())
        .isEqualTo(
            "The script failed: TypeError: Symbol.for keeps every key for the life of the server,"
                + " so a JS Function cannot use it: use a local Symbol() or a string key.");
    assertThat(
            payload(
                    "var s = Symbol('k'); var o = {}; o[s] = 1;"
                        + " return {payload: [Symbol.keyFor(s) === undefined, o[s],"
                        + " typeof Symbol.iterator]};")
                .toString())
        .isEqualTo("[true,1,\"symbol\"]");
  }

  @Test
  void aScriptsOwnVariablesAndFunctionsStayPerMessage() throws Exception {
    String code =
        "var a = (typeof a === 'undefined') ? 1 : 99; let b = 2; const c = 3;"
            + " function f(){ return a + b + c; } message.payload = {v: f()}; return message;";
    assertThat(payload(code).get("v").asInt()).isEqualTo(6);
    assertThat(payload(code).get("v").asInt()).isEqualTo(6);
  }

  @Test
  void builtInsCannotBeChangedAndNothingCarriesOver() throws Exception {
    // A sloppy script's change to a frozen built-in is ignored, as JavaScript does.
    assertThat(
            payload(
                    "Array.prototype.sum = function(){ return 1; }; JSON.parse = null;"
                        + " Math.PI = 3; return {payload: {sum: typeof [].sum, pi: Math.PI}};")
                .toString())
        .isEqualTo("{\"sum\":\"undefined\",\"pi\":3.141592653589793}");
    assertThat(payload("return {payload: {sum: typeof [].sum, p: typeof JSON.parse}};").toString())
        .isEqualTo("{\"sum\":\"undefined\",\"p\":\"function\"}");
    // In strict mode it is an error.
    assertThat(error("'use strict'; Array.prototype.sum = 1; return message;"))
        .hasMessageContaining("TypeError");
    // A prototype property a script may give its own objects says so on the prototype itself.
    assertThat(error("Error.prototype.name = 'x'; return message;").getMessage())
        .contains("Error.prototype.name is a built-in, and built-ins cannot be changed.");
    assertThat(error("Object.prototype.toString = null; return message;").getMessage())
        .contains("Object.prototype.toString is a built-in");
    // The function itself keeps nothing (arguments.callee in a sloppy script).
    payload("arguments.callee.kept = 5; return message;");
    assertThat(payload("return {payload: {k: typeof arguments.callee.kept}};").toString())
        .isEqualTo("{\"k\":\"undefined\"}");
  }

  /** The globals are accessors now, so the walk reads each one's value too. */
  @Test
  void everyObjectReachableFromTheGlobalsIsFrozen() throws Exception {
    String code =
        "var seen = new Set(), open = [], stack = [globalThis].concat("
            + " Reflect.ownKeys(globalThis).map(function(k){ return globalThis[k]; }));"
            + " while (stack.length) { var o = stack.pop();"
            + " if ((typeof o !== 'object' && typeof o !== 'function') || o === null || seen.has(o))"
            + " continue; seen.add(o); if (!Object.isFrozen(o)) open.push(String(o).slice(0, 40));"
            + " var ds = Object.getOwnPropertyDescriptors(o);"
            + " Reflect.ownKeys(ds).forEach(function(k){ var d = ds[k];"
            + " if ('value' in d) stack.push(d.value); else stack.push(d.get, d.set); });"
            + " stack.push(Object.getPrototypeOf(o)); }"
            + " return {payload: {objects: seen.size, open: open}};";
    JsonNode p = payload(code);
    assertThat(p.get("objects").asInt()).isGreaterThan(600);
    assertThat(p.get("open").toString()).isEqualTo("[]");
  }

  @Test
  void aScriptMayStillGiveItsOwnObjectsAPrototypesPropertyNames() throws Exception {
    String code =
        "var e = new TypeError('m'); e.name = 'Mine'; e.message = 'n';"
            + " var o = {}; o.toString = function(){ return 'T'; }; o.valueOf = function(){ return 7; };"
            + " function P(){} P.prototype.toString = function(){ return 'P'; };"
            + " function C(){} C.prototype = Object.create(P.prototype); C.prototype.constructor = C;"
            + " class Q { toString(){ return 'Q'; } } var f = function(){};"
            + " f.toString = function(){ return 'F'; }; var a = [1]; a.toString = function(){ return 'A'; };"
            + " return {payload: {e: String(e), o: String(o), v: o + 1, p: String(new P()),"
            + " c: new C().constructor === C, q: String(new Q()), f: String(f), a: String(a),"
            + " plain: String({}), arr: [1, 2].toString()}};";
    assertThat(payload(code).toString())
        .isEqualTo(
            "{\"e\":\"Mine: n\",\"o\":\"T\",\"v\":8,\"p\":\"P\",\"c\":true,\"q\":\"Q\","
                + "\"f\":\"F\",\"a\":\"A\",\"plain\":\"[object Object]\",\"arr\":\"1,2\"}");
    // a primitive's property is ignored as before
    assertThat(payload("'s'.toString = 1; return {payload: 's'.toString()};").asString())
        .isEqualTo("s");
  }

  @Test
  void consoleCountsAndTimersStartAfreshForEveryMessage() throws Exception {
    var one = new TestHost<>(cfg("console.count(); console.count('x'); return message;"));
    node.onMessage(TestMessage.of("{}"), one);
    var two = new TestHost<>(cfg("console.count(); console.timeEnd('t'); return message;"));
    node.onMessage(TestMessage.of("{}"), two);
    assertThat(one.logLines).containsExactly("info: default: 1", "info: x: 1");
    assertThat(two.logLines).containsExactly("info: default: 1");
  }

  @Test
  void eachMessageWritesOnlyToItsOwnLog() throws Exception {
    var one = new TestHost<>(cfg("print('one'); console.log('one'); return message;"));
    var two = new TestHost<>(cfg("printErr('two'); log.info('two'); return message;"));
    node.onMessage(TestMessage.of("{}"), one);
    node.onMessage(TestMessage.of("{}"), two);
    assertThat(one.logLines).containsExactly("info: one", "info: one");
    assertThat(two.logLines).containsExactly("error: two", "info: two");
  }

  @Test
  void aScriptsOwnThrowKeepsTheRealmAndLeavesNothingForTheNext() throws Exception {
    payload("return message;");
    long before = made();
    String half =
        "var big = []; for (var i = 0; i < 1000; i++) { big.push({i: i}); }"
            + " try { kept = big; } catch (e) {} try { globalThis.kept = big; } catch (e) {}"
            + " try { Object.prototype.kept = big; } catch (e) {} Array.prototype.kept = big;"
            + " JSON.kept = big; /(x+)/.exec('xxxx' + big.length);"
            + " throw new Error('half way');";
    assertThatThrownBy(() -> payload(half)).hasMessageContaining("half way");
    String look =
        "return {payload: {g: typeof kept, gt: typeof globalThis.kept, o: typeof ({}).kept,"
            + " a: typeof [].kept, j: typeof JSON.kept, m: RegExp.lastMatch, p: RegExp.$1,"
            + " keys: Object.keys(globalThis).length}};";
    JsonNode p = payload(look);
    assertThat(p.toString())
        .isEqualTo(
            "{\"g\":\"undefined\",\"gt\":\"undefined\",\"o\":\"undefined\",\"a\":\"undefined\","
                + "\"j\":\"undefined\",\"m\":\"\",\"p\":\"\",\"keys\":"
                + p.get("keys").asInt()
                + "}");
    assertThat(made()).isEqualTo(before); // the same realm
    // a syntax error keeps it too
    assertThatThrownBy(() -> payload("var = ;")).hasMessageContaining("Syntax");
    assertThat(made()).isEqualTo(before);
    // a returned value that is not a message is the node's refusal, not a failure
    assertThatThrownBy(() -> payload("return 5;")).isInstanceOf(NodeError.class);
    payload("return message;");
    assertThat(made()).isEqualTo(before);
  }

  @Test
  void aStackThatRunsOutIsTheScriptsOwnErrorAndTheRealmGoesOn() throws Exception {
    payload("return message;");
    long before = made();
    assertThatThrownBy(() -> payload("function f(n){ return f(n + 1) + 1; } return f(0);"))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("The script failed: RangeError");
    assertThat(payload("return {payload: {ok: true}};").get("ok").asBoolean()).isTrue();
    assertThat(made()).isEqualTo(before);
  }

  /**
   * The realm outlives the message, so the bridge to the logs it is handed for one message is let
   * go when the script returns: it holds the message's host, and with it what the message holds.
   */
  @Test
  void aMessagesBridgeToItsLogsIsNotKeptAfterTheScriptReturns() throws Exception {
    var made = new java.util.concurrent.atomic.AtomicReference<java.lang.ref.WeakReference<Object>>();
    JsFunction.flowLogsMade = b -> made.set(new java.lang.ref.WeakReference<>(b));
    try {
      payload("return message;");
    } finally {
      JsFunction.flowLogsMade = null;
    }
    var kept = made.get();
    assertThat(kept).isNotNull();
    for (int i = 0; i < 50 && kept.get() != null; i++) {
      System.gc();
      Thread.sleep(20);
    }
    assertThat(kept.get()).as("the bridge of a message already handled").isNull();
  }

  @Test
  void theLastRegularExpressionsInputIsNotKept() throws Exception {
    payload("/(a+)b/.exec('x'.repeat(1000000) + 'aab'); return message;");
    assertThat(payload("return {payload: [RegExp.lastMatch, RegExp.$1, RegExp.input]};").toString())
        .isEqualTo("[\"\",\"\",\"\"]");
    // within its own message a script still reads them
    assertThat(payload("/(a+)b/.exec('xaab'); return {payload: RegExp.$1};").asString())
        .isEqualTo("aa");
  }

  /**
   * Nothing a script does can grow a frozen realm that a test could use here: its globals and
   * built-ins are frozen, RegExp's last input is let go after every message, and compiled code
   * and regular expressions are not kept per realm (6,000 messages compiling a new 100 KB function
   * and a new regular expression each ran in one realm at 128 MB). Symbol.for keeps every key, but
   * in the engine, shared by every realm, so a new realm gives none of it back. So this lowers the
   * bound to show that the check reads the heap and replaces the realm.
   */
  @Test
  void aFullHeapMakesANewRealmOnceItHasHandledItsFewestMessages() throws Exception {
    double bound = JsFunction.heapBound;
    int fewest = JsFunction.heapRealmMessages;
    try {
      JsFunction.heapBound = 0.0; // any heap is "full"
      JsFunction.heapRealmMessages = 3;
      payload("return message;");
      System.gc(); // so there is a collection to read
      assertThat(JsFunction.HeapAfterCollection.used()).isPositive();
      long before = made();
      payload("return message;");
      payload("return message;"); // its 3rd message (or later): replaced after it
      payload("return message;");
      assertThat(made()).isGreaterThan(before);
    } finally {
      JsFunction.heapBound = bound;
      JsFunction.heapRealmMessages = fewest;
    }
  }

  @Test
  void theTimeLimitMakesANewRealm() throws Exception {
    payload("return message;");
    long before = made();
    var config = new JsFunction.Config("while(true){}", null, null, JsTestLimits.RUNAWAY_MILLIS);
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(config)))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("time limit");
    assertThat(payload("return {payload: {ok: true}};").get("ok").asBoolean()).isTrue();
    assertThat(made()).isEqualTo(before + 1);
    // the replaced realm's own tasks may still be on their way out of the queue
    long end = System.nanoTime() + java.time.Duration.ofSeconds(30).toNanos();
    while (JsFunction.watchdogQueued() > 0 && System.nanoTime() < end) Thread.sleep(5);
    assertThat(JsFunction.watchdogQueued()).isZero();
  }

  /**
   * Building and freezing a realm (the first message, or the first after the idle release) can take
   * a second on a small board: the script's time limit starts only once the realm is there.
   */
  @Test
  void buildingTheRealmIsNotCountedAgainstTheTimeLimit() throws Exception {
    JsFunction.realmIdleMillis = 100;
    JsFunction.realmBuilt =
        () -> {
          try {
            Thread.sleep(400);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    var host = new TestHost<>(new JsFunction.Config("return {payload: 1};", null, null, 50));
    var n = new JsFunction();
    n.start(host);
    try {
      long before = made();
      assertThat(n.onMessage(TestMessage.of("{}"), host).emissions()).hasSize(1); // first
      for (int i = 0; i < 100 && n.hasRealm(); i++) {
        Thread.sleep(50);
      }
      assertThat(n.hasRealm()).isFalse();
      assertThat(n.onMessage(TestMessage.of("{}"), host).emissions()).hasSize(1); // after idle
      assertThat(made()).isEqualTo(before + 2);
      // the limit still stops the script itself
      var runaway = new TestHost<>(new JsFunction.Config("while(true){}", null, null, 50));
      assertThatThrownBy(() -> n.onMessage(TestMessage.of("{}"), runaway))
          .hasMessageContaining("time limit of 50 ms");
    } finally {
      n.stop(host);
    }
  }

  @Test
  void aRealmIsReplacedAfterItsMessages() throws Exception {
    JsFunction.realmMessages = 5;
    payload("return message;"); // the 1st message of a realm
    long before = made();
    for (int i = 0; i < 4; i++) {
      payload("return message;");
    }
    assertThat(made()).isEqualTo(before);
    payload("return message;"); // the 6th: a new realm
    assertThat(made()).isEqualTo(before + 1);
  }

  @Test
  void aStoppedNodeKeepsNoRealmAndANewInstanceMakesItsOwn() throws Exception {
    var host = new TestHost<>(cfg("return message;"));
    var n = new JsFunction();
    n.start(host);
    n.onMessage(TestMessage.of("{}"), host);
    n.onMessage(TestMessage.of("{}"), host);
    long before = made();
    n.stop(host);
    var again = new JsFunction();
    again.start(host);
    again.onMessage(TestMessage.of("{}"), host);
    assertThat(made()).isEqualTo(before + 1);
    // a handler after the stop does not keep one either
    n.onMessage(TestMessage.of("{}"), host);
    n.onMessage(TestMessage.of("{}"), host);
    assertThat(made()).isEqualTo(before + 3);
    again.stop(host);
  }

  @Test
  void anIdleRealmIsClosedSoAnIdleNodeHoldsNone() throws Exception {
    JsFunction.realmIdleMillis = 200;
    var host = new TestHost<>(cfg("return message;"));
    var n = new JsFunction();
    n.start(host);
    try {
      n.onMessage(TestMessage.of("{}"), host);
      long before = made();
      n.onMessage(TestMessage.of("{}"), host); // kept while it is used
      assertThat(made()).isEqualTo(before);
      assertThat(n.hasRealm()).isTrue();
      for (int i = 0; i < 100 && n.hasRealm(); i++) {
        Thread.sleep(50);
      }
      assertThat(n.hasRealm()).isFalse(); // idle: closed and let go
      var out = n.onMessage(TestMessage.of("{\"n\":1}"), host); // the next message makes a new one
      assertThat(out.emissions().getFirst().message().payload().get("n").asInt()).isEqualTo(1);
      assertThat(made()).isEqualTo(before + 1);
    } finally {
      n.stop(host);
    }
    assertThat(n.hasRealm()).isFalse();
  }

  @Test
  void aRealmInUseIsNeverReleasedAndMessagesRacingTheReleaseAllHaveTheirResult()
      throws Exception {
    // A call longer than the idle time keeps its realm.
    JsFunction.realmIdleMillis = 20;
    var slow = new TestHost<>(cfg(
        "var t = Date.now(); while (Date.now() - t < 300) {} return {payload: {ok: 1}};"));
    var n = new JsFunction();
    n.start(slow);
    try {
      n.onMessage(TestMessage.of("{}"), slow);
      long before = made();
      assertThat(
              n.onMessage(TestMessage.of("{}"), slow)
                  .emissions().getFirst().message().payload().get("ok").asInt())
          .isEqualTo(1);
      assertThat(made()).isLessThanOrEqualTo(before + 1); // released only between the calls
    } finally {
      n.stop(slow);
    }
    // Messages spaced around the idle time race the release: each has its result, none an error.
    JsFunction.realmIdleMillis = 1;
    var host = new TestHost<>(cfg("message.payload.n = message.payload.n + 1; return message;"));
    var m = new JsFunction();
    m.start(host);
    try {
      var random = new java.util.Random(7);
      for (int i = 0; i < 300; i++) {
        var out = m.onMessage(TestMessage.of("{\"n\":" + i + "}"), host);
        assertThat(out.emissions().getFirst().message().payload().get("n").asInt())
            .isEqualTo(i + 1);
        if (random.nextInt(3) == 0) {
          Thread.sleep(random.nextInt(3));
        }
      }
    } finally {
      m.stop(host);
    }
    assertThat(m.hasRealm()).isFalse();
  }

  @Test
  void aScriptEndedByTheNodeStoppingSaysSoNotTheTimeLimit() throws Exception {
    var host =
        new TestHost<>(cfg("if (message.payload.spin) { while (true) {} } return message;"));
    var n = new JsFunction();
    n.start(host);
    n.onMessage(TestMessage.of("{}"), host); // warmed up, and the realm made
    var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
    Thread t =
        Thread.ofPlatform()
            .start(
                () -> {
                  try {
                    n.onMessage(TestMessage.of("{\"spin\":true}"), host);
                  } catch (Exception e) {
                    failure.set(e);
                  }
                });
    Thread.sleep(300);
    n.stop(host);
    t.join(10_000);
    assertThat(failure.get())
        .isInstanceOf(com.modcron.node.NodeError.class)
        .hasMessage("The script was stopped: the node stopped while it ran.");
  }

  @Test
  void aNewRealmIsTheMessagesFromTheStartAndNeverReleasedUnderIt() throws Exception {
    // The release looks 1 ms after a realm is made; the message that asked for the realm comes to
    // it only 20 ms later. It must still have it: the release may not close a realm no message has
    // used yet.
    JsFunction.realmIdleMillis = 1;
    JsFunction.realmKept = () -> {
      try {
        Thread.sleep(20);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    var host = new TestHost<>(cfg("message.payload.n = message.payload.n + 1; return message;"));
    var m = new JsFunction();
    m.start(host);
    try {
      for (int i = 0; i < 10; i++) {
        var out = m.onMessage(TestMessage.of("{\"n\":" + i + "}"), host);
        assertThat(out.emissions().getFirst().message().payload().get("n").asInt())
            .isEqualTo(i + 1);
        Thread.sleep(10); // idle: the release closes the realm, so the next message makes one
      }
    } finally {
      JsFunction.realmKept = null;
      m.stop(host);
    }
  }

  @Test
  void aChangedCodeIsCompiledInTheSameRealm() throws Exception {
    payload("return message;");
    long before = made();
    assertThat(payload("return {payload: 1};").asInt()).isEqualTo(1);
    assertThat(payload("return {payload: 2};").asInt()).isEqualTo(2);
    assertThat(made()).isEqualTo(before);
  }
}
