// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.Problem;
import com.modcron.node.store.Store;
import com.modcron.node.store.StoreRefused.Reason;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.IntNode;
import tools.jackson.databind.node.JsonNodeFactory;

/**
 * A JS Function's stores through the real engine: the script's {@code store(name)} reaches only the
 * stores the Stores field lists, values cross as JSON both ways, each refusal is an ordinary Error
 * the script can catch with the store's words, and {@code update} runs its function again when the
 * record changed meanwhile.
 */
class JsStoresTest {
  static final Duration SOON = Duration.ofSeconds(10);
  static final JsonNodeFactory J = JsonNodeFactory.instance;

  static NodeHarness start(String code, String... stores) throws Exception {
    return NodeHarness.of(JsFunction.class)
        .config(
            Map.of(
                "code", code, "stores", List.of(stores), "timeoutMillis", JsTestLimits.GENEROUS_MILLIS))
        .start();
  }

  /** Runs the code on one message and gives the payload it sent on. */
  static JsonNode once(NodeHarness h, String payload) {
    h.send(payload);
    return h.next("out", SOON).payload();
  }

  // ------------------------------------------------------------ the README's examples

  @Test
  void dedupeLetsEachOrderThroughOnceAndForgetsItLater() throws Exception {
    String code =
        "if (!store('seen-orders').putIfAbsent(message.payload.id, Date.now(), { forgetAfter: '30d' }))"
            + " return null; return message;";
    try (NodeHarness h = start(code, "seen-orders")) {
      h.send("{\"id\": 104233}");
      assertThat(h.next("out", SOON).payload().path("id").asInt()).isEqualTo(104233);
      h.send("{\"id\": 104233}");
      h.send("{\"id\": 104234}");
      assertThat(h.next("out", SOON).payload().path("id").asInt())
          .as("the second 104233 is dropped")
          .isEqualTo(104234);
      var r = h.store("seen-orders").record("104233").orElseThrow();
      assertThat(r.expiresAt()).isEqualTo(r.updatedAt().plus(Duration.ofDays(30)));
    }
  }

  @Test
  void aCounterCountsEveryHit() throws Exception {
    String code =
        "message.payload = { count: store('counters').increment('page:' + message.payload.page, 1) };"
            + " return message;";
    try (NodeHarness h = start(code, "counters")) {
      assertThat(once(h, "{\"page\": \"home\"}").path("count").asInt()).isEqualTo(1);
      assertThat(once(h, "{\"page\": \"home\"}").path("count").asInt()).isEqualTo(2);
      assertThat(once(h, "{\"page\": \"about\"}").path("count").asInt()).isEqualTo(1);
      assertThat(h.store("counters").get("page:home").orElseThrow().asInt()).isEqualTo(2);
    }
  }

  @Test
  void theLastReadingPerSensorIsKeptAndReadBackAsJson() throws Exception {
    String code =
        "if (message.payload.read) { message.payload = store('last-reading').get(message.payload.read);"
            + " return message; }"
            + " store('last-reading').put(message.payload.topic, message.payload.reading); return message;";
    try (NodeHarness h = start(code, "last-reading")) {
      once(h, "{\"topic\": \"sensors/kitchen/temp\", \"reading\": {\"temp\": 21.5, \"ok\": true}}");
      once(h, "{\"topic\": \"sensors/kitchen/temp\", \"reading\": {\"temp\": 22, \"tags\": [\"a\"]}}");
      JsonNode back = once(h, "{\"read\": \"sensors/kitchen/temp\"}");
      assertThat(back.toString()).isEqualTo("{\"temp\":22,\"tags\":[\"a\"]}");
      assertThat(h.store("last-reading").get("sensors/kitchen/temp").orElseThrow().toString())
          .isEqualTo("{\"temp\":22,\"tags\":[\"a\"]}");
      assertThat(once(h, "{\"read\": \"sensors/hall/temp\"}").isNull())
          .as("a key with no record gives null")
          .isTrue();
    }
  }

  // ------------------------------------------------------------ the other calls

  @Test
  void everyCallGivesWhatTheHelpSays() throws Exception {
    String code =
        "const s = store('things'); const r = {};"
            + " r.v1 = s.put('a', {n: 1}, {forgetAfter: '1h'});"
            + " r.has = s.has('a'); r.hasNot = s.has('zz');"
            + " const rec = s.record('a'); r.recKey = rec.key; r.recValue = rec.value;"
            + " r.recVersion = rec.version; r.recExpires = rec.expiresAt !== null;"
            + " r.v2 = s.put('a', {n: 2}, {ifVersion: rec.version});"
            + " r.absent1 = s.putIfAbsent('b', 'x'); r.absent2 = s.putIfAbsent('b', 'y');"
            + " r.b = s.get('b');"
            + " r.hits = s.increment('stats', 3, {field: 'hits'});"
            + " r.hits2 = s.increment('stats', undefined, {field: 'hits'});"
            + " r.missing = s.increment('nope', 1, {start: null});"
            + " r.updated = s.update('a', function(v){ v.n += 10; return v; });"
            + " r.del = s.delete('b'); r.delAgain = s.delete('b');"
            + " r.count = s.count(); r.countA = s.count({prefix: 'a'});"
            + " r.numberKey = s.put(42, true) > 0 && s.get('42');"
            + " return {payload: r};";
    try (NodeHarness h = start(code, "things")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("v1").asLong()).isPositive();
      assertThat(r.path("has").asBoolean()).isTrue();
      assertThat(r.path("hasNot").asBoolean()).isFalse();
      assertThat(r.path("recKey").asString()).isEqualTo("a");
      assertThat(r.path("recValue").toString()).isEqualTo("{\"n\":1}");
      assertThat(r.path("recVersion").asLong()).isEqualTo(r.path("v1").asLong());
      assertThat(r.path("recExpires").asBoolean()).isTrue();
      assertThat(r.path("v2").asLong()).isNotEqualTo(r.path("v1").asLong());
      assertThat(r.path("absent1").asBoolean()).isTrue();
      assertThat(r.path("absent2").asBoolean()).isFalse();
      assertThat(r.path("b").asString()).isEqualTo("x");
      assertThat(r.path("hits").asInt()).isEqualTo(3);
      assertThat(r.path("hits2").asInt()).as("by defaults to 1").isEqualTo(4);
      assertThat(r.path("missing").isNull()).as("start: null leaves a missing record").isTrue();
      assertThat(r.path("updated").toString()).isEqualTo("{\"n\":12}");
      assertThat(r.path("del").asBoolean()).isTrue();
      assertThat(r.path("delAgain").asBoolean()).isFalse();
      assertThat(r.path("count").asInt()).isEqualTo(2); // a, stats
      assertThat(r.path("countA").asInt()).isEqualTo(1);
      assertThat(r.path("numberKey").asBoolean()).as("a number key is its text").isTrue();
      assertThat(h.store("things").get("stats").orElseThrow().toString()).isEqualTo("{\"hits\":4}");
      assertThat(h.store("things").has("nope")).isFalse();
    }
  }

  @Test
  void findTestsFieldsOfTheValueAndSaysWhenItWasCut() throws Exception {
    String code =
        "const s = store('orders');"
            + " const open = s.find({where: {status: 'open', total: {'>': 10}}, sortBy: 'total',"
            + " descending: true});"
            + " const firstTwo = s.find({prefix: 'o', limit: 2});"
            + " const all = s.find({prefix: 'o'});"
            + " const text = s.find({text: 'SMITH'});"
            + " const noNote = s.count({where: {note: {exists: false}}});"
            + " return {payload: {open: open.map(r => r.key), openCut: open.cut,"
            + " firstTwo: firstTwo.map(r => r.key), firstTwoCut: firstTwo.cut, allCut: all.cut,"
            + " text: text.map(r => r.value.customer), noNote: noNote, shape: Object.keys(open[0])}};";
    try (NodeHarness h = start(code, "orders")) {
      Store s = h.store("orders");
      s.put("o1", order("open", 5, "Ann", null));
      s.put("o2", order("open", 50, "Bo Smith", "rush"));
      s.put("o3", order("shipped", 70, "Cy", null));
      s.put("o4", order("open", 20, "Di", null));
      JsonNode r = once(h, "{}");
      assertThat(r.path("open").toString()).isEqualTo("[\"o2\",\"o4\"]");
      assertThat(r.path("openCut").asBoolean()).isFalse();
      assertThat(r.path("firstTwo").toString()).isEqualTo("[\"o1\",\"o2\"]");
      assertThat(r.path("firstTwoCut").asBoolean()).isTrue();
      assertThat(r.path("allCut").asBoolean()).isFalse();
      assertThat(r.path("text").toString()).isEqualTo("[\"Bo Smith\"]");
      assertThat(r.path("noNote").asInt()).isEqualTo(3);
      assertThat(r.path("shape").toString())
          .isEqualTo("[\"key\",\"value\",\"updatedAt\",\"expiresAt\",\"version\"]");
    }
  }

  static JsonNode order(String status, int total, String customer, String note) {
    var o = J.objectNode().put("status", status).put("total", total).put("customer", customer);
    if (note != null) o.put("note", note);
    return o;
  }

  // ------------------------------------------------------------ refusals, in words

  /** Runs a call in try/catch and gives {name, message, isError} of what it threw. */
  static String caught(String call) {
    return "try { " + call + "; return {payload: {threw: false}}; }"
        + " catch (e) { return {payload: {threw: true, isError: e instanceof Error, name: e.name,"
        + " message: e.message}}; }";
  }

  @Test
  void aStoreNotInTheStoresListThrowsStoreUnavailableNamingTheList() throws Exception {
    try (NodeHarness h = start(caught("store('other').get('k')"), "mine")) {
      h.store("other").put("k", IntNode.valueOf(1)); // it exists; the node does not list it
      JsonNode r = once(h, "{}");
      assertThat(r.path("isError").asBoolean()).isTrue();
      assertThat(r.path("name").asString()).isEqualTo("StoreUnavailable");
      assertThat(r.path("message").asString())
          .isEqualTo("store 'other' is not in this node's Stores list: add it there");
    }
    // uncaught: the message goes to the error output with the same words
    try (NodeHarness h = start("store('other'); return message;")) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .contains("StoreUnavailable")
          .contains("store 'other' is not in this node's Stores list: add it there");
    }
  }

  @Test
  void aFullStoreThrowsStoreFullAndNothingIsWritten() throws Exception {
    try (NodeHarness h = start(caught("store('s').put('k', 1)"), "s")) {
      h.refuseStore("s", Reason.FULL);
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("StoreFull");
      assertThat(r.path("message").asString()).contains("it is full");
      assertThat(h.store("s").has("k")).isFalse();
      h.stopRefusingStore("s");
      assertThat(once(h, "{}").path("threw").asBoolean()).isFalse();
      assertThat(h.store("s").get("k").orElseThrow().asInt()).isEqualTo(1);
    }
  }

  @Test
  void aKeyOrValueTheStoreRefusesThrowsValueRefusedSayingWhich() throws Exception {
    String longKey = "store('s').put('k'.repeat(" + (Store.MAX_KEY_LENGTH + 1) + "), 1)";
    try (NodeHarness h = start(caught(longKey), "s")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("ValueRefused");
      assertThat(r.path("message").asString()).contains(String.valueOf(Store.MAX_KEY_LENGTH));
    }
    try (NodeHarness h = start(caught("store('s').put('', 1)"), "s")) {
      assertThat(once(h, "{}").path("name").asString()).isEqualTo("ValueRefused");
    }
    String big = "store('s').put('k', 'x'.repeat(" + (Store.MAX_VALUE_BYTES + 1) + "))";
    try (NodeHarness h = start(caught(big), "s")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("ValueRefused");
      assertThat(h.store("s").has("k")).isFalse();
    }
    // far more than any store keeps: refused before the bridge parses it, in the same name
    String huge = "store('s').put('k', 'x'.repeat(" + (ScriptStores.MAX_GIVEN_CHARS + 1) + "))";
    try (NodeHarness h = start(caught(huge), "s")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("ValueRefused");
      assertThat(r.path("message").asString()).contains("nothing was written");
      assertThat(h.store("s").has("k")).isFalse();
    }
    String hugeUpdate =
        "store('s').update('k', function(v){ return 'x'.repeat(" + (ScriptStores.MAX_GIVEN_CHARS + 1) + "); })";
    try (NodeHarness h = start(caught(hugeUpdate), "s")) {
      assertThat(once(h, "{}").path("name").asString()).isEqualTo("ValueRefused");
      assertThat(h.store("s").has("k")).isFalse();
    }
  }

  @Test
  void aChangedVersionThrowsVersionConflict() throws Exception {
    String code =
        "const s = store('s'); const v = s.put('k', 1); s.put('k', 2);"
            + " try { s.put('k', 3, {ifVersion: v}); return {payload: {threw: false}}; }"
            + " catch (e) { return {payload: {name: e.name, message: e.message, now: s.get('k')}}; }";
    try (NodeHarness h = start(code, "s")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("VersionConflict");
      assertThat(r.path("now").asInt()).as("nothing written").isEqualTo(2);
    }
    try (NodeHarness h =
        start(caught("store('s').put('k', 1, {ifVersion: 0}); store('s').put('k', 2, {ifVersion: 0})"), "s")) {
      assertThat(once(h, "{}").path("name").asString())
          .as("ifVersion 0: only when the key has no record")
          .isEqualTo("VersionConflict");
    }
  }

  @Test
  void aStoreThatIsNotThereThrowsStoreUnavailable() throws Exception {
    try (NodeHarness h = start(caught("store('s').get('k')"), "s")) {
      h.refuseStore("s", Reason.UNAVAILABLE);
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("StoreUnavailable");
      assertThat(r.path("message").asString()).contains("can't be opened");
    }
  }

  @Test
  void wrongArgumentsAreTypeErrorsInWords() throws Exception {
    try (NodeHarness h = start(caught("store('s').find({limit: 10001})"), "s")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("TypeError");
      assertThat(r.path("message").asString()).contains("10,000");
    }
    try (NodeHarness h = start(caught("store('s').put('k', 1, {forgetAfter: 'soon'})"), "s")) {
      assertThat(once(h, "{}").path("message").asString())
          .contains("'soon' is not a length of time");
    }
    try (NodeHarness h = start(caught("store('s').put('k', 1, {forgetAfterr: '1d'})"), "s")) {
      assertThat(once(h, "{}").path("message").asString()).contains("no option 'forgetAfterr'");
    }
    try (NodeHarness h = start(caught("store('s').get({})"), "s")) {
      assertThat(once(h, "{}").path("name").asString()).isEqualTo("TypeError");
    }
    try (NodeHarness h = start(caught("store('s').put('k')"), "s")) {
      assertThat(once(h, "{}").path("message").asString()).contains("needs a value");
    }
  }

  // ------------------------------------------------------------ update

  @Test
  void updateRunsItsFunctionAgainWhenTheRecordChangedMeanwhile() throws Exception {
    // the first run of fn writes the key itself, as another flow would: the write it then
    // asks for no longer matches, so fn runs again on the new value
    String code =
        "const s = store('c'); let runs = 0, seen = [];"
            + " const v = s.update('k', function(n){ runs++; seen.push(n);"
            + "   if (runs === 1) { s.put('k', 10); } return (n || 0) + 1; });"
            + " return {payload: {v: v, runs: runs, seen: seen}};";
    try (NodeHarness h = start(code, "c")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("runs").asInt()).isEqualTo(2);
      assertThat(r.path("seen").toString()).isEqualTo("[null,10]");
      assertThat(r.path("v").asInt()).isEqualTo(11);
      assertThat(h.store("c").get("k").orElseThrow().asInt()).isEqualTo(11);
    }
  }

  @Test
  void updateGivesUpWithVersionConflictWhenTheRecordKeepsChanging() throws Exception {
    String code =
        "const s = store('c'); let runs = 0;"
            + " try { s.update('k', function(n){ runs++; s.put('k', runs * 100); return -1; });"
            + "   return {payload: {threw: false}}; }"
            + " catch (e) { return {payload: {name: e.name, message: e.message, runs: runs,"
            + " now: s.get('k')}}; }";
    try (NodeHarness h = start(code, "c")) {
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("VersionConflict");
      assertThat(r.path("message").asString()).contains("changed five times");
      assertThat(r.path("runs").asInt()).isEqualTo(5);
      assertThat(r.path("now").asInt()).as("never the function's own -1").isEqualTo(500);
    }
  }

  @Test
  void updateReturningNullDeletesAndReturningNothingIsATypeError() throws Exception {
    try (NodeHarness h =
        start(
            "const v = store('c').update('k', function(n){ return null; });"
                + " return {payload: {v: v, has: store('c').has('k')}};",
            "c")) {
      h.store("c").put("k", IntNode.valueOf(1));
      JsonNode r = once(h, "{}");
      assertThat(r.path("v").isNull()).isTrue();
      assertThat(r.path("has").asBoolean()).isFalse();
    }
    try (NodeHarness h = start(caught("store('c').update('k', function(n){ n + 1; })"), "c")) {
      h.store("c").put("k", IntNode.valueOf(1));
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("TypeError");
      assertThat(r.path("message").asString()).contains("returned nothing");
      assertThat(h.store("c").get("k").orElseThrow().asInt()).as("left as it was").isEqualTo(1);
    }
  }

  @Test
  void anErrorThrownInUpdatesFunctionReachesTheScriptAndWritesNothing() throws Exception {
    try (NodeHarness h =
        start(caught("store('c').update('k', function(n){ throw new RangeError('mine'); })"), "c")) {
      h.store("c").put("k", IntNode.valueOf(1));
      JsonNode r = once(h, "{}");
      assertThat(r.path("name").asString()).isEqualTo("RangeError");
      assertThat(r.path("message").asString()).isEqualTo("mine");
      assertThat(h.store("c").get("k").orElseThrow().asInt()).isEqualTo(1);
    }
  }

  // ------------------------------------------------------------ memory, simulate

  // Values read count toward the message's working memory, and a read with no room is
  // NotEnoughMemory: shown in a JVM of the smallest server's heap (JsStoresSmallHeapTest), where a
  // reservation cannot be given alone past the working memory as it can in this test's large heap.

  @Test
  void aSimulatedRunWritesToAScratchCopy() {
    SimulationResult r =
        NodeTester.run(
            JsFunction.class,
            "{\"code\": \"store('sim').put('k', 7); return {payload: {back: store('sim').get('k')}};\","
                + " \"stores\": [\"sim\"], \"timeoutMillis\": "
                + JsTestLimits.GENEROUS_MILLIS
                + "}",
            "{}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs().getFirst().message().payload().path("back").asInt()).isEqualTo(7);
  }

  // ------------------------------------------------------------ the draft check

  static List<Problem> check(String code, String... stores) {
    return new JsFunction()
        .validate(new JsFunction.Config(code, List.of(stores), null, 1000), null);
  }

  @Test
  void theDraftCheckWarnsAboutALiteralStoreTheListDoesNotHave() {
    List<Problem> p = check("store('orders').get('a'); store(\"server/rates\").get('EUR');", "orders");
    assertThat(p).hasSize(1);
    assertThat(p.getFirst().field()).isEqualTo("stores");
    assertThat(p.getFirst().message())
        .isEqualTo(JsFunction.unlistedWords("server/rates"))
        .contains("store 'server/rates' is not in this node's Stores list: add it there");
    assertThat(p.getFirst().severity()).isEqualTo(com.modcron.node.Severity.WARNING);
  }

  @Test
  void theDraftCheckSaysNothingWhenItCannotSeeTheName() {
    assertThat(check("store('orders'); return message;", "orders")).isEmpty();
    assertThat(check("const n = 'orders'; store(n); return message;")).isEmpty();
    assertThat(check("store('a' + 'b'); return message;")).isEmpty();
    assertThat(check("cache.store('x'); return message;")).isEmpty();
    assertThat(check("// store('x')\n/* store('y') */ return message;")).isEmpty();
    assertThat(check("const t = \"store('x')\"; return message;")).isEmpty();
    assertThat(check("function store(n){ return n; } store('x'); return message;")).isEmpty();
  }

  @Test
  void theDraftCheckCountsTheRestAfterFive() {
    StringBuilder code = new StringBuilder();
    for (int i = 0; i < 8; i++) code.append("store('s").append(i).append("');");
    List<Problem> p = check(code + " return message;");
    assertThat(p).hasSize(JsFunction.MAX_UNDECLARED_WARNINGS + 1);
    assertThat(p.getLast().message()).startsWith("3 more stores");
  }

  @Test
  void assigningStoreIsWarnedAboutAsAGlobal() {
    assertThat(check("store = 1; return message;"))
        .extracting(Problem::message)
        .anySatisfy(m -> assertThat(m).contains("`store` is a global"));
  }
}
