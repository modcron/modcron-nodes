// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.ServerJvm;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Run in a JVM of its own by {@link JsGrowingSmallHeapTest}: JS Functions on the smallest server's
 * shares, each given a script that grows without bound inside one message, with the time limit
 * raised to 60 seconds. It prints the collector ({@code collector: <names>}), then for each message
 * {@code words: <what>} or {@code result: <what>} with the seconds it took, then for each node
 * {@code next: <n> of 5 results} for small messages sent afterwards, one at a time.
 *
 * <p>{@code <script> <nodes> [workers [messages]]}: {@code script} is {@code array} (objects pushed onto an
 * array in a loop), {@code numbers} (numbers pushed onto an array), {@code graph} (objects holding
 * objects and arrays), {@code string} (a text doubled in a loop), {@code typed} (one Float64Array
 * of 120 MB), {@code buffer} (one ArrayBuffer of 100 MB), {@code typed-doubling} (a Float64Array
 * doubled in a loop), or the fair {@code fair-numbers} (2 million numbers pushed onto an array),
 * {@code fair-typed} (a Float64Array of 20 MB) and {@code fair-buffer} (40 ArrayBuffers of 8 MB,
 * each dropped); {@code nodes} JS Functions are
 * each given one message at the same moment; with {@code workers}, one node with that many workers
 * is given that many messages at once instead.
 *
 * <p>{@code again <script> <n>}: one JS Function, in one JVM and one engine, given {@code n}
 * times a message whose script grows without bound, each followed by a fair script of about a
 * second on a second node: it prints {@code round <i>: <words or result>; fair: <result or
 * words>} for each.
 *
 * <p>{@code beside <n>}: no script grows; a Split sends on a list of 40,000 parts (taken as they
 * come) while a JS Function beside it runs a fair script for about a second, {@code n} times one
 * after another, each building and dropping lists of 50,000 small objects. It prints {@code fair:
 * <result or words>} for each, and {@code split: <parts> parts} once the Split is done.
 */
public final class JsGrowingSmallHeapMain {
  private JsGrowingSmallHeapMain() {}

  static final int LIMIT_MILLIS = 60_000;

  /** How many small messages each node is sent afterwards. */
  static final int NEXT = 5;

  static final Map<String, String> SCRIPTS =
      Map.of(
          "array",
          "const a = []; for (let i = 0; ; i++) a.push({i: i, v: 'item ' + i}); return message;",
          "numbers",
          "const a = []; for (let i = 0; ; i++) a.push(i * 0.5); return message;",
          "graph",
          "const root = {kids: []}; let at = root;"
              + " for (let i = 0; ; i++) { const n = {i: i, kids: [], pair: [i, {v: i}]};"
              + " at.kids.push(n); if (i % 8 === 0) at = n; } return message;",
          "string",
          "let s = 'x'; for (;;) s = s + s; return message;",
          "typed",
          "const a = new Float64Array(15000000); a[0] = 1; return message;",
          "buffer",
          "const b = new ArrayBuffer(100000000); return message;",
          "typed-doubling",
          "let a = new Float64Array(1 << 16); for (;;) { const b = new Float64Array(a.length * 2); b.set(a); a = b; }"
              + " return message;",
          "fair-buffer",
          "let s = 0; for (let i = 0; i < 40; i++) { const b = new Uint8Array(new ArrayBuffer(8 << 20)); b[i] = i;"
              + " s += b[i]; } message.payload = {n: s}; return message;",
          "fair-numbers",
          "const a = []; for (let i = 0; i < 2000000; i++) a.push(i * 0.5);"
              + " message.payload = {n: a.length}; return message;",
          "fair-typed",
          "const a = new Float64Array(2500000); for (let i = 0; i < a.length; i++) a[i] = i;"
              + " message.payload = {n: a.length}; return message;");

  /**
   * More scripts, beside {@link #SCRIPTS}: {@code kept-buffers} (four Uint8Arrays of 30 MB kept, then
   * three seconds of work: more than the heap, each alone within the node's working memory) and
   * {@code two-kept-buffers} (two of them: one node holds them, two nodes at once do not) and {@code
   * kept-100} (six Uint8Arrays of 100 MB kept: more than a heap of 512 MB, each alone within it), {@code
   * kept-30} (twenty Uint8Arrays of 30 MB kept: each within the node's working memory at 512 MB, all of
   * them more than the heap), {@code small-blocks} (seven Uint8Arrays just over 1 MB, then 240 of
   * 0.9 MB, all kept, then a throw: under G1 at 512 MB each of the 0.9 MB ones is humongous, a
   * whole region outside the young generation; two at once fill the heap), {@code small-blocks-return}
   * (the same, returning the message instead of throwing) and {@code small-strings}
   * (the same with 240 texts of 0.9 MB in place of the 0.9 MB arrays: texts are not asked for), {@code
   * block-216} (one Uint8Array of 216 MB: at 512 MB, two of them do not fit at once, one does once
   * the other is let go of) and {@code transfer-kept} (twenty ArrayBuffers of 30 MB made by {@code
   * transfer} to a larger length, each kept: more than a heap of 512 MB).
   */
  static final Map<String, String> MORE_SCRIPTS =
      Map.of(
          "kept-buffers",
          "const a = []; for (let i = 0; i < 4; i++) { a.push(new Uint8Array(30 * 1048576)); a[i][0] = 1; }"
              + " const t0 = Date.now(); while (Date.now() - t0 < 3000) {} message.payload = {n: a.length}; return message;",
          "kept-100",
          "const a = []; for (let i = 0; i < 6; i++) { a.push(new Uint8Array(100 * 1048576)); a[i][0] = 1; }"
              + " const t0 = Date.now(); while (Date.now() - t0 < 300) {} message.payload = {n: a.length}; return message;",
          "kept-30",
          "const a = []; for (let i = 0; i < 20; i++) { a.push(new Uint8Array(30 * 1048576)); a[i][0] = 1; }"
              + " const t0 = Date.now(); while (Date.now() - t0 < 300) {} message.payload = {n: a.length}; return message;",
          "small-blocks",
          "const a = []; for (let i = 0; i < 7; i++) { a.push(new Uint8Array(1048576 + 4096)); a[i][0] = 1; }"
              + " const s = []; for (let i = 0; i < 240; i++) { const b = new Uint8Array(900 * 1024); b[0] = i; s.push(b); }"
              + " throw new Error('fails holding ' + a.length + ' blocks and ' + s.length + ' small ones');",
          "small-blocks-return",
          "const a = []; for (let i = 0; i < 7; i++) { a.push(new Uint8Array(1048576 + 4096)); a[i][0] = 1; }"
              + " const s = []; for (let i = 0; i < 240; i++) { const b = new Uint8Array(900 * 1024); b[0] = i; s.push(b); }"
              + " message.payload = {n: a.length + s.length}; return message;",
          "small-strings",
          "const a = []; for (let i = 0; i < 7; i++) { a.push(new Uint8Array(1048576 + 4096)); a[i][0] = 1; }"
              + " const s = []; for (let i = 0; i < 240; i++) s.push('x'.repeat(900 * 1024 + i));"
              + " throw new Error('fails holding ' + a.length + ' blocks and ' + s.length + ' texts');",
          "transfer-kept",
          "const a = []; for (let i = 0; i < 20; i++) { a.push(new ArrayBuffer(16).transfer(30 * 1048576)); }"
              + " const t0 = Date.now(); while (Date.now() - t0 < 300) {} message.payload = {n: a.length}; return message;",
          "two-kept-buffers",
          "const a = []; for (let i = 0; i < 2; i++) { a.push(new Uint8Array(30 * 1048576)); a[i][0] = 1; }"
              + " const t0 = Date.now(); while (Date.now() - t0 < 3000) {} message.payload = {n: a.length}; return message;",
          "block-216",
          "const a = new Uint8Array(216 * 1048576); a[0] = 1; message.payload = {n: a.length}; return message;");

  /** A message without {@code payload.grow} is answered at once, with {@code payload.ok}. */
  static final String SMALL = "if (!message.payload.grow) { message.payload.ok = true; return message; } ";

  /** About a second of building and dropping lists of 50,000 small objects (about 4 MB each). */
  static final String FAIR =
      "let made = 0; const end = Date.now() + 1000; while (Date.now() < end) {"
          + " const a = Array.from({length: 50000}, (_, i) => ({i: i, v: 'x'.repeat(60)}));"
          + " made += a.filter(x => x.i % 2).length; }"
          + " message.payload.made = made; return message;";

  /**
   * The memory a server with this JVM's heap gives a node: the smallest server's at 128 MB (and at
   * 256 MB, as the large-block rows there were measured), every share as such a server has it above
   * that (at 512 MB a node's working memory is 64 MB, so a block of 30 MB is given within it).
   */
  static NodeHarness.Builder server(NodeHarness.Builder b) {
    return Runtime.getRuntime().maxMemory() > (300L << 20)
        ? b.serverMemory().recordAllocations()
        : b.smallestServer();
  }

  /**
   * A node's config with its limit for big arrays and buffers out of the way, so the server's room
   * decides (what these rows measure); with {@code -Djs.small-heap.big-arrays=default}, the node's
   * default limit stays.
   */
  static Map<String, Object> config(Map<String, Object> c) {
    if ("default".equals(System.getProperty("js.small-heap.big-arrays"))) return c;
    Map<String, Object> m = new java.util.HashMap<>(c);
    m.put("bigArraysMb", JsFunctionMemoryTest.NO_BIG_ARRAYS_LIMIT);
    return m;
  }

  static void again(String script, int n) throws Exception {
    try (NodeHarness grow =
            NodeHarness.of(JsFunction.class)
                .config(config(Map.of("code", SMALL + SCRIPTS.get(script), "timeoutMillis", LIMIT_MILLIS)))
                .smallestServer()
                .start();
        NodeHarness fair =
            NodeHarness.of(JsFunction.class)
                .config(config(Map.of("code", FAIR, "timeoutMillis", LIMIT_MILLIS)))
                .smallestServer()
                .start()) {
      for (int i = 1; i <= n; i++) {
        String g = answer(grow, Json.MAPPER.createObjectNode().put("grow", true));
        String f = answer(fair, Json.MAPPER.createObjectNode());
        System.out.println("round " + i + ": " + g + "; fair: " + f);
      }
      System.out.println("ended by the memory watch: " + JsFunction.memoryEnded());
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  /**
   * One node, one worker: {@code n} messages of {@code script}, each sent the moment the one before
   * it has come out, so each script's blocks are asked for right after the one before let go of its
   * own. Prints "after i: result" or "after i: words ...".
   */
  static void after(String script, int n) throws Exception {
    String code = MORE_SCRIPTS.getOrDefault(script, SCRIPTS.get(script));
    try (NodeHarness h =
        server(NodeHarness.of(JsFunction.class))
            .config(config(Map.of("code", SMALL + code, "timeoutMillis", LIMIT_MILLIS)))
            .start()) {
      for (int i = 1; i <= n; i++) {
        System.out.println("after " + i + ": " + answer(h, Json.MAPPER.createObjectNode().put("grow", true)));
      }
      System.out.println("ended by the memory watch: " + JsFunction.memoryEnded());
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  /** Sends one message and says what came of it, within 90 seconds. */
  static String answer(NodeHarness h, tools.jackson.databind.node.ObjectNode payload) {
    h.send(h.message("{}").withPayload(payload));
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
      Message m = h.poll("out", Duration.ofMillis(20));
      if (m != null) return "result";
      Message err = h.poll("error", Duration.ofMillis(20));
      if (err != null) return "words " + err.error().what();
    }
    return "nothing within 90 s";
  }

  static void beside(int n) throws Exception {
    beside(n, FAIR);
  }

  static void beside(int n, String code) throws Exception {
    try (NodeHarness split = NodeHarness.of(Split.class).smallestServer().start();
        NodeHarness fair =
            NodeHarness.of(JsFunction.class)
                .config(config(Map.of("code", code, "timeoutMillis", LIMIT_MILLIS)))
                .smallestServer()
                .start()) {
      var list = Json.MAPPER.createArrayNode();
      for (int i = 0; i < 40_000; i++) list.addObject().put("n", i).put("name", "part " + i);
      split.send(split.message("{}").withPayload(list));
      java.util.concurrent.atomic.AtomicInteger parts = new java.util.concurrent.atomic.AtomicInteger();
      Thread take =
          Thread.ofPlatform()
              .start(
                  () -> {
                    for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
                        parts.get() < 40_000 && System.nanoTime() < end; ) {
                      if (split.poll("out", Duration.ofMillis(20)) != null) parts.incrementAndGet();
                    }
                  });
      for (int i = 0; i < n; i++) {
        fair.send(fair.message("{}").withPayload(Json.MAPPER.createObjectNode()));
        Message m = null;
        Message err = null;
        for (long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            m == null && err == null && System.nanoTime() < end; ) {
          m = fair.poll("out", Duration.ofMillis(20));
          if (m == null) err = fair.poll("error", Duration.ofMillis(20));
        }
        System.out.println(
            "fair: "
                + (m != null
                    ? "result " + m.payload().path("made").asInt()
                    : err != null ? "words " + err.error().what() : "nothing"));
      }
      take.join();
      System.out.println("split: " + parts.get() + " parts");
      System.out.println("ended by the memory watch: " + JsFunction.memoryEnded());
      System.out.println("whole-heap checks: " + JsFunction.memoryChecks());
      System.out.println("figures: " + JsFunction.memoryFigures());
    }
  }

  /**
   * {@code after-big <workers> <rounds>}: the heap is first grown to three quarters of its largest size
   * by a big set of 64 KB parts, which is then let go of (a big message that has passed); then one JS Function
   * with that many workers is given that many fair scripts at once, {@code rounds} times. It prints
   * {@code fair: <result or words>} for each and how many the memory watch ended.
   */
  static void afterBig(int workers, int rounds) throws Exception {
    afterBig(workers, rounds, Integer.getInteger("js.small-heap.hold-mb", 0));
  }

  /**
   * As above; with {@code holdMb} above 0 (-Djs.small-heap.hold-mb), one more worker of the same node
   * (one engine, one work share: the harness holds one node) first runs a script that keeps that many
   * MB in blocks of 1000 KB (each asked for, so the server counts them under the script's lease) for 30
   * seconds while the fair scripts run: memory held beside them, counted, by a script that did not
   * grow while they ran. It prints {@code holder: <result or words>}.
   */
  static void afterBig(int workers, int rounds, int holdMb) throws Exception {
    var heap = ManagementFactory.getMemoryMXBean();
    List<byte[]> big = new ArrayList<>();
    while (heap.getHeapMemoryUsage().getUsed() < Runtime.getRuntime().maxMemory() * 0.75) big.add(new byte[64 * 1024]);
    System.gc();
    System.out.println("big: " + (big.size() >> 4) + " MB, heap committed " + (heap.getHeapMemoryUsage().getCommitted() >> 20) + " MB");
    big.clear();
    System.gc();
    List<String> fair = List.of(FAIR, SCRIPTS.get("fair-numbers"), SCRIPTS.get("fair-typed"), SCRIPTS.get("fair-buffer"));
    try (NodeHarness h =
        server(NodeHarness.of(JsFunction.class)
                .config(config(Map.of("code", HOLD + "if (message.payload.k === 0) {" + FAIR.replace("return message;", "return message; }")
                    + " if (message.payload.k === 1) {" + fair.get(1).replace("return message;", "return message; }")
                    + " if (message.payload.k === 2) {" + fair.get(2).replace("return message;", "return message; }")
                    + fair.get(3), "timeoutMillis", LIMIT_MILLIS)))
                .workers(holdMb > 0 ? workers + 1 : workers))
            .start()) {
      NodeHarness holder = h;
      String holderSaid = null;
      if (holdMb > 0) {
        holder.send(holder.message("{}").withPayload(Json.MAPPER.createObjectNode().put("hold", holdMb).put("ms", 30_000)));
        Thread.sleep(3000);
        System.gc();
        System.out.println("holding: " + holdMb + " MB under a lease, heap " + (heap.getHeapMemoryUsage().getUsed() >> 20) + " MB");
      }
      for (int r = 0; r < rounds; r++) {
        for (int i = 0; i < workers; i++) {
          h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode().put("k", (r * workers + i) % 4)));
        }
        for (int i = 0; i < workers; i++) {
          Message m = null;
          Message err = null;
          for (long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
              m == null && err == null && System.nanoTime() < end; ) {
            m = h.poll("out", Duration.ofMillis(20));
            if (m != null && m.payload().has("held")) {
              holderSaid = "holder: result " + m.payload().path("held").asInt(); // early, while the fair ones ran
              m = null;
            }
            if (m == null) err = h.poll("error", Duration.ofMillis(20));
          }
          System.out.println("fair: " + (m != null ? "result" : err != null ? "words " + err.error().what() : "nothing"));
        }
      }
      if (holdMb > 0 && holderSaid != null) {
        System.out.println(holderSaid);
      } else if (holdMb > 0) {
        Message m = null;
        Message err = null;
        for (long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            m == null && err == null && System.nanoTime() < end; ) {
          m = holder.poll("out", Duration.ofMillis(20));
          if (m == null) err = holder.poll("error", Duration.ofMillis(20));
        }
        System.out.println("holder: " + (m != null ? "result " + m.payload().path("held").asInt() : err != null ? "words " + err.error().what() : "nothing"));
      }
      System.out.println("ended by the memory watch: " + JsFunction.memoryEnded());
      System.out.println("figures: " + JsFunction.memoryFigures());
    }
  }

  /** The holder's script (see {@link #afterBig(int, int, int)}): blocks kept, then a wait. */
  static final String HOLD =
      "if (message.payload.hold) { const a = []; for (let i = 0; i < message.payload.hold; i++) {"
          + " const b = new Uint8Array(1000 * 1024); b[0] = 1; a.push(b); }"
          + " const t = Date.now(); while (Date.now() - t < message.payload.ms) {}"
          + " message.payload = {held: a.length}; return message; } ";

  /** What {@code held <percent>} keeps alive for the whole run: other work holding the heap. */
  static final List<byte[]> HELD = new ArrayList<>();

  public static void main(String[] args) throws Exception {
    ForkedWait.shorten();
    if (Boolean.getBoolean("js.small-heap.no-watch")) JsFunction.memoryBound = 2.0;
    if (args[0].equals("held")) {
      // the heap held after a collection, the server's own share included, up to that part
      long want = (long) (Runtime.getRuntime().maxMemory() * Integer.parseInt(args[1]) / 100.0);
      var heap = ManagementFactory.getMemoryMXBean();
      System.gc();
      // in parts of 256 KB: on G1 a part of half a region or more takes whole regions
      for (long have = heap.getHeapMemoryUsage().getUsed(); have < want; have += 1 << 18) HELD.add(new byte[1 << 18]);
      System.gc();
      System.out.println("held: " + (HELD.size() >> 2) + " MB, heap " + (heap.getHeapMemoryUsage().getUsed() >> 20) + " MB of " + (Runtime.getRuntime().maxMemory() >> 20) + " MB");
      args = java.util.Arrays.copyOfRange(args, 2, args.length);
    }
    if (System.getProperty("js.small-heap.gc") == null) ServerJvm.requireImageCollector();
    List<String> gcs = new ArrayList<>();
    for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) gcs.add(b.getName());
    System.out.println("collector: " + String.join(", ", gcs));
    if (args[0].equals("beside")) {
      beside(Integer.parseInt(args[1]));
      return;
    }
    if (args[0].equals("growing-beside")) {
      try {
        beside(Integer.parseInt(args[2]), SCRIPTS.get(args[1]));
      } catch (OutOfMemoryError e) {
        System.out.println("out of memory");
      }
      return;
    }
    if (args[0].equals("after")) {
      after(args[1], Integer.parseInt(args[2]));
      return;
    }
    if (args[0].equals("after-big")) {
      afterBig(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
      return;
    }
    if (args[0].equals("again")) {
      again(args[1], Integer.parseInt(args[2]));
      return;
    }
    String code = SCRIPTS.containsKey(args[0]) ? SCRIPTS.get(args[0]) : MORE_SCRIPTS.get(args[0]);
    if (code == null) throw new IllegalArgumentException(args[0]);
    int nodes = Integer.parseInt(args[1]);
    int workers = args.length > 2 ? Integer.parseInt(args[2]) : 1;
    // messages per node, sent at once (default: one per worker)
    int messages = args.length > 3 ? Integer.parseInt(args[3]) : workers;
    Map<String, Object> config = config(Map.of("code", SMALL + code, "timeoutMillis", LIMIT_MILLIS));
    List<NodeHarness> hs = new ArrayList<>();
    try {
      for (int i = 0; i < nodes; i++) {
        hs.add(server(NodeHarness.of(JsFunction.class).config(config).workers(workers)).start());
      }
      long t0 = System.nanoTime();
      for (NodeHarness h : hs) {
        for (int i = 0; i < messages; i++) {
          h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode().put("grow", true)));
        }
      }
      int want = nodes * messages;
      List<String> said = new ArrayList<>();
      for (long end = System.nanoTime() + Duration.ofSeconds(150).toNanos();
          said.size() < want && System.nanoTime() < end; ) {
        for (NodeHarness h : hs) {
          Message m = h.poll("out", Duration.ofMillis(20));
          double s = (System.nanoTime() - t0) / 1e9;
          if (m != null) said.add(String.format("result: %s after %.1f s", TransformSmallHeapMain.what(m), s));
          Message err = h.poll("error", Duration.ofMillis(20));
          s = (System.nanoTime() - t0) / 1e9;
          if (err != null) said.add(String.format("words: %s after %.1f s", err.error().what(), s));
        }
      }
      while (said.size() < want) said.add("nothing came out within 150 s");
      said.forEach(System.out::println);
      // the server goes on: each node takes small messages after that, by the same script
      for (NodeHarness h : hs) {
        int ok = 0;
        List<String> other = new ArrayList<>();
        for (int i = 0; i < NEXT; i++) {
          h.send(h.message("{}").withPayload(Json.MAPPER.createObjectNode()));
          Message m = null;
          Message err = null;
          for (long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
              m == null && err == null && System.nanoTime() < end; ) {
            m = h.poll("out", Duration.ofMillis(20));
            if (m == null) err = h.poll("error", Duration.ofMillis(20));
          }
          if (m != null && m.payload().path("ok").asBoolean()) ok++;
          else other.add(err != null ? err.error().what() : "nothing");
        }
        System.out.println("next: " + ok + " of " + NEXT + " results" + (other.isEmpty() ? "" : " " + other));
      }
      System.out.println("ended by the memory watch: " + JsFunction.memoryEnded());
      System.out.println("figures: " + JsFunction.memoryFigures());
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    } finally {
      for (NodeHarness h : hs) h.close();
    }
  }
}
