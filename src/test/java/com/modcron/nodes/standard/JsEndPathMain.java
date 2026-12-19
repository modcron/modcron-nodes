// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

/**
 * Run by {@link JsEndPathTest} in a JVM of its own, as a freshly started server: the node type is
 * loaded (which starts the warm-up), one small message runs, and then a script that the memory watch
 * ends. Between the lines {@code end begins} and {@code end done} the JVM's own class-loading log
 * (the test starts it with {@code -Xlog:class+load}) shows every class the end of the script loaded;
 * the last line is {@code words: ...}, what the message's error said.
 */
public final class JsEndPathMain {
  /**
   * The script says "looping" just before its loop, so that it is ended inside the loop, where the
   * warm-up's own script was ended; the first message says it too, so the log's classes are loaded
   * before the end.
   */
  static final String CODE =
      "console.info('looping'); if (!message.payload.loop) { message.payload.ok = true; return message; }"
          + " for (;;) {} return message;";

  public static void main(String[] args) throws Exception {
    JsFunction node = new JsFunction();
    // "cut": the warm-up is cut short before it ends its script (as by its own bound on a server
    // short of CPU); the worker's first new realm warms the end path instead
    boolean cut = java.util.Arrays.asList(args).contains("cut");
    long backstop = JsFunction.endOnceBackstopMillis;
    if (cut) {
      JsFunction.endOnceBackstopMillis = 1; // the warm-up's script is ended before it gets anywhere
      while (Thread.getAllStackTraces().keySet().stream()
          .anyMatch(t -> t.getName().equals("modcron-js-warmup"))) {
        Thread.sleep(20);
      }
      System.out.println("warm-up warmed the end path: " + JsFunction.endPathWarm);
      JsFunction.endOnceBackstopMillis = backstop;
    }
    var host = new TestHost<>(new JsFunction.Config(CODE, null, null, 60_000));
    node.onMessage(TestMessage.of("{}"), host); // waits for the warm-up, makes the worker's realm
    // the warm-up's thread has ended: nothing else loads classes from here on
    long until = System.nanoTime() + 60_000_000_000L;
    while (System.nanoTime() < until
        && Thread.getAllStackTraces().keySet().stream()
            .anyMatch(t -> t.getName().equals("modcron-js-warmup"))) {
      Thread.sleep(50);
    }
    // the script starts with room in the heap; once it runs, the heap counts as past the bound and
    // as grown by it: the watch ends it, and the words give the room it had (as on a server)
    System.gc();
    JsFunction.memoryGrowth = 0;
    Thread.ofPlatform()
        .daemon()
        .start(
            () -> {
              while (JsFunction.memoryRunning() == 0
                  || host.logLines.stream().filter(l -> l.equals("info: looping")).count() < 2) {
                Thread.onSpinWait();
              }
              JsFunction.memoryBound = 0;
            });
    System.out.println("end begins");
    String words;
    try {
      node.onMessage(TestMessage.of("{\"loop\":true}"), host);
      words = "none: the script returned";
    } catch (com.modcron.node.NodeError e) {
      words = e.getMessage();
    }
    System.out.println("end done");
    System.out.println("warmed by a new realm: " + JsFunction.endPathWarmedOnClaim.get());
    System.out.println("words: " + words);
    System.exit(0);
  }
}
