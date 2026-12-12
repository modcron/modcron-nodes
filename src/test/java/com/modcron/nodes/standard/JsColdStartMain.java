// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Problem;
import java.util.List;

/**
 * Run by {@link JsColdStartTest} in a JVM of its own, as the first thing a freshly started server
 * does with a JS Function on a busy machine: {@code busy} threads spin (the test pins the whole JVM
 * to one core), the node type is loaded as the plugin load does, and then the first draft check
 * ({@code deploy}) or the first message ({@code message}) comes at once. Prints one line: {@code
 * deploy: ...} or {@code message: ...}, with the problems or the outcome.
 */
public final class JsColdStartMain {
  public static void main(String[] args) throws Exception {
    String what = args[0];
    int busy = Integer.parseInt(args[1]);
    String code = args.length > 2 ? args[2] : "return message;";
    for (int i = 0; i < busy; i++) {
      Thread t =
          new Thread(
              () -> {
                while (true) {
                  Thread.onSpinWait();
                }
              },
              "spin-" + i);
      t.setDaemon(true);
      t.start();
    }
    long start = System.nanoTime();
    // The engine builds one node of each type when the plugin loads.
    JsFunction node = new JsFunction();
    // The first request comes while the server is still starting up its other plugins.
    Thread.sleep(Long.getLong("coldstart.pauseMillis", 100));
    if (what.equals("deploy-warm")) {
      // the check comes once the warm-up has ended: nothing cold is left to run out of time
      what = "deploy";
      long end = System.nanoTime() + 90_000_000_000L;
      while (System.nanoTime() < end
          && Thread.getAllStackTraces().keySet().stream()
              .anyMatch(t -> t.getName().equals("modcron-js-warmup"))) {
        Thread.sleep(100);
      }
    }
    if (what.equals("deploy")) {
      List<Problem> p = node.validate(new JsFunction.Config(code, null, null, 1000), null);
      System.out.println(
          "deploy: "
              + p.stream().map(x -> x.severity() + " " + x.field() + ": " + x.message()).toList());
    } else {
      var host = new TestHost<>(new JsFunction.Config(code, null, null, 1000));
      try {
        var out = node.onMessage(TestMessage.of("{\"n\":1}"), host);
        System.out.println("message: ok " + out.emissions().size());
        // the cold start was waited for through the host's own sleep, which the engine's limit for
        // a message does not count
        System.out.println("slept: " + (host.sleeps.isEmpty() ? "no" : "yes"));
      } catch (com.modcron.node.NodeError e) {
        System.out.println("message: error " + e.getMessage());
      }
    }
    System.out.println("took ms: " + (System.nanoTime() - start) / 1_000_000);
    System.exit(0);
  }
}
