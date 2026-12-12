// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

/**
 * Run by {@link JsSymbolSmallHeapTest} in a JVM of its own at 128 MB: one JS Function whose script
 * gives Symbol.for a new key of {@code args[1]} characters on each of {@code args[0]} messages, which
 * would keep them all in the engine's symbol registry. Prints one line: {@code result <handled>
 * handled, <errors> errors: <the first error>}.
 */
public final class JsSymbolSmallHeapMain {
  public static void main(String[] args) throws Exception {
    int messages = Integer.parseInt(args[0]);
    String code =
        "Symbol.for(String(message.payload.i).padEnd(" + args[1] + ", 'x')); return message;";
    var node = new JsFunction();
    var host = new TestHost<>(new JsFunction.Config(code, null, null, 10_000));
    node.start(host);
    int handled = 0;
    int errors = 0;
    String first = "";
    for (int i = 0; i < messages; i++) {
      try {
        node.onMessage(TestMessage.of("{\"i\":" + i + "}"), host);
        handled++;
      } catch (com.modcron.node.NodeError e) {
        if (errors++ == 0) {
          first = e.getMessage();
        }
      }
    }
    node.stop(host);
    System.out.println("result " + handled + " handled, " + errors + " errors: " + first);
    System.exit(0);
  }
}
