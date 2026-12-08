// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.HeldCaller.Answered;
import com.modcron.node.HttpRequest;
import com.modcron.node.Message;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Run in a JVM of its own with a small heap by {@link HttpInReplySmallHeapTest}: HTTP In in
 * connector mode answers requests with a reply at the largest body a listener for flows takes at
 * that heap (a sixteenth of it: 8 MiB at 128 MB). Says what happened on one line per answer: {@code
 * answered <status> <bytes>} or {@code out of memory}. Modes: {@code one-text}, {@code two-text}
 * (two at once) and {@code two-json} (the payload an object, so the body is its JSON).
 */
public final class HttpInReplySmallHeapMain {
  private HttpInReplySmallHeapMain() {}

  /** The body limit of a listener for flows on a 128 MB heap. */
  static final int BODY_LIMIT = 8 << 20;

  public static void main(String[] args) throws Exception {
    String mode = args[0];
    int n = mode.startsWith("two") ? 2 : 1;
    boolean json = mode.endsWith("json");
    try {
      List<String> said = java.util.Collections.synchronizedList(new ArrayList<>());
      Thread[] threads = new Thread[n];
      for (int i = 0; i < n; i++) {
        threads[i] = Thread.ofPlatform().start(() -> said.add(answerOne(json)));
      }
      for (Thread t : threads) t.join();
      said.forEach(System.out::println);
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  static String answerOne(boolean json) {
    try {
      var host = new TestHost<>(new HttpIn.Config("/big", "POST", "connector", 30));
      new HttpIn().start(host);
      var reply = new TestHost.Reply();
      host.httpHandler.handle(
          new HttpRequest(
              "POST",
              "/big",
              Map.of(),
              Map.of(),
              "application/json",
              "{}".getBytes(StandardCharsets.UTF_8)),
          reply);
      String text = "x".repeat(json ? BODY_LIMIT - 12 : BODY_LIMIT);
      var payload =
          json
              ? TestMessage.JSON.createObjectNode().put("data", text)
              : TestMessage.JSON.stringNode(text);
      Message flow = new TestMessage(payload, java.util.Set.of(), 5, List.of(), null);
      Answered a = host.held.getFirst().caller().answer(flow);
      return "answered " + a.status() + " " + a.bytes() + " " + reply.answer.body().length;
    } catch (OutOfMemoryError e) {
      return "out of memory";
    } catch (Exception e) {
      return "failed " + e;
    }
  }
}
