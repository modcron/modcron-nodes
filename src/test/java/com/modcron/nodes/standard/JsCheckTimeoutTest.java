// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * A draft check that runs out of time is a warning on the code, never an error, and it does not
 * hold up the time limits of running scripts.
 */
class JsCheckTimeoutTest {
  static final String WORDS =
      "This code could not be checked in time because the server was busy; it will be checked when"
          + " it runs.";

  /** Code the parser needs seconds for: a sum of millions of terms. */
  static String endlessParse() {
    return "var x = " + "1 + ".repeat(8_000_000) + "1; return message;";
  }

  /**
   * The parser stops for no cancel, so a check that runs out of time ends when its parse ends, not
   * at its limit. Its close waited for that on the one thread that keeps every script's time limit,
   * so a script in a loop ran on past its limit until the parse was done. Now the close waits on a
   * thread of its own: the check is a warning, and the loop is ended at its limit while the parse
   * still runs.
   */
  @Test
  void aCheckThatRunsOutOfTimeIsAWarningAndTheTimeLimitsOfScriptsGoOnMeanwhile() throws Exception {
    long was = JsFunction.checkLimitMillis;
    JsFunction.checkLimitMillis = 100;
    int limit = JsTestLimits.RUNAWAY_MILLIS;
    try (NodeHarness loop =
        NodeHarness.of(JsFunction.class)
            .config(
                Map.of(
                    "code",
                    "if (!message.payload.loop) return message; for (;;) {} return message;",
                    "timeoutMillis",
                    limit))
            .start()) {
      var node = new JsFunction();
      node.validate(new JsFunction.Config("return message;", null, null, 1000), null); // warm
      loop.send(loop.message("{}")); // a realm, warm
      assertThat(loop.next("out", Duration.ofSeconds(30))).isNotNull();

      // The limit may come before the parser has begun (on a busy host most often): the close is
      // then quick and nothing waits. The case under test is the other one, a close that waits for
      // a parse at work: up to five checks, the first that reaches it is the one judged.
      AtomicReference<List<Problem>> checked = new AtomicReference<>();
      Thread check = null;
      List<String> tried = new java.util.ArrayList<>();
      for (int tries = 1; tries <= 5 && check == null; tries++) {
        Thread t =
            Thread.ofPlatform()
                .start(
                    () ->
                        checked.set(
                            node.validate(
                                new JsFunction.Config(
                                    endlessParse(), null, null, JsTestLimits.GENEROUS_MILLIS),
                                null)));
        long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (t.isAlive() && !(closingTheCheck() && parsing(t)) && System.nanoTime() < end) {
          Thread.sleep(5);
        }
        if (t.isAlive() && closingTheCheck() && parsing(t)) {
          check = t;
          tried.add("try " + tries + ": the limit came while the parser was at work (judged)");
        } else {
          t.join(Duration.ofSeconds(120));
          tried.add("try " + tries + ": the limit came before the parser was at work");
        }
      }
      System.out.println("JsCheckTimeoutTest: " + tried);
      assertThat(check)
          .as(
              "the parser never was at work when the limit came in 5 tries (a fact of this host,"
                  + " not of the code under test): "
                  + tried)
          .isNotNull();

      loop.send(loop.message("{}").withPayload(Json.MAPPER.createObjectNode().put("loop", true)));
      Message err = loop.next("error", Duration.ofSeconds(30));
      boolean parseStillRunning = check.isAlive();
      assertThat(err.error().what())
          .isEqualTo("The script ran longer than the time limit of " + limit + " ms");
      assertThat(parseStillRunning)
          .as("the loop was ended at its limit while the check's parse still ran")
          .isTrue();

      check.join(Duration.ofSeconds(120));
      List<Problem> p = checked.get();
      assertThat(p).hasSize(1);
      assertThat(p.getFirst().severity()).isEqualTo(com.modcron.node.Severity.WARNING);
      assertThat(p.getFirst().field()).isEqualTo("code");
      assertThat(p.getFirst().message()).isEqualTo(WORDS);
    } finally {
      JsFunction.checkLimitMillis = was;
    }
  }

  /** The check's thread is in the JavaScript parser. */
  static boolean parsing(Thread t) {
    for (StackTraceElement f : t.getStackTrace()) {
      if (f.getClassName().contains(".js.parser.")) return true;
    }
    return false;
  }

  /** A thread is in the close of a context: a close of its own, or the watchdog's thread. */
  static boolean closingTheCheck() {
    for (var e : Thread.getAllStackTraces().entrySet()) {
      String name = e.getKey().getName();
      if (!name.equals(JsFunction.CLOSER) && !name.equals("modcron-js-watchdog")) continue;
      for (StackTraceElement f : e.getValue()) {
        if (f.getClassName().equals("org.graalvm.polyglot.Context")
            && f.getMethodName().equals("close")) {
          return true;
        }
      }
    }
    return false;
  }

  @Test
  void aRealSyntaxErrorIsStillAnError() {
    var p = new JsFunction().validate(new JsFunction.Config("var = 1;", null, null, 1000), null);
    assertThat(p).hasSize(1);
    assertThat(p.getFirst().severity()).isEqualTo(com.modcron.node.Severity.ERROR);
    assertThat(p.getFirst().message()).doesNotContain("busy");
  }

  @Test
  void validCodeIsAcceptedWithNoProblem() {
    var p = new JsFunction().validate(new JsFunction.Config("return message;", null, null, 1000), null);
    assertThat(p).isEmpty();
  }
}
