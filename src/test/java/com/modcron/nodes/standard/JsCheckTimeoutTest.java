// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** A draft check that runs out of time is a warning on the code, never an error. */
class JsCheckTimeoutTest {
  static final String WORDS =
      "This code could not be checked in time because the server was busy; it will be checked when"
          + " it runs.";

  /** Code the parser needs seconds for: a sum of millions of terms. */
  static String endlessParse() {
    return "var x = " + "1 + ".repeat(8_000_000) + "1; return message;";
  }

  @Test
  void aCheckThatRunsOutOfTimeIsAWarningAndTheCheckEndsInBounds() {
    long was = JsFunction.checkLimitMillis;
    JsFunction.checkLimitMillis = 100;
    try {
      var node = new JsFunction();
      node.validate(new JsFunction.Config("return message;", null, null, 1000), null); // warm
      long start = System.nanoTime();
      var p =
          node.validate(
              new JsFunction.Config(endlessParse(), null, null, JsTestLimits.GENEROUS_MILLIS), null);
      long ms = (System.nanoTime() - start) / 1_000_000;
      assertThat(p).hasSize(1);
      assertThat(p.getFirst().severity()).isEqualTo(com.modcron.node.Severity.WARNING);
      assertThat(p.getFirst().field()).isEqualTo("code");
      assertThat(p.getFirst().message()).isEqualTo(WORDS);
      assertThat(ms)
          .as("the check ends near its limit, not when the parse would have")
          .isLessThan(10_000);
    } finally {
      JsFunction.checkLimitMillis = was;
    }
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
