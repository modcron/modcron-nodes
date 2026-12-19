// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Starting the script (building its realm, setting it up, compiling the node's code) is not the
 * script's time: the time limit counts only the script's own run, and starting has a bound of its
 * own, past which the message is refused in words that say so.
 */
class JsFunctionStartTest {

  @org.junit.jupiter.api.BeforeEach
  void warmUpEnded() throws InterruptedException {
    // the plugin load's warm-up builds a realm too: the hooks below are for the message's alone
    Thread w = JsFunction.warmUpThread();
    if (w != null) {
      w.join(120_000);
    }
  }

  @AfterEach
  void reset() {
    JsFunction.realmMessages = 10_000;
    JsFunction.realmIdleMillis = 60_000;
    JsFunction.realmStartMillis = 30_000;
    JsFunction.realmBuilt = null;
    JsFunction.codeCompiled = null;
  }

  static Runnable sleeping(long millis) {
    return () -> {
      try {
        Thread.sleep(millis);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
  }

  /** Waits until the start bound has cut off one more build or compile than {@code before}. */
  static Runnable untilCut(long before) {
    return () -> {
      long end = System.nanoTime() + 30_000_000_000L;
      while (JsFunction.startsCut.get() <= before && System.nanoTime() < end) {
        try {
          Thread.sleep(5);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    };
  }

  static TestHost<JsFunction.Config> host(String code, int limitMillis) {
    return new TestHost<>(new JsFunction.Config(code, null, null, limitMillis));
  }

  @Test
  void theFirstMessageRunsWhenBuildingTheRealmTakesLongerThanTheTimeLimit() throws Exception {
    JsFunction.realmBuilt = sleeping(1_500);
    var host = host("return {payload: 'ran'};", 1_000);
    var n = new JsFunction();
    n.start(host);
    try {
      long before = JsFunction.realmsMade.get();
      var out = n.onMessage(TestMessage.of("{}"), host);
      assertThat(out.emissions().getFirst().message().payload().asString()).isEqualTo("ran");
      assertThat(JsFunction.realmsMade.get()).isEqualTo(before + 1);
    } finally {
      n.stop(host);
    }
  }

  @Test
  void aScriptThatLoopsIsStillStoppedByTheTimeLimitAfterASlowBuild() throws Exception {
    JsFunction.realmBuilt = sleeping(300);
    var host = host("while (true) {}", 100);
    var n = new JsFunction();
    n.start(host);
    try {
      assertThatThrownBy(() -> n.onMessage(TestMessage.of("{}"), host))
          .isInstanceOf(NodeError.class)
          .hasMessageContaining("The script ran longer than the time limit of 100 ms");
    } finally {
      n.stop(host);
    }
  }

  /** The limit still bites at the limit once the script runs: never much later (an upper bound only). */
  @Test
  void aScriptThatLoopsIsStoppedSoonAfterItsLimit() throws Exception {
    var host = host("while (true) {}", 100);
    var n = new JsFunction();
    n.start(host);
    try {
      n.onMessage(TestMessage.of("{}"), host("return message;", 1_000)); // the realm is there
      long began = System.nanoTime();
      assertThatThrownBy(() -> n.onMessage(TestMessage.of("{}"), host))
          .hasMessageContaining("The script ran longer than the time limit of 100 ms");
      assertThat((System.nanoTime() - began) / 1_000_000).as("ms until stopped").isLessThan(4_000);
    } finally {
      n.stop(host);
    }
  }

  @Test
  void theRebuildAfterTheMessageCountIsNotCountedEither() throws Exception {
    JsFunction.realmMessages = 2;
    var host = host("return {payload: 'ran'};", 200);
    var n = new JsFunction();
    n.start(host);
    try {
      n.onMessage(TestMessage.of("{}"), host);
      n.onMessage(TestMessage.of("{}"), host); // the realm's last message
      JsFunction.realmBuilt = sleeping(500);
      long before = JsFunction.realmsMade.get();
      var out = n.onMessage(TestMessage.of("{}"), host); // a new realm, built slowly
      assertThat(out.emissions().getFirst().message().payload().asString()).isEqualTo("ran");
      assertThat(JsFunction.realmsMade.get()).isEqualTo(before + 1);
    } finally {
      n.stop(host);
    }
  }

  @Test
  void theRebuildAfterAMinuteIdleIsNotCountedEither() throws Exception {
    JsFunction.realmIdleMillis = 50;
    var host = host("return {payload: 'ran'};", 200);
    var n = new JsFunction();
    n.start(host);
    try {
      n.onMessage(TestMessage.of("{}"), host);
      for (int i = 0; i < 200 && n.hasRealm(); i++) {
        Thread.sleep(25);
      }
      assertThat(n.hasRealm()).as("let go when idle").isFalse();
      JsFunction.realmBuilt = sleeping(500);
      var out = n.onMessage(TestMessage.of("{}"), host);
      assertThat(out.emissions().getFirst().message().payload().asString()).isEqualTo("ran");
    } finally {
      n.stop(host);
    }
  }

  @Test
  void compilingTheCodeIsNotCountedAgainstTheTimeLimit() throws Exception {
    JsFunction.codeCompiled = sleeping(500);
    var host = host("return {payload: 'ran'};", 200);
    var n = new JsFunction();
    n.start(host);
    try {
      var out = n.onMessage(TestMessage.of("{}"), host);
      assertThat(out.emissions().getFirst().message().payload().asString()).isEqualTo("ran");
    } finally {
      n.stop(host);
    }
  }

  @Test
  void aBuildPastItsBoundIsRefusedInItsOwnWordsAndTheNextMessageRuns() throws Exception {
    JsFunction.realmStartMillis = 200;
    JsFunction.realmBuilt = untilCut(JsFunction.startsCut.get());
    var host = host("return {payload: 'ran'};", 1_000);
    var n = new JsFunction();
    n.start(host);
    try {
      assertThatThrownBy(() -> n.onMessage(TestMessage.of("{}"), host))
          .isInstanceOf(NodeError.class)
          .hasMessageContaining("Starting the script took longer than 200 ms")
          .hasMessageContaining("the server is very busy or slow")
          .hasMessageContaining("not the script's time limit")
          .hasMessageNotContaining("ran longer than");
      assertThat(n.hasRealm()).isFalse();
      // the refusal does not stick: the next message runs (with the default bound, as a real
      // build on a busy test host may take longer than the 200 ms that made this one too slow)
      JsFunction.realmBuilt = null;
      JsFunction.realmStartMillis = 30_000;
      var out = n.onMessage(TestMessage.of("{}"), host);
      assertThat(out.emissions().getFirst().message().payload().asString()).isEqualTo("ran");
    } finally {
      n.stop(host);
    }
  }

  @Test
  void aCompilePastTheBoundIsRefusedInTheSameWordsAndTheNextMessageRuns() throws Exception {
    JsFunction.realmStartMillis = 200;
    JsFunction.codeCompiled = untilCut(JsFunction.startsCut.get());
    var host = host("return {payload: 'ran'};", 1_000);
    var n = new JsFunction();
    n.start(host);
    try {
      assertThatThrownBy(() -> n.onMessage(TestMessage.of("{}"), host))
          .isInstanceOf(NodeError.class)
          .hasMessageContaining("Starting the script took longer than 200 ms")
          .hasMessageNotContaining("ran longer than");
      // the refusal does not stick (the default bound again, as above)
      JsFunction.codeCompiled = null;
      JsFunction.realmStartMillis = 30_000;
      var out = n.onMessage(TestMessage.of("{}"), host);
      assertThat(out.emissions().getFirst().message().payload().asString()).isEqualTo("ran");
    } finally {
      n.stop(host);
    }
  }

  /**
   * Every new realm runs its made-up message when it is built: a change to the prelude's run that
   * the made-up call no longer fits fails here, instead of quietly warming nothing.
   */
  @Test
  void everyNewRealmRunsItsMadeUpMessageWhenItIsBuilt() throws Exception {
    JsFunction.realmMessages = 1;
    var host = host("return message;", 1_000);
    var n = new JsFunction();
    n.start(host);
    try {
      long made = JsFunction.realmsMade.get();
      long primed = JsFunction.realmsPrimed.get();
      for (int i = 0; i < 3; i++) {
        n.onMessage(TestMessage.of("{}"), host); // one realm a message
      }
      assertThat(JsFunction.realmsMade.get() - made).isEqualTo(3);
      assertThat(JsFunction.realmsPrimed.get() - primed).isEqualTo(3);
    } finally {
      n.stop(host);
    }
  }

  /** The warm-up at plugin load parses as a check does and builds a realm as a message does. */
  @Test
  void theWarmUpAtPluginLoadWarmsARealmAndFailsNothing() throws Exception {
    long primed = JsFunction.realmsPrimed.get();
    JsFunction.restartWarmUp();
    JsFunction.WarmUp w = JsFunction.currentWarmUp();
    assertThat(w.warmed.await(120, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    assertThat(w.failure).as("what ended the warm-up early").isNull();
    assertThat(w.primed).isTrue();
    assertThat(JsFunction.realmsPrimed.get()).as("its made-up message went through").isGreaterThan(primed);
  }

  @Test
  void theDefaultBoundIsThirtySeconds() {
    assertThat(JsFunction.realmStartMillis).isEqualTo(30_000);
    assertThat(JsFunction.startWords(30_000)).isEqualTo(
            "Starting the script took longer than 30 seconds, so it did not run: the server is very"
                + " busy or slow. This is not the script's time limit; the next message tries again.");
  }

  @Test
  void settingUpANewRealmLeavesNothingInTheFirstMessagesLogOrCounts() throws Exception {
    var host = host("console.count(); console.log('mine'); return message;", 1_000);
    var n = new JsFunction();
    n.start(host);
    try {
      n.onMessage(TestMessage.of("{}"), host);
      assertThat(host.logLines).hasSize(2);
      assertThat(host.logLines.get(0)).contains("default: 1");
      assertThat(host.logLines.get(1)).contains("mine");
    } finally {
      n.stop(host);
    }
  }
}
