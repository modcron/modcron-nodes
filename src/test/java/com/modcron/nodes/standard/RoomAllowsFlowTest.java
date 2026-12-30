// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.standard.RoomAllowsRun.Case;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Split and HTML Extract ("Split on") in a real engine, with a large result sent on as the flow
 * behind has room: every part arrives once and in order through a small inbox behind a slow node;
 * a share that gets no room in time ends it in words saying how many were sent; a reset part-way
 * does the same, and none is sent twice.
 */
class RoomAllowsFlowTest {
  static final Duration LONG = Duration.ofMinutes(3);

  @ParameterizedTest
  @EnumSource(Case.class)
  void tenThousandPartsBehindASlowNodeArriveOnceAndInOrder(Case c) throws Exception {
    int n = c.count(10_000);
    try (var run =
        new RoomAllowsRun(c.nodeClass, c.type, c.config, "room-test-slow", 4L << 20, Duration.ofSeconds(30))) {
      c.feed(run, n, 100);
      RoomAllowsRun.await(
          () -> RoomAllowsRun.got("out").size() >= n || !RoomAllowsRun.got("error").isEmpty(),
          "every part at the sink",
          LONG);
      assertThat(RoomAllowsRun.got("error")).isEmpty();
      List<Integer> seen = RoomAllowsRun.indexes(c, "out");
      assertThat(seen).hasSize(n);
      for (int i = 0; i < seen.size(); i++) assertThat(seen.get(i)).as("part " + i).isEqualTo(i);
    }
  }

  @ParameterizedTest
  @EnumSource(value = Case.class, mode = EnumSource.Mode.EXCLUDE, names = "DELAY")
  void aShareWithNoRoomInTimeEndsItSayingHowManyWereSentAndNoneIsSentTwice(Case c)
      throws Exception {
    try (var run =
        new RoomAllowsRun(c.nodeClass, c.type, c.config, "room-test-gate", 4L << 20, Duration.ofSeconds(1))) {
      c.feed(run, 5_000, 100);
      RoomAllowsRun.await(() -> !RoomAllowsRun.got("error").isEmpty(), "refused in words", LONG);
      String words = RoomAllowsRun.got("error").getFirst().error().what();
      int sent = Integer.parseInt(words.substring(0, words.indexOf(' ')).replace(",", ""));
      assertThat(sent).isPositive().isLessThan(5_000);
      assertThat(words).containsPattern(" of 5,?000 messages were sent; the rest were not, as ").contains("no room");
      RoomAllowsRun.gate("behind").release(100_000);
      Thread.sleep(500);
      assertThat(RoomAllowsRun.got("error")).hasSize(1);
      // exactly the ones sent reach the sink, once each and in order
      RoomAllowsRun.await(() -> RoomAllowsRun.got("out").size() >= sent, "the ones sent", LONG);
      Thread.sleep(500);
      List<Integer> seen = RoomAllowsRun.indexes(c, "out");
      assertThat(seen).hasSize(sent);
      for (int i = 0; i < seen.size(); i++) assertThat(seen.get(i)).isEqualTo(i);
    }
  }

  @ParameterizedTest
  @EnumSource(value = Case.class, mode = EnumSource.Mode.EXCLUDE, names = "DELAY")
  void aResetPartWayEndsItSayingHowManyWentAndNoneIsSentTwice(Case c) throws Exception {
    try (var run =
        new RoomAllowsRun(c.nodeClass, c.type, c.config, "room-test-gate", 4L << 20, Duration.ofSeconds(60))) {
      c.feed(run, 5_000, 100);
      RoomAllowsRun.await(
          () -> String.valueOf(report(run).statusText()).contains("room"),
          "a later share waiting for room",
          LONG);
      run.engine.operate().perform("test", "under", "reset", null);
      RoomAllowsRun.await(() -> !RoomAllowsRun.got("error").isEmpty(), "ended in words", LONG);
      String words = RoomAllowsRun.got("error").getFirst().error().what();
      int sent = Integer.parseInt(words.substring(0, words.indexOf(' ')).replace(",", ""));
      assertThat(words).containsPattern(" of 5,?000 messages were sent; the rest were not, as ").contains("stopped, reset or replaced");
      RoomAllowsRun.gate("behind").release(100_000);
      RoomAllowsRun.await(() -> RoomAllowsRun.got("out").size() >= sent, "the ones sent", LONG);
      Thread.sleep(500);
      assertThat(RoomAllowsRun.got("out")).as("none twice, none of the rest").hasSize(sent);
      assertThat(RoomAllowsRun.got("error")).hasSize(1);
    }
  }

  static com.modcron.engine.NodeReport report(RoomAllowsRun run) {
    return run.engine.monitor().status(null, null).stream()
        .filter(r -> r.nodeId().equals("under"))
        .findFirst()
        .orElseThrow();
  }
}
