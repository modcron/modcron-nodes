// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Join, Delay (from a path) and keyed Batch keep their deadlines with {@code host.now()} and hand
 * back until then, so they follow the harness clock: nothing is due until the test moves it, and
 * {@code h.advance} past the deadline releases the handed-back message with nothing else sent.
 */
class HostClockTest {

  @Test
  void joinGivesUpOnAGroupOnceTheHarnessClockPassesItsTimeLimit() {
    try (NodeHarness h =
        NodeHarness.of(Join.class)
            .config(
                Map.of("mode", "key", "keyPath", "payload.g", "count", 2, "timeoutSeconds", 60))
            .start()) {
      h.send("{\"g\":\"a\",\"id\":1}");
      h.expectNothing(Duration.ofMillis(150));
      h.advance(Duration.ofSeconds(59));
      h.expectNothing(Duration.ofMillis(300)); // a has waited 59 s of its 60
      h.advance(Duration.ofSeconds(2));
      Message out = h.next("out");
      assertThat(out.payload().size()).isEqualTo(1);
      assertThat(out.payload().get(0).get("id").asInt()).isEqualTo(1);
    }
  }

  @Test
  void delayFromAPathSendsOnOnceTheHarnessClockPassesTheDueTime() {
    try (NodeHarness h =
        NodeHarness.of(Delay.class)
            .config(Map.of("mode", "path", "delayPath", "payload.d"))
            .start()) {
      h.send("{\"id\":1,\"d\":30}");
      h.expectNothing(Duration.ofMillis(150));
      h.advance(Duration.ofSeconds(29));
      h.expectNothing(Duration.ofMillis(300)); // due at +30 s
      h.advance(Duration.ofSeconds(2));
      assertThat(h.next("out").payload().get("id").asInt()).isEqualTo(1);
    }
  }

  @Test
  void keyedBatchCutsABatchOnceTheHarnessClockPassesTheInterval() {
    try (NodeHarness h =
        NodeHarness.of(Batch.class)
            .config(
                Map.of("mode", "time", "intervalSeconds", 60, "keyPath", "payload.key"))
            .start()) {
      h.send("{\"key\":\"a\",\"id\":1}");
      h.send("{\"key\":\"a\",\"id\":2}");
      h.expectNothing(Duration.ofMillis(150));
      h.advance(Duration.ofSeconds(59));
      h.expectNothing(Duration.ofMillis(300)); // the interval ends at +60 s
      h.advance(Duration.ofSeconds(2));
      Message out = h.next("out");
      assertThat(out.payload().size()).isEqualTo(2);
      assertThat(out.payload().get(0).get("id").asInt()).isEqualTo(1);
      assertThat(out.payload().get(1).get("id").asInt()).isEqualTo(2);
    }
  }
}
