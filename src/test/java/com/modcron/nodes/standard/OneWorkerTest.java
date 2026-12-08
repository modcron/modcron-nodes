// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.testing.NodeHarness;
import org.junit.jupiter.api.Test;

/**
 * The types that hold messages back, look into their inbox or keep state that must see every
 * message run one worker only: the draft check refuses more, and the catalogue says so.
 */
class OneWorkerTest {
  private static void refusesTwoWorkers(Class<?> type, String name) {
    assertThatThrownBy(() -> NodeHarness.of(type).workers(2).start())
        .hasMessageContaining(name + " runs one worker only");
  }

  @Test
  void joinRunsOneWorkerOnly() {
    refusesTwoWorkers(Join.class, "Join");
  }

  @Test
  void batchRunsOneWorkerOnly() {
    refusesTwoWorkers(Batch.class, "Batch");
  }

  @Test
  void delayRunsOneWorkerOnly() {
    refusesTwoWorkers(Delay.class, "Delay");
  }

  @Test
  void filterRunsOneWorkerOnly() {
    refusesTwoWorkers(Filter.class, "Filter");
  }

  @Test
  void csvRunsOneWorkerOnly() {
    refusesTwoWorkers(Csv.class, "CSV");
  }

  @Test
  void aFilterWithOneWorkerStarts() {
    try (NodeHarness h = NodeHarness.of(Filter.class).workers(1).start()) {
      assertThat(h).isNotNull();
    }
  }
}
