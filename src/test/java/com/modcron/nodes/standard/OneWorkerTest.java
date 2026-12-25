// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.testing.NodeHarness;
import java.util.stream.Stream;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The types that hold messages back, look into their inbox or keep state that must see every
 * message run one worker only: the draft check refuses more, and the catalogue says so.
 */
class OneWorkerTest {
  static Stream<Arguments> typesThatRunOneWorkerOnly() {
    return Stream.of(
        Arguments.of(Named.of("Join", Join.class), "Join"),
        Arguments.of(Named.of("Batch", Batch.class), "Batch"),
        Arguments.of(Named.of("Delay", Delay.class), "Delay"),
        Arguments.of(Named.of("Filter", Filter.class), "Filter"),
        Arguments.of(Named.of("CSV", Csv.class), "CSV"));
  }

  @ParameterizedTest(name = "{1} runs one worker only")
  @MethodSource("typesThatRunOneWorkerOnly")
  void refusesTwoWorkers(Class<?> type, String name) {
    assertThatThrownBy(() -> NodeHarness.of(type).workers(2).start())
        .hasMessageContaining(name + " runs one worker only");
  }

  @Test
  void aFilterWithOneWorkerStarts() {
    try (NodeHarness h = NodeHarness.of(Filter.class).workers(1).start()) {
      assertThat(h).isNotNull();
    }
  }
}
