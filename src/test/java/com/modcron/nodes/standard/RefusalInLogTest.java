// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

class RefusalInLogTest {

  @Test
  void theOldLineWithItsPrefixIsRead() {
    assertThat(RefusalInLog.of(List.of("started", "Error: refused: no room", "Unhandled error: refused: no room")))
        .isEqualTo("refused: no room");
  }

  @Test
  void anOldLineAloneIsReadWithoutTheUnhandledLine() {
    // as today's engine logs it when the refused message was delivered some other way
    assertThat(RefusalInLog.of(List.of("started", "Error: refused: no room"))).isEqualTo("refused: no room");
  }

  @Test
  void theNewLineWithoutThePrefixIsReadFromTheUnhandledLine() {
    assertThat(RefusalInLog.of(List.of("started", "refused: no room", "Unhandled error: refused: no room")))
        .isEqualTo("refused: no room");
  }

  @Test
  void aLogWithNoRefusalGivesNull() {
    assertThat(RefusalInLog.of(List.of("started", "stopped"))).isNull();
    assertThat(RefusalInLog.of(List.of())).isNull();
  }
}
