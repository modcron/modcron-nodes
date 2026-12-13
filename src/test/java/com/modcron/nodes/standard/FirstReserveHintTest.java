// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** A refusal of a reservation's later growth names the node's setting, as the first one does. */
class FirstReserveHintTest {
  static final String HINT = "A lower Max unpacked size (MiB) asks for less.";

  /** Gives the first reservation and refuses every growth, or refuses the first. */
  static NodeMemory memory(boolean refuseFirst) {
    return new NodeMemory() {
      @Override
      public MemoryLease reserve(long bytes) throws Overloaded {
        if (refuseFirst) throw new Overloaded("no room for the first");
        return new MemoryLease() {
          long held = bytes;

          @Override
          public long bytes() {
            return held;
          }

          @Override
          public void grow(long more) throws Overloaded {
            throw new Overloaded("no room to grow");
          }

          @Override
          public Attachment attachment(String name, String contentType, byte[] b) {
            throw new UnsupportedOperationException();
          }

          @Override
          public void close() {
            held = 0;
          }
        };
      }

      @Override
      public MemoryLease reserve(long bytes, Duration wait) throws Overloaded {
        return reserve(bytes);
      }
    };
  }

  @Test
  void aRefusedGrowthSaysWhatTheServerSaidThenTheNodesHint() throws Exception {
    FirstReserve lease = new FirstReserve(memory(false), HINT);
    lease.grow(1024); // the first: given
    assertThatThrownBy(() -> lease.grow(1024))
        .isInstanceOf(Overloaded.class)
        .hasMessage("no room to grow " + HINT);
  }

  @Test
  void aRefusedFirstReservationStillHasTheHint() {
    FirstReserve lease = new FirstReserve(memory(true), HINT);
    assertThatThrownBy(() -> lease.grow(1024))
        .isInstanceOf(Overloaded.class)
        .hasMessageContaining("no room for the first")
        .hasMessageContaining(HINT);
  }
}
