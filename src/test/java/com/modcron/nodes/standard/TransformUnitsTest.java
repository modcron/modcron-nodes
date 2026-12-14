// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import org.junit.jupiter.api.Test;

/** A refusal for lack of working memory says its sizes as the server does: MB, never KiB or MiB. */
class TransformUnitsTest {
  @Test
  void aRefusalForWorkingMemoryNamesItsSizesInMegabytesOnly() {
    long[] inUse = {0};
    NodeMemory room = JsFunctionMemoryTest.only(1L << 20, inUse);
    var host =
        new TestHost<>(new Transform.Config("json-parse", "payload.v", "payload.w", null, null)) {
          @Override
          public NodeMemory memory() {
            return room;
          }
        };
    String json = "{\"v\":\"[" + "1,2,3,4,5,6,7,8,9,".repeat(200_000) + "0]\"}";
    assertThatThrownBy(() -> new Transform().onMessage(TestMessage.of(json), host))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("Transform cannot json-parse")
        .hasMessageContaining(" MB of working memory")
        .satisfies(
            e -> assertThat(e.getMessage()).doesNotContain("KiB").doesNotContain("MiB").doesNotContain("GiB"));
  }
}
