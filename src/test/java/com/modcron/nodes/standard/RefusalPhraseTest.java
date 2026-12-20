// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.ProcessNode;
import com.modcron.testing.NodeHarness;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * MQTT In, HTTP In, HTTP Stream In and WebSocket In tell "never" (more than the server can ever give one node) from "not now" by the
 * engine's own words, until the Node API says it apart: this pins those words to the real engine,
 * so a change of them is seen here and not as a QoS 1/2 message holding its line for ever.
 */
class RefusalPhraseTest {

  /** Asks for four times the heap, and ends in the server's words. */
  @NodeType(id = "mqtt-never-phrase-test", name = "Asks too much")
  public static class AsksTooMuch implements ProcessNode<NoConfig> {
    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) throws NodeError {
      try (var lease = host.memory().reserve(4 * Runtime.getRuntime().maxMemory())) {
        return Outputs.none();
      } catch (Overloaded e) {
        throw new NodeError(String.valueOf(e.getMessage()));
      }
    }
  }

  @Test
  void theEngineSaysNeverInTheWordsTheNodesRead() {
    try (NodeHarness h = NodeHarness.of(AsksTooMuch.class).serverMemory().start()) {
      h.send(JsonMapper.builder().build().createObjectNode(), Set.of(), null);
      String words = h.nextError().error().what();
      assertThat(words).contains(Refusal.EVER);
      assertThat(Refusal.never(new Overloaded(words), 1)).isTrue();
    }
    assertThat(Refusal.never(new Overloaded("other nodes hold the working memory now"), 1)).isFalse();
  }
}
