// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.Field;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * "Mark the end": a new node is given "empty-message", while a node saved before (with the field
 * or without it) keeps "last-piece" and so behaves exactly as it did.
 */
class StreamBufferEndMarkDefaultTest {
  private static Field field() {
    return java.util.Arrays.stream(StreamBuffer.Config.class.getRecordComponents())
        .filter(c -> c.getName().equals("markEnd"))
        .findFirst()
        .orElseThrow()
        .getAnnotation(Field.class);
  }

  @Test
  void onlyNewNodesAreGivenTheEmptyMessage() {
    assertThat(field().newNodeValue()).isEqualTo("\"empty-message\"");
    assertThat(field().defaultValue()).isEqualTo("\"last-piece\"");
  }

  @Test
  void aSavedNodeWithoutTheFieldStillMarksTheLastPiece() {
    assertThat(Configs.build(StreamBuffer.Config.class, Map.of()).endMark()).isEqualTo("last-piece");
    assertThat(Configs.build(StreamBuffer.Config.class, Map.of("mode", "split")).endMark())
        .isEqualTo("last-piece");
  }

  @Test
  void aSavedNodeKeepsWhatItWasSavedWith() {
    for (String m : new String[] {"last-piece", "empty-message", "no"})
      assertThat(Configs.build(StreamBuffer.Config.class, Map.of("markEnd", m)).endMark()).isEqualTo(m);
  }
}
