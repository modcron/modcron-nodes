// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.ActionLevel;
import com.modcron.node.ControlAction;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * An action that makes or replaces the node's own key is credential upkeep: it needs what changing
 * a credential at the server needs (a key that may configure the namespace; on a locked-down server
 * a whole-server key). The ones that only read, or change what the node does while it runs, stay at
 * Operate.
 */
class KeyActionsLevelTest {

  static ActionLevel levelOf(Class<?> node, String action) {
    return Arrays.stream(node.getDeclaredMethods())
        .map(m -> m.getAnnotation(ControlAction.class))
        .filter(a -> a != null && a.value().equals(action))
        .findFirst()
        .orElseThrow(() -> new AssertionError(node.getSimpleName() + " has no action " + action))
        .level();
  }

  @Test
  void generatingAndReplacingAKeyAreCredentialUpkeep() {
    for (Class<?> node : List.of(Sign.class, Encrypt.class)) {
      assertThat(levelOf(node, "generate-key")).as("%s generate-key", node.getSimpleName()).isEqualTo(ActionLevel.CREDENTIAL_UPKEEP);
      assertThat(levelOf(node, "replace-key")).as("%s replace-key", node.getSimpleName()).isEqualTo(ActionLevel.CREDENTIAL_UPKEEP);
    }
  }

  @Test
  void showingAPublicKeyAndForgettingStayAtOperate() {
    assertThat(levelOf(Sign.class, "show-public-key")).isEqualTo(ActionLevel.OPERATE);
    assertThat(levelOf(Encrypt.class, "show-public-key")).isEqualTo(ActionLevel.OPERATE);
    assertThat(levelOf(Filter.class, "forget")).isEqualTo(ActionLevel.OPERATE);
  }
}
