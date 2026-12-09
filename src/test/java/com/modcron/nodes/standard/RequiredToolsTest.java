// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class RequiredToolsTest {
  @Test
  void aMissingToolFailsWhenRequiredNamingIt() {
    assertThat(RequiredTools.missing("age and age-keygen are", false, "1"))
        .isEqualTo("age and age-keygen are not on the PATH (MODCRON_TEST_REQUIRE_SERVERS=1)");
    assertThat(RequiredTools.missing("ssh-keygen is", false, "1")).startsWith("ssh-keygen is not on the PATH");
  }

  @Test
  void otherwiseNothingFails() {
    assertThat(RequiredTools.missing("age", false, null)).isNull();
    assertThat(RequiredTools.missing("age", false, "0")).isNull();
    assertThat(RequiredTools.missing("age", true, "1")).isNull();
  }
}
