// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

/**
 * A flow saved before the setting {@code Big arrays and buffers (MB)} existed, or with the field
 * left empty, reads as 8 MB, as a new node does.
 */
class JsBigArraysSavedFlowTest {
  static JsFunction.Config read(String json) {
    return Configs.fromJson(JsFunction.Config.class, JsonMapper.builder().build().readTree(json));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"code\":\"return message;\"}",
        "{\"code\":\"return message;\",\"bigArraysMb\":null}",
        "{\"code\":\"return message;\",\"bigArraysMb\":\"\"}",
        "{\"code\":\"return message;\",\"bigArraysMb\":\" \"}"
      })
  void aSavedFlowWithoutTheSettingOrWithItEmptyReadsAs8Mb(String json) {
    assertThat(JsFunction.bigArraysBytes(read(json))).isEqualTo(8 * Sizes.MIB);
  }

  @Test
  void aSetValueIsKept() {
    assertThat(JsFunction.bigArraysBytes(read("{\"code\":\"x\",\"bigArraysMb\":0}"))).isZero();
    assertThat(JsFunction.bigArraysBytes(read("{\"code\":\"x\",\"bigArraysMb\":32}")))
        .isEqualTo(32 * Sizes.MIB);
    assertThat(JsFunction.bigArraysBytes(read("{\"code\":\"x\",\"bigArraysMb\":\"32\"}")))
        .isEqualTo(32 * Sizes.MIB);
  }
}
