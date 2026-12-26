// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The words of MQTT In's QoS help: what happens at QoS 0 to a message the flow has no room for. */
class MqttInQosHelpTest {

  @Test
  void theQosHelpSaysAtQos0AMessageTheFlowHasNoRoomForIsDropped() {
    var field =
        java.util.Arrays.stream(MqttIn.Config.class.getRecordComponents())
            .filter(c -> c.getName().equals("qos"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class);
    assertThat(field.help())
        .contains("0: a message the flow has no room for is dropped.")
        .doesNotContain("busy flow");
  }

  @Test
  void theQosHelpSaysAMessageThatCanNeverBeTakenIsAcknowledgedAtQos1And2() {
    var field =
        java.util.Arrays.stream(MqttIn.Config.class.getRecordComponents())
            .filter(c -> c.getName().equals("qos"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class);
    assertThat(field.help())
        .contains(
            "A message this server can never take is dropped with an alarm; at QoS 1 and 2 it is"
                + " acknowledged, so the broker does not send it again.");
  }
}
