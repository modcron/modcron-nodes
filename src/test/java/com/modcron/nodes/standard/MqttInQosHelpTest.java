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

  /** The node's help says what happens to a message this server can never take, at each QoS. */
  @Test
  void theHelpSaysWhatHappensToAMessageThatCanNeverBeTaken() {
    String help =
        MqttIn.class.getAnnotation(com.modcron.node.NodeType.class).description().replaceAll("\\s+", " ");
    assertThat(help)
        .contains("A message the server cannot hold now is not read:")
        .contains(
            "A QoS 0 message that needs more working memory than this server can ever give is"
                + " dropped: the node log and an alarm that stays say so, and the connection stays.")
        .contains("If it can never fit (it is larger than all of this server's connections memory),")
        .contains("If the server has no room for the value now, it is not built:")
        .contains(
            "A value this server can never give the memory for is not built either: the message is"
                + " dropped (at QoS 1 and 2 acknowledged, so the broker does not send it again), with"
                + " an error line in the node log and an alarm that stays.");
  }
}
