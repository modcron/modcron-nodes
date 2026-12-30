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

  /** Neither node's QoS help promises exactly once at 2: a restart in between can lose or repeat. */
  @Test
  void theQosHelpSaysQos2CanStillLoseOrRepeatAMessageAcrossARestart() {
    assertThat(qosHelp(MqttIn.Config.class))
        .startsWith(
            "The quality of service to ask for: 0 at most once, 1 at least once. 2: the broker"
                + " confirms in two steps; a message can still arrive twice if the server restarts"
                + " in between, or be lost if *Keep messages while away* is off in the broker's"
                + " service. The broker may give less.\n\n")
        .doesNotContain("exactly once");
    assertThat(qosHelp(MqttOut.Config.class))
        .isEqualTo(
            "0 at most once, 1 at least once. 2: the broker confirms in two steps; a message can"
                + " still be lost or sent twice if the server restarts in between. With 1 and 2"
                + " the node waits for the broker to acknowledge.");
  }

  private static String qosHelp(Class<? extends Record> config) {
    return java.util.Arrays.stream(config.getRecordComponents())
        .filter(c -> c.getName().equals("qos"))
        .findFirst()
        .orElseThrow()
        .getAnnotation(com.modcron.node.Field.class)
        .help();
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
                + " dropped, with an error line in the node log and an alarm that is shown until"
                + " the node is reset, disabled or changed by a deploy, or the server stops. The"
                + " connection stays.")
        .contains(
            "A QoS 1 or 2 message that can never fit (it is larger than this server's connections"
                + " memory can give one connection) is acknowledged and dropped, with an error line"
                + " in the node log and an alarm that is shown until the node is reset, disabled or"
                + " changed by a deploy, or the server stops.")
        .contains("If the server has no room for the value now, it is not built:")
        .contains(
            "A value this server can never give the memory for is not built either, and the message"
                + " is dropped. At QoS 1 and 2 it is acknowledged, so the broker does not send it"
                + " again, with an error line in the node log and an alarm that is shown until the"
                + " node is reset, disabled or changed by a deploy, or the server stops. At QoS 0 a"
                + " warning line in the node log and an alarm say so; that alarm ends when the next"
                + " message is taken.")
        .contains("A body of 4 MB or more that is not plain ASCII text (");
  }

  /** No id in the message repeats: the help used to send people to the message id for it. */
  @Test
  void theHelpSaysToDropRepeatsBySomethingThePublisherPutsInTheMessage() {
    String node =
        MqttIn.class.getAnnotation(com.modcron.node.NodeType.class).description();
    String service =
        java.util.Arrays.stream(MqttBroker.class.getRecordComponents())
            .filter(c -> c.getName().equals("keepWhileAway"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class)
            .help();
    for (String help : java.util.List.of(node, service)) {
      assertThat(help.replaceAll("\\s+", " "))
          .contains("have the publisher put an id or a sequence number of its own in each message")
          .doesNotContain("message id");
    }
  }

  /** Turned off while messages wait, they are lost, and only the node log said so. */
  @Test
  void theHelpOfKeepMessagesWhileAwaySaysWhatTurningItOffDeletes() {
    String help =
        java.util.Arrays.stream(MqttBroker.class.getRecordComponents())
            .filter(c -> c.getName().equals("keepWhileAway"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class)
            .help();
    assertThat(help)
        .contains(
            "Turning this off deletes the QoS 2 messages that are kept on disk for this session and"
                + " still wait for the flow. Let the flow handle them first.");
  }

  /** A corrected password is no change to deploy: the help must not send anyone to a deploy. */
  @Test
  void theWordsForARefusedSignInSayWhatStartsEachNodeAgain() {
    assertThat(MqttIn.class.getAnnotation(com.modcron.node.NodeType.class).description())
        .contains(
            "Correct the password in the service: the node goes on by itself after that, without a"
                + " deploy. If you correct the user name, deploy. If both are right, reset the"
                + " node;")
        .contains(
            "At a broker that speaks only MQTT 3.1 the node can already stop trying after fewer"
                + " than "
                + MqttRefusals.GIVE_UP_AFTER
                + " refused sign-ins.");
    assertThat(MqttOut.class.getAnnotation(com.modcron.node.NodeType.class).description())
        .contains(
            "Correct the password in the service: the node goes on by itself after that, without a"
                + " deploy. If you correct the user name, deploy. If both are right, reset the"
                + " node.");
    assertThat(
            MqttShared.signInStoppedAlarm(
                new org.eclipse.paho.client.mqttv3.MqttException(
                    org.eclipse.paho.client.mqttv3.MqttException.REASON_CODE_NOT_AUTHORIZED)))
        .contains(
            "Correct the password in the service (the node then goes on by itself), or allow the"
                + " user at the broker and reset the node.")
        .hasSizeLessThanOrEqualTo(200);
  }
}
