// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.NodeError;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.Test;

/**
 * What MQTT Out says when Paho fails a publish: a QoS 1 or 2 message lost in flight with its
 * connection is not confirmed and may have been published, since the broker may have got it or may
 * still get it; everything else is not published.
 */
class MqttOutPublishFailedTest {
  private static final int LOST = MqttException.REASON_CODE_CONNECTION_LOST;

  @Test
  void aQosOneOrTwoMessageLostInFlightIsNotConfirmedAndMayHaveBeenPublished() {
    for (int qos : new int[] {1, 2}) {
      MqttException cause = new MqttException(LOST);
      NodeError e = MqttOut.publishFailed(qos, cause);
      assertThat(e.getMessage())
          .as("QoS " + qos)
          .isEqualTo(
              "Not confirmed: the connection was lost before the broker acknowledged the message."
                  + " It may have been published, and with 'Keep messages while away' the broker"
                  + " may still get it when the connection is back: check before sending it"
                  + " again (Connection lost)");
      assertThat(e).as("QoS " + qos).hasCause(cause);
    }
  }

  @Test
  void aQosZeroMessageOnALostConnectionIsNotPublished() {
    MqttException cause = new MqttException(LOST);
    NodeError e = MqttOut.publishFailed(0, cause);
    assertThat(e.getMessage()).isEqualTo("Not published: Connection lost");
    assertThat(e).hasCause(cause);
  }

  @Test
  void anyOtherFailureOfAQosOneOrTwoPublishIsNotPublished() {
    for (int qos : new int[] {1, 2}) {
      MqttException cause = new MqttException(MqttException.REASON_CODE_NOT_AUTHORIZED);
      NodeError e = MqttOut.publishFailed(qos, cause);
      assertThat(e.getMessage()).as("QoS " + qos).isEqualTo("Not published: " + cause.getMessage());
      assertThat(e).as("QoS " + qos).hasCause(cause);
    }
  }
}
