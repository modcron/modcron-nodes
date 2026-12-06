// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

/** Help texts the two MQTT node types share, so that both say the same. */
final class MqttHelp {
  private MqttHelp() {}

  static final String BROKER =
      "The MQTT broker service to use: an address and sign-in kept once and shared. Nodes whose"
          + " services have the same settings share one connection to the broker.";
}
