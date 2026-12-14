// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

/** Help texts the two MQTT node types share, so that both say the same. */
final class MqttHelp {
  private MqttHelp() {}

  static final String BROKER =
      "The MQTT broker service to use: an address and sign-in kept once and "
      + "shared. Nodes whose services have the same settings share one connection to "
      + "the broker.\n\n"
      + "With TLS, the broker's certificate is checked unless the service's 'Don't "
      + "check the server's certificate' is on (anyone on the network path could "
      + "then read or change the traffic); a change to the service takes effect at "
      + "this node's next start.";
}
