// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.Problem;
import com.modcron.node.ServiceType;
import java.util.List;

/**
 * The service type {@code mqtt-broker}: an MQTT broker and how to sign in to it. MQTT In and MQTT
 * Out pick one; nodes that pick services with equal settings share one connection to the broker.
 */
@ServiceType(
    id = "mqtt-broker",
    name = "MQTT broker",
    icon = "router",
    description =
        "An MQTT broker and how to sign in to it. MQTT In and MQTT Out nodes that use services with"
            + " the same settings share one connection to the broker.")
public record MqttBroker(
    @Field(
            label = "Broker address",
            kind = FieldKind.TEXT,
            required = true,
            help =
                "The address of the MQTT broker, for example broker.example.com:1883 or"
                    + " ssl://broker.example.com:8883. Schemes: tcp (also written mqtt), ssl"
                    + " (mqtts), ws, wss. Without a scheme it is tcp. Do not put a user name or"
                    + " password in it: use the User name and Password fields.")
        String url,
    @Field(
            label = "Client id",
            kind = FieldKind.TEXT,
            notCopiedOnDuplicate = true,
            help =
                "The client id the broker sees. Leave empty to get a generated one. Two connections"
                    + " to one broker must not use the same client id: the broker closes the older"
                    + " one. Nodes that share this service share one connection, so they can use"
                    + " the same id. A duplicate of this service leaves it empty, so give the copy"
                    + " its own id or leave it empty.")
        String clientId,
    @Field(
            label = "User name",
            kind = FieldKind.TEXT,
            help = "The user name to sign in with. Leave empty to connect without one.")
        String username,
    @Field(
            label = "Password",
            kind = FieldKind.SECRET,
            help =
                "The password to sign in with. It is kept in the secrets store, never in the"
                    + " configuration. Leave empty for none.")
        String password,
    @Field(
            label = "TLS",
            kind = FieldKind.BOOLEAN,
            defaultValue = "false",
            help =
                "Connect over TLS. The broker's certificate is checked against the server's"
                    + " trusted certificates. It is also on if the address starts with ssl://,"
                    + " mqtts:// or wss://.")
        Boolean tls,
    @Field(
            label = "Turn off TLS certificate checks",
            kind = FieldKind.BOOLEAN,
            defaultValue = "false",
            help =
                "UNSAFE. On: the broker's certificate is not checked at all (not its issuer, its"
                    + " dates or its host name), so anyone on the network path can read and change"
                    + " the traffic and the password. Use it only for a test broker with a"
                    + " self-signed certificate. Has an effect only when TLS is on. Off (the"
                    + " default): the certificate must be valid.")
        Boolean skipTlsChecks) {

  static final String MOVED =
      "This node now takes its broker from a service: add an MQTT broker service and choose it"
          + " here.";

  /** The settings of the connection this service describes. */
  MqttShared.Settings settings() throws NodeError {
    String uri;
    try {
      uri = MqttShared.serverUri(url, Boolean.TRUE.equals(tls));
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage(), e);
    }
    return new MqttShared.Settings(
        uri,
        clientId == null ? "" : clientId.strip(),
        username,
        password,
        Boolean.TRUE.equals(skipTlsChecks));
  }

  /** The service a node names. */
  static MqttBroker of(NodeHost<?> host, String name) throws NodeError {
    if (name == null || name.isBlank()) {
      throw new NodeError(MOVED);
    }
    MqttBroker b = host.service(name.strip(), MqttBroker.class);
    if (b == null) {
      throw new NodeError("The service " + name + " has no settings");
    }
    return b;
  }

  /** Checks of the broker field, shared by both node types. */
  static void check(String broker, DraftView draft, List<Problem> problems) {
    if (broker == null || broker.isBlank() || broker.contains("://") || broker.matches(".*:\\d+")) {
      problems.add(Problem.error("broker", MOVED));
    }
  }
}
