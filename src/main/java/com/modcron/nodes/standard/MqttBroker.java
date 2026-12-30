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
        """
        An MQTT broker and how to sign in to it. MQTT In and MQTT Out nodes that use services \
        with the same settings share one connection to the broker.

        ## What it does

        MQTT In acknowledges a QoS 1 or 2 message to the broker only once the flow has taken \
        it, so the nodes on one connection get its QoS 1 and 2 messages in one line: a node \
        whose flow has no room holds back the others (their alarm says so). Give a node that must \
        not wait for another its own service with its own client id.

        With 'Keep messages while away' on, the broker also keeps QoS 1 and 2 messages while \
        the nodes are disabled, redeploying, reconnecting or the server is down, and sends \
        them afterwards.""")
public record MqttBroker(
    @Field(
            label = "Broker address",
            kind = FieldKind.TEXT,
            required = true,
            help =
                "The address of the MQTT broker, for example "
                + "broker.example.com:1883 or ssl://broker.example.com:8883. "
                + "Schemes: tcp (also written mqtt), ssl (mqtts), ws, wss. Without a "
                + "scheme it is tcp.\n\n"
                + "Do not put a user name or password in it: use the User name and "
                + "Password fields.")
        String url,
    @Field(
            label = "Client id",
            kind = FieldKind.TEXT,
            notCopiedOnDuplicate = true,
            help =
                "The client id the broker sees. Leave empty to get a generated one.\n\n"
                + "Two connections to one broker must not use the same client id: "
                + "the broker closes the older one. Nodes that share this service "
                + "share one connection, so they can use the same id. A duplicate of "
                + "this service leaves it empty, so give the copy its own id or "
                + "leave it empty.\n\n"
                + "Required with 'Keep messages while away': the broker keeps the "
                + "messages for this id.\n\n"
                + "With 'Keep messages while away', another client id or broker address "
                + "starts a new session at the broker. QoS 2 messages an MQTT In still "
                + "has on disk from the session before are handed over to the flow. If "
                + "you change that node's topic in the same deploy, the ones the new "
                + "topic does not cover are dropped, and the node log says so: deploy "
                + "the two changes one after the other. The "
                + "old session stays at the broker, which goes on keeping messages for "
                + "it: going back to the old id later delivers those too, also the ones "
                + "that arrived with the new id meanwhile. To end the old session, "
                + "remove it at the broker, or connect once with the old id and a clean "
                + "session.")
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
                "The password to sign in with. It is kept in the server's encrypted secrets file, never in the"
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
            label = "Don't check the server's certificate",
            kind = FieldKind.BOOLEAN,
            defaultValue = "false",
            help =
                "Off (the default): with TLS, the broker's certificate must come "
                + "from an authority this server trusts (Java's own, or one in "
                + "modcron.tls.extra-certificates) and name the broker's host.\n\n"
                + "On: it is not checked at all (any issuer, self-signed, expired, "
                + "any name), for a broker whose certificate cannot be put there. "
                + "Anyone on the network path could then read or change the traffic, "
                + "the password included. Has an effect only with TLS. The draft "
                + "check and the log of each MQTT node using this service say so. A "
                + "change here takes effect at each node's next start.")
        Boolean skipTlsChecks,
    @Field(
            label = "Keep messages while away",
            kind = FieldKind.BOOLEAN,
            defaultValue = "false",
            help =
                "On: the connection keeps its session at the broker (clean session "
                + "off). The broker keeps the subscriptions of MQTT In and queues "
                + "their QoS 1 and 2 messages while the nodes are disabled, "
                + "redeploying, reconnecting or the server is down, and sends them "
                + "when they are back. Off (the default): a clean session; messages "
                + "published while away are not kept.\n\n"
                + "The broker decides how long and how many (its session expiry and "
                + "queue limits). Needs a fixed Client id.\n\n"
                + "A message may arrive twice (at least once). If that matters, have "
                + "the publisher put an id or a sequence number of its own in each "
                + "message, and drop repeats by that.\n\n"
                + "A QoS 2 message is also kept in a file until the flow has taken "
                + "it, so a restart of the server does not lose it; a power cut can "
                + "lose it. The files are in the server's data folder, in the "
                + "folder the standard nodes keep for the whole server, under mqtt. "
                + "They hold at most as many messages as the broker sends before it "
                + "waits for an answer (20 on Mosquitto), each as large as the "
                + "largest message.\n\n"
                + "Turned off, the QoS 2 messages still in files go to the flow at "
                + "the next connect; one the flow took before may arrive twice. What "
                + "the broker still has for this session is gone: the session ends.\n\n"
                + "A message for a topic no MQTT In on this connection uses any more "
                + "is acknowledged, dropped and its topic unsubscribed (one info "
                + "line): so a node disabled while others on the same connection run "
                + "does not get its messages kept.")
        Boolean keepWhileAway) {

  static final String KEEP_NEEDS_CLIENT_ID =
      "'Keep messages while away' needs a fixed Client id: the broker keeps the messages for"
          + " that id, and a generated one is new at every start. Set a Client id that no other"
          + " connection to this broker uses, or turn the setting off.";

  public MqttBroker {
    if (Boolean.TRUE.equals(keepWhileAway) && (clientId == null || clientId.isBlank())) {
      throw new IllegalArgumentException(KEEP_NEEDS_CLIENT_ID);
    }
  }

  /** Without 'Keep messages while away' (off). */
  public MqttBroker(
      String url,
      String clientId,
      String username,
      String password,
      Boolean tls,
      Boolean skipTlsChecks) {
    this(url, clientId, username, password, tls, skipTlsChecks, false);
  }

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
        Boolean.TRUE.equals(skipTlsChecks),
        Boolean.TRUE.equals(keepWhileAway));
  }

  /** Whether the service signs in, or connects, in another way than a link was opened with. */
  static boolean changed(NodeHost<?> host, String name, MqttShared.Settings opened) {
    try {
      return !of(host, name).settings().key().equals(opened.key());
    } catch (NodeError | RuntimeException e) {
      return false; // no sign-in to be had there: the one it has stays
    }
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
