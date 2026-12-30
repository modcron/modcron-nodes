// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.PalettePart;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.eclipse.paho.client.mqttv3.MqttException;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "mqtt-out",
    name = "MQTT Out",
    category = "network",
    palettePart = PalettePart.OUTPUT,
    icon = "antenna-bars-5",
    description =
        """
        Publishes a value from the message to a topic on an MQTT broker, then passes the \
        message on by 'out' unchanged. The topic may use `{{path}}`. The body is the value at \
        the payload path: text as it is, anything else as JSON text; or, if an attachment name \
        is set, that attachment's bytes.

        ## What it does

        The connection is shared with every node that has the same broker settings and is made \
        again, with a wait of 1 to 60 seconds, when it is lost. The wait starts again from 1 \
        second only once a connection has stayed up 30 seconds, and while the broker accepts \
        and drops connections the node's alarm says how many drops in a row and when the next \
        try is.

        A broker that cannot be reached at all (a wrong address, no answer, a refused \
        connection, a certificate this server does not trust), or that refuses the sign-in, \
        the client id or the protocol version, raises one alarm from the first failed try, \
        naming the cause in short (the node log has it whole); it ends at the next connection. \
        If the sign-in is refused, the node tries 5 times, over about 6 minutes. After 5 refused \
        sign-ins the node stops trying, because more could lock the account. Correct the password \
        in the service: the node goes on by itself after that, without a deploy. If you correct the user name, \
        deploy. If both are right, reset the node.

        If the connection is not there the node waits for it up to the time limit.

        ## Limits

        At most 10 publishes wait for the broker's acknowledgement at once on a connection \
        (QoS 1 and 2). The others wait for a place within the same time limit.

        ## Errors

        These go to the error output with the message unchanged:

        - no connection within the time limit;
        - the broker refusing the sign-in;
        - a publish that the broker does not acknowledge within the time limit (QoS 1 and 2);
        - a topic that is empty or holds wildcards;
        - a missing value or attachment;
        - a missing service.

        ## Good to know

        The message is really published even when simulated, so this node is not safe to \
        simulate.""")
public class MqttOut implements ProcessNode<MqttOut.Config> {

  public record Config(
      @Field(
              label = "Broker",
              kind = FieldKind.SERVICE,
              serviceType = "mqtt-broker",
              help = MqttHelp.BROKER)
          String broker,
      @Field(
              label = "Topic",
              kind = FieldKind.TEXT,
              required = true,
              templates = true,
              help =
                  "The topic to publish to, for example home/kitchen/light. May use {{path}}. No"
                      + " wildcards.")
          String topic,
      @Field(
              label = "QoS",
              kind = FieldKind.NUMBER,
              defaultValue = "0",
              help =
                  "0 at most once, 1 at least once. 2: the broker confirms in two steps; a message"
                      + " can still be lost or sent twice if the server restarts in between. With 1"
                      + " and 2 the node waits for the broker to acknowledge.")
          Integer qos,
      @Field(
              label = "Retain",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Ask the broker to keep the message and give it to future subscribers. An empty"
                      + " text with retain on clears the kept message.")
          Boolean retain,
      @Field(
              label = "Payload path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = "Where the value to publish is. Not used when an attachment name is set.")
          String payloadPath,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              help =
                  "Publish the bytes of this attachment instead of a value. Leave empty for none.")
          String attachmentName,
      @Field(
              label = "Publish time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "10",
              help = "How long to wait for the connection and for the broker's acknowledgement.")
          Integer timeoutSeconds) {}

  private volatile MqttShared.Link link;

  /** Guards a link opened again against the stop: none is opened after it. */
  final Object startLock = new Object();

  private boolean stopped;

  /** Whether the not-connected alarm (the broker not reached, or the sign-in refused) is up. */
  private volatile boolean notConnectedUp;

  @Override
  public void start(NodeHost<Config> host) throws Exception {
    synchronized (startLock) {
      openLink(host);
    }
  }

  /** Leaves the connection whose sign-in was refused for one with what the service has now. */
  private void openAgain(NodeHost<Config> host) {
    synchronized (startLock) {
      if (stopped) {
        return; // the stop closes the link
      }
      host.log().info("The broker service's sign-in has changed: connecting again with the new one.");
      link.close();
      try {
        openLink(host);
      } catch (Exception e) {
        host.log().error("Cannot connect with the changed broker service: " + Why.of(e), e);
        host.alarm("Not connected to the broker: correct the MQTT broker service, then reset this"
            + " node (see the node log).");
      }
    }
  }

  private void openLink(NodeHost<Config> host) throws Exception {
    Config c = host.config();
    MqttShared.Settings settings = MqttBroker.of(host, c.broker()).settings();
    link =
        MqttShared.open(
            settings,
            0,
            new MqttShared.Events() {
              @Override
              public void connected(boolean again) {
                host.log()
                    .info((again ? "Connected again to " : "Connected to ") + settings.address());
                if (notConnectedUp) {
                  notConnectedUp = false; // a flapping broker's alarm is not this one
                  host.clearAlarm();
                }
              }

              @Override
              public void lost(String why) {
                host.log()
                    .warn(
                        "No connection to " + settings.address() + ": " + why + ". Trying again.");
              }

              @Override
              public void retrying(MqttShared.Retry retry) {
                if (retry.dropsInARow() > 0 || retry.serverRefused()) {
                  // The broker flaps, or this server has no room for the connection: the
                  // alarm stays up until a connection stays up.
                  notConnectedUp = false;
                  host.alarm(MqttShared.retryAlarm(settings.address(), retry));
                } else if (retry.notReached()) {
                  // one alarm while not connected, raised at the first failed try; its text moves
                  notConnectedUp = true;
                  host.alarm(MqttShared.notConnectedAlarm(retry));
                }
              }

              @Override
              public void stayedUp() {
                host.clearAlarm();
              }

              @Override
              public void warned(String line) {
                host.log().warn(line);
              }

              @Override
              public void note(String line) {
                host.log().info(line);
              }

              @Override
              public void notWritten(String words) {
                host.log().warn(words);
              }

              @Override
              public void keptDropped(int count, String words) {
                host.log().warn(words + ".");
                host.alarm(words.length() > 200 ? words.substring(0, 199) + "\u2026" : words);
              }

              @Override
              public boolean signInChanged() {
                if (!MqttBroker.changed(host, c.broker(), settings)) {
                  return false;
                }
                Thread.ofVirtual().name("mqtt-sign-in").start(() -> openAgain(host));
                return true;
              }

              @Override
              public void signInStopped(Throwable refusal) {
                String text = MqttShared.signInStoppedAlarm(refusal);
                host.log().error(text, refusal);
                notConnectedUp = true;
                host.alarm(text);
              }

              @Override
              public void failed(String why, Throwable cause) {
                host.log().error(why, cause);
                notConnectedUp = true;
                host.alarm(
                    "Not connected to the broker: "
                        + MqttShared.shortCause(cause, settings.uri())
                        + ".");
              }
            },
            new MqttShared.Leases() {
              @Override
              public com.modcron.node.ConnectionLease client() {
                return host.connections().open(MqttShared.clientNeed(settings));
              }

              @Override
              public com.modcron.node.ConnectionLease filter(String filter) {
                return host.connections().open(MqttShared.filterNeed(settings, filter));
              }
            },
            MqttShared.tlsFactory(host, settings),
            MqttQos2Store.serverFolder(host, settings),
            host.pluginDataMark());
  }

  @Override
  public void stop(NodeHost<Config> host) {
    MqttShared.Link open;
    synchronized (startLock) {
      stopped = true;
      open = link;
      link = null;
    }
    if (open != null) {
      open.close();
    }
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    MqttShared.Link l = link;
    if (l == null) {
      throw new NodeError("The node is not connected to a broker");
    }
    String topic;
    try {
      topic = Path.render(c.topic() == null ? "" : c.topic(), in).strip();
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad topic: " + e.getMessage(), e);
    }
    if (topic.isEmpty()) {
      throw new NodeError("There is no topic to publish to");
    }
    if (topic.contains("#") || topic.contains("+")) {
      throw new NodeError(
          "A topic to publish to cannot hold wildcards: " + Paths.shown(c.topic(), in, topic));
    }
    int qos = c.qos() == null ? 0 : c.qos();
    if (qos < 0 || qos > 2) {
      throw new NodeError("QoS is 0, 1 or 2");
    }
    byte[] body = body(in, c);
    long timeoutMillis =
        1000L * (c.timeoutSeconds() == null ? 10 : Math.max(1, c.timeoutSeconds()));
    try {
      l.publish(topic, body, qos, Boolean.TRUE.equals(c.retain()), timeoutMillis);
    } catch (java.util.concurrent.TimeoutException e) {
      throw new NodeError(
          "Not published within " + Sizes.seconds(timeoutMillis / 1000) + ": " + Why.of(e), e);
    } catch (MqttException e) {
      throw publishFailed(qos, e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new NodeError("The publish was interrupted", e);
    }
    return Outputs.to("out", in);
  }

  /**
   * The error for a publish that Paho failed. A QoS 1 or 2 message lost in flight with its
   * connection says it is not confirmed rather than not published.
   */
  static NodeError publishFailed(int qos, MqttException e) {
    if (qos > 0 && e.getReasonCode() == MqttException.REASON_CODE_CONNECTION_LOST) {
      // The broker may have got a QoS 1 or 2 message before the connection was lost, and with
      // the session kept Paho sends it again on the next connection, so the broker may still
      // get it: a flow that sends it again on this error would send it twice.
      return new NodeError(
          "Not confirmed: the connection was lost before the broker acknowledged the message."
              + " It may have been published, and with 'Keep messages while away' the broker"
              + " may still get it when the connection is back: check before sending it"
              + " again ("
              + Why.of(e)
              + ")",
          e);
    }
    return new NodeError("Not published: " + Why.of(e), e);
  }

  static byte[] body(Message in, Config c) throws NodeError {
    if (c.attachmentName() != null && !c.attachmentName().isBlank()) {
      Attachment a = in.attachments().get(c.attachmentName());
      if (a == null) {
        throw new NodeError("The message has no attachment named " + c.attachmentName());
      }
      return a.copyBytes();
    }
    String path =
        c.payloadPath() == null || c.payloadPath().isBlank() ? "payload" : c.payloadPath();
    JsonNode value;
    try {
      value = Path.parse(path).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad payload path: " + e.getMessage(), e);
    }
    if (value == null || value.isNull()) {
      throw new NodeError("There is no value at " + path);
    }
    return (value.isString() ? value.asString() : value.toString())
        .getBytes(StandardCharsets.UTF_8);
  }

  /**
   * Whether the broker service it names says not to check the broker's certificate (with TLS), read
   * as at start: a change to the service counts from the node's next start.
   */
  @Override
  public boolean skipsTlsChecks(Config c, com.modcron.node.ServiceView services) {
    MqttShared.Settings s = MqttShared.settingsOf(services, c.broker());
    return s != null && s.skipsTlsChecks();
  }

  /**
   * The MQTT client of its broker (one for all nodes on the same broker settings, keyed by them)
   * and nothing more: what it opens while connected.
   */
  @Override
  public List<com.modcron.node.ConnectionNeed> connections(
      Config c, com.modcron.node.ServiceView services) {
    MqttShared.Settings s = MqttShared.settingsOf(services, c.broker());
    return s == null ? List.of() : List.of(MqttShared.clientNeed(s));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    MqttBroker.check(c.broker(), draft, problems);
    if (c.topic() == null || c.topic().isBlank()) {
      problems.add(Problem.error("topic", "A topic is required."));
    } else {
      Paths.checkTemplate("topic", c.topic(), problems);
      if (c.topic().contains("#") || c.topic().contains("+")) {
        problems.add(Problem.error("topic", "A topic to publish to cannot hold wildcards."));
      }
    }
    if (c.qos() != null && (c.qos() < 0 || c.qos() > 2)) {
      problems.add(Problem.error("qos", "QoS is 0, 1 or 2."));
    }
    if (c.payloadPath() != null && !c.payloadPath().isBlank()) {
      Paths.checkPath("payloadPath", c.payloadPath(), problems);
    }
    if (c.timeoutSeconds() != null && c.timeoutSeconds() < 1) {
      problems.add(Problem.error("timeoutSeconds", "The publish time limit is at least 1 second."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.callsOut());
  }
}
