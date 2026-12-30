// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.ConnectionLease;
import com.modcron.node.ConnectionsFull;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

/**
 * The MQTT connections of the standard nodes. Nodes with identical broker settings (address, client
 * id, user name, password and TLS) share one connection to the broker; each node holds a {@link
 * Link} to it. There is one registry per plugin class loader, so one per server.
 *
 * <p>The connection is kept up for as long as any link is open: it connects on a thread of its own,
 * and when the connection is lost or cannot be made it tries again after 1, 2, 4 ... up to 60
 * seconds, each 20 % earlier or later at random. The wait starts again from 1 second only once a
 * connection has stayed up {@link #STABLE_SECONDS} seconds: a broker that accepts a connection and
 * drops it at once (a client id used twice is one cause) gets a growing wait, not one second every
 * time. Subscriptions are made again after each reconnect. Nothing here throws to the
 * engine: events go to the links.
 *
 * <p>Messages are acknowledged to the broker only once every node they are for has taken them
 * (manual acks): one in-order stream per connection, handed to the nodes on a thread of the
 * connection's own. A node that refuses a message at QoS 1 or 2 ({@link Delivery#REFUSED}) is
 * offered it again at the busy back-off (1, 2 ... 30 seconds, 20 % either way), and every message
 * after it on that connection waits: the broker holds them, unacknowledged. With {@link
 * Settings#keepWhileAway} the session is not clean, so the broker also keeps the subscriptions and
 * the QoS 1/2 messages while the client is away, and sends again what was not acknowledged.
 */
final class MqttShared {
  private MqttShared() {}

  /** The most seconds between two connection attempts. */
  static final int MAX_BACKOFF_SECONDS = 60;

  /** The most seconds between two tries of what the broker refuses until something is changed. */
  static final int MAX_REFUSAL_BACKOFF_SECONDS = 300;

  /** How long the PUBRELs for messages a node does not have are counted before they are said. */
  static final int UNKNOWN_RELEASED_UNITS = 5;

  /** The seconds a connection waits for one before it until the node log says so. */
  static final int SAY_WAIT_UNITS = 5;

  /** The seconds between two looks for a corrected sign-in while the broker refuses it. */
  static final int SIGN_IN_LOOK_UNITS = 5;

  /** How long a connection must stay up before the wait starts again from 1 s. */
  static final long STABLE_SECONDS = 30;

  /** Milliseconds in a second of waiting and of staying up: tests make it shorter. */
  static volatile long unitMillis = 1000;

  /** How long a connection must stay up, in milliseconds: tests set it apart from the unit. */
  static volatile long stableMillis = STABLE_SECONDS * 1000;

  /** A factor from 0.8 to 1.2 for each wait, so nodes that lost one broker do not retry in step. */
  static volatile java.util.function.DoubleSupplier jitter =
      () -> 0.8 + 0.4 * java.util.concurrent.ThreadLocalRandom.current().nextDouble();

  /** What a node tells the broker and how it signs in. */
  record Settings(
      String uri,
      String clientId,
      String username,
      String password,
      boolean insecureTls,
      boolean keepWhileAway) {
    Settings(String uri, String clientId, String username, String password) {
      this(uri, clientId, username, password, false, false);
    }

    Settings(
        String uri, String clientId, String username, String password, boolean insecureTls) {
      this(uri, clientId, username, password, insecureTls, false);
    }

    /** Whether the connection speaks TLS (ssl:// or wss://). */
    boolean tls() {
      return uri.startsWith("ssl:") || uri.startsWith("wss:");
    }

    /**
     * Whether the broker's certificate is not checked: the service's option, with TLS. What the
     * node types say in {@code skipsTlsChecks}, and the only case they ask the host for {@code
     * TlsTrust.UNVERIFIED}.
     */
    boolean skipsTlsChecks() {
      return insecureTls && tls();
    }

    /** The address for logs and messages: never with user info, whatever {@link #uri} holds. */
    String address() {
      return withoutUserInfo(uri);
    }

    /** What makes two nodes share a connection. The password is only kept as a hash. */
    Key key() {
      return new Key(
          uri,
          clientId,
          username == null ? "" : username,
          sha256(password),
          insecureTls,
          keepWhileAway);
    }
  }

  record Key(
      String uri,
      String clientId,
      String username,
      String passwordHash,
      boolean insecureTls,
      boolean keepWhileAway) {}

  /** One incoming message, as the broker sent it. */
  record Incoming(
      String topic,
      byte[] payload,
      int qos,
      boolean retained,
      boolean duplicate,
      com.modcron.node.MemoryLease work) {
    Incoming(String topic, byte[] payload, int qos, boolean retained, boolean duplicate) {
      this(topic, payload, qos, retained, duplicate, null);
    }

    /**
     * The working memory reserved for this message before its body was read, which the one node it
     * is for builds within (a QoS 0 message for a single node); null otherwise.
     */
    @Override
    public com.modcron.node.MemoryLease work() {
      return work;
    }
  }

  /** What a node did with a message it was handed. */
  enum Delivery {
    /** Taken into the flow. */
    TAKEN,
    /** Not taken, for good (it cannot become a flow message, or it is QoS 0): not offered again. */
    DROPPED,
    /** Not taken now (the flow is busy, the node disabled or replaced): offer it again later. */
    REFUSED
  }

  /** A node's handling of the messages of one subscription. */
  @FunctionalInterface
  interface Receiver {
    Delivery receive(Incoming in);
  }

  /** The most seconds between two offers of a refused message (the busy back-off). */
  static final int MAX_REFUSED_BACKOFF_SECONDS = 30;

  /** The keepalive, in seconds: tests make it shorter to run a busy flow past it. */
  static volatile int keepAliveSeconds = 30;

  /** How long a subscription waits for the broker's answer (SUBACK), not counting our own wait. */
  static final long SUBSCRIBE_WAIT_MILLIS = 15_000;

  /**
   * Whether a subscription asked at {@code startNanos} has waited long enough for its answer at
   * {@code nowNanos}: {@link #SUBSCRIBE_WAIT_MILLIS}, plus the time the reading thread waited for
   * its connection's own room meanwhile ({@code ownWaitNanos}: the answer was there, behind a
   * message not yet read), and never more than one and a half keepalives in all.
   */
  static boolean subscribeWaitOver(
      long startNanos, long nowNanos, long ownWaitNanos, int keepAliveSeconds) {
    long most = Math.max(SUBSCRIBE_WAIT_MILLIS, keepAliveSeconds * 1500L) * 1_000_000;
    long wait = Math.min(most, SUBSCRIBE_WAIT_MILLIS * 1_000_000 + Math.max(0, ownWaitNanos));
    return nowNanos - startNanos >= wait;
  }

  /**
   * The QoS 1/2 messages Paho had read but not yet handed to us when the connection was lost: its
   * callback queue, which Paho clears at the next connect. Read through reflection (Paho 1.2.5
   * keeps it private); an empty list if that is not possible.
   */
  static List<org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish> pahoInbound(
      MqttAsyncClient client) {
    List<org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish> out = new java.util.ArrayList<>();
    try {
      java.lang.reflect.Field comms = MqttAsyncClient.class.getDeclaredField("comms");
      comms.setAccessible(true);
      Object cc = comms.get(client);
      java.lang.reflect.Field cb = cc.getClass().getDeclaredField("callback");
      cb.setAccessible(true);
      Object callback = cb.get(cc);
      java.lang.reflect.Field q = callback.getClass().getDeclaredField("messageQueue");
      q.setAccessible(true);
      java.util.Vector<?> queue = (java.util.Vector<?>) q.get(callback);
      synchronized (queue) {
        for (Object o : queue) {
          if (o instanceof org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish p
              && p.getMessage().getQos() > 0) {
            out.add(p);
          }
        }
      }
    } catch (ReflectiveOperationException | RuntimeException e) {
      // another Paho: nothing to count; said once in the server log (pahoInboundReadable)
      return null;
    }
    return out;
  }

  private static final java.util.concurrent.atomic.AtomicBoolean PAHO_INBOUND_CHECKED =
      new java.util.concurrent.atomic.AtomicBoolean();

  /**
   * Once per server run, at the first client: whether Paho's callback queue can be read, and a
   * warning in the server log if not, so a Paho that renamed its fields is never silent.
   */
  static void checkPahoInbound(MqttAsyncClient client) {
    if (PAHO_INBOUND_CHECKED.compareAndSet(false, true) && pahoInbound(client) == null) {
      LOG.log(
          System.Logger.Level.WARNING,
          "MQTT In cannot read the MQTT client's inbound queue (a Paho other than 1.2.5?): QoS 1"
              + " and 2 messages lost when a clean-session connection drops are not counted or"
              + " alarmed.");
    }
  }

  /** What a held message counts for: its payload, its topic and the objects around them. */
  static long frameBytes(Incoming in) {
    return frameBytes(in.payload().length, in.topic());
  }

  static long frameBytes(int payloadLength, String topic) {
    return payloadLength + 2L * topic.length() + MqttReadGate.HELD_EXTRA_BYTES;
  }

  /**
   * Whether the client is making a connect now (Paho's own second try at MQTT 3.1 included). Read
   * through reflection (Paho 1.2.5 keeps it in its private ClientComms); true if that is not
   * possible, so a connect is never taken as ended when it is not known.
   */
  static boolean pahoConnecting(MqttAsyncClient client) {
    try {
      java.lang.reflect.Field comms = MqttAsyncClient.class.getDeclaredField("comms");
      comms.setAccessible(true);
      Object cc = comms.get(client);
      java.lang.reflect.Method m = cc.getClass().getMethod("isConnecting");
      m.setAccessible(true);
      return (Boolean) m.invoke(cc);
    } catch (ReflectiveOperationException | RuntimeException e) {
      return true;
    }
  }

  /** Tests: runs after a message was taken and before it is acknowledged to the broker. */
  static volatile Runnable beforeAck = null;

  /** Tests: runs after a message was acknowledged and before it leaves the line. */
  static volatile Runnable afterAck = null;

  /**
   * Tests: runs under the arrivals' lock after the checks that the client is connected and the
   * message's connection is this one, just before its acknowledgement is queued; null in use.
   */
  static volatile Runnable betweenAckCheckAndQueue = null;

  /**
   * Paho's queue of flows to send (acknowledgements, CONNECT, PINGREQ...): Paho 1.2.5's private
   * {@code MqttAsyncClient.comms -> ClientComms.clientState -> ClientState.pendingFlows}, a
   * Vector. Null if this Paho does not have it so (a Paho other than 1.2.5): its readers then do
   * without it. Readers: {@link #awaitAcksSent}, {@link #dropLeftAcks}; {@code
   * MqttPahoShapeTest} pins that it is found on the bundled Paho (it goes red on a Paho change).
   */
  static java.util.Vector<?> pahoPendingFlows(MqttAsyncClient client) {
    try {
      var comms = MqttAsyncClient.class.getDeclaredField("comms");
      comms.setAccessible(true);
      Object c = comms.get(client);
      var state = c.getClass().getDeclaredField("clientState");
      state.setAccessible(true);
      Object st = state.get(c);
      var pending = st.getClass().getDeclaredField("pendingFlows");
      pending.setAccessible(true);
      return pending.get(st) instanceof java.util.Vector<?> v ? v : null;
    } catch (ReflectiveOperationException | RuntimeException e) {
      return null;
    }
  }

  private static final java.util.concurrent.atomic.AtomicBoolean PAHO_FLOWS_SAID =
      new java.util.concurrent.atomic.AtomicBoolean();

  /**
   * Before a connect: takes out of Paho's queue of flows the acknowledgements of messages this
   * node took that are left from the connection before (an acknowledgement queued as that
   * connection was lost, after Paho cleared the queue). In Paho 1.2.5 a flow there that is not a
   * CONNECT makes the new connection's sender stop at once, so the CONNECT would never be written.
   * Only acknowledgements of received messages go: PUBACK (QoS 1, its packet id returned: the
   * broker sends that message again), PUBREC and PUBCOMP (QoS 2: the broker sends the PUBLISH or
   * the PUBREL again, and Paho answers it itself); everything else (an outbound PUBLISH or PUBREL
   * Paho sends again) stays. Paho's own disconnect clears that queue, so this only keeps what
   * Paho itself means. If the queue cannot be read (another Paho), says so once in the server log
   * and takes nothing out. Returns the QoS 1 packet ids taken out.
   */
  static List<Integer> dropLeftAcks(MqttAsyncClient client) {
    java.util.Vector<?> flows = pahoPendingFlows(client);
    List<Integer> ids = new java.util.ArrayList<>();
    if (flows == null) {
      if (PAHO_FLOWS_SAID.compareAndSet(false, true)) {
        LOG.log(
            System.Logger.Level.WARNING,
            "MQTT In cannot read the MQTT client's queue of waiting acknowledgements (a Paho other"
                + " than 1.2.5?): an acknowledgement left from a lost connection is not taken out before the next"
                + " connect.");
      }
      return ids;
    }
    synchronized (flows) {
      flows.removeIf(
          f -> {
            if (f instanceof org.eclipse.paho.client.mqttv3.internal.wire.MqttPubAck p) {
              ids.add(p.getMessageId());
              return true;
            }
            return f instanceof org.eclipse.paho.client.mqttv3.internal.wire.MqttPubRec
                || f instanceof org.eclipse.paho.client.mqttv3.internal.wire.MqttPubComp;
          });
    }
    return ids;
  }

  /** Tests: each message Paho hands to the node, as it arrives; null in use. */
  static volatile java.util.function.Consumer<MqttMessage> onArrived = null;

  /** Tests: runs as a message's held room passes from the read gate to its arrival; null in use. */
  static volatile Runnable onHeldRoomPassed = null;

  /** Tests: runs once a connect has returned, before what was taken before it is forgotten; null in use. */
  static volatile Runnable beforeSessionForget = null;

  /** Tests: runs before each subscribe, and may fail it as the client would. */
  interface SubscribeHook {
    void before(String filter) throws MqttException;
  }

  /** Tests: runs between the two steps of a node's stop: its connection closed, the node removed. */
  static volatile Runnable betweenStopSteps = null;

  /** Tests: {@link SubscribeHook}; null in use. */
  static volatile SubscribeHook beforeSubscribe = null;

  /** How often the line may empty for a message on disk without room before that is given up. */
  static final int DISK_FIRST_TRIES = 3;

  /** How long new messages are then read without a pause for the one on disk. */
  static volatile long diskFirstRestMillis = 60_000;

  /** The longest {@link #awaitAcksSent} waits. */
  static final long ACKS_SENT_WAIT_MILLIS = 1_000;

  /**
   * Waits, at most {@link #ACKS_SENT_WAIT_MILLIS}, until the acknowledgements this client has queued
   * have been handed to its sending thread, and a moment for it to write them: the read gate is
   * about to close the connection under the reading thread (a message not read), and without this
   * the messages just taken would not be acknowledged and the broker would send them again. What
   * Paho's own disconnect does with its quiesce time, which cannot be used from the reading thread.
   * Reads Paho's queue through reflection (Paho 1.2.5 keeps it private); returns at once if that is
   * not possible.
   */
  static void awaitAcksSent(MqttAsyncClient client) {
    java.util.Vector<?> flows = pahoPendingFlows(client);
    if (flows == null) {
      return;
    }
    long end = System.nanoTime() + ACKS_SENT_WAIT_MILLIS * 1_000_000;
    try {
      while (!flows.isEmpty() && System.nanoTime() < end) {
        Thread.sleep(5);
      }
      Thread.sleep(20); // the sending thread writes what it took
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** 1, 2, 4 ... 30 seconds, each 20 % earlier or later at random: when to offer it again. */
  static long refusedBackoffMillis(int attempt) {
    long base = Math.min(MAX_REFUSED_BACKOFF_SECONDS, 1L << Math.min(attempt, 20)) * unitMillis;
    return Math.max(1, Math.round(base * jitter.getAsDouble()));
  }

  /**
   * The connection will be tried again after {@code waitMillis}. {@code dropsInARow} is how many
   * connections in a row were made and then lost within {@link #STABLE_SECONDS} seconds (0 if the
   * broker is simply not there, or the last connection stayed up long enough). {@code tries} is how
   * many attempts in a row since then could not connect at all (0 if the last attempt was a
   * connection that was made and dropped), and {@code since} when the first of them failed.
   */
  record Retry(
      int dropsInARow,
      long waitMillis,
      String why,
      int tries,
      java.time.Instant since,
      boolean serverRefused,
      String cause) {
    Retry(int dropsInARow, long waitMillis, String why, int tries, java.time.Instant since) {
      this(dropsInARow, waitMillis, why, tries, since, false, null);
    }

    Retry(
        int dropsInARow,
        long waitMillis,
        String why,
        int tries,
        java.time.Instant since,
        boolean serverRefused) {
      this(dropsInARow, waitMillis, why, tries, since, serverRefused, null);
    }

    /** Whether it waits for the QoS 2 messages on disk ({@link #STORE_HELD} and the like). */
    boolean waitsForStore() {
      return why != null && (why.equals(STORE_HELD) || why.startsWith(STORE_NOT_SET_ASIDE));
    }

    /**
     * Whether the broker was not reached at all on the last attempt (and is not flapping, nor
     * refused by this server): what the nodes' not-connected alarm is for.
     */
    boolean notReached() {
      return tries > 0 && dropsInARow == 0 && !serverRefused;
    }
  }

  /** Why the broker was not reached, in short, for an alarm: {@link #shortCause}. */
  static final String CAUSE_UNKNOWN_HOST =
      "the broker's address is not known: check it in the service";

  static final String CAUSE_NO_ANSWER =
      "no answer from the broker: check the address and port, and the network";

  static final String CAUSE_REFUSED =
      "the connection was refused: check the address and port, and that the broker is running";

  static final String CAUSE_SIGN_IN =
      "the broker refused the sign-in: check the service's user name and password";

  /** CONNACK 5: some brokers answer a wrong password with it too. */
  static final String CAUSE_NOT_ALLOWED =
      "the broker refused the sign-in: check the service's user name and password, and that this"
          + " user may connect";

  static final String CAUSE_CLIENT_ID =
      "the broker refused the client id: change it in the service or allow it at the broker";

  static final String CAUSE_PROTOCOL =
      "the broker refused the protocol version: it must accept MQTT 3.1.1 or 3.1";

  static final String CAUSE_OTHER = "see the node log";

  /** The alarm once the sign-in is not tried any more. */
  static String signInStoppedAlarm(Throwable refusal) {
    boolean notAllowed =
        refusal instanceof MqttException m
            && m.getReasonCode() == MqttException.REASON_CODE_NOT_AUTHORIZED;
    return "Not trying again: the broker refused the sign-in "
        + MqttRefusals.GIVE_UP_AFTER
        + " times. Correct the password in the service (the node then goes on by itself), or "
        + (notAllowed
            ? "allow the user at the broker and reset the node."
            : "the user name and deploy. If both are right, reset the node.");
  }

  /** The alarm while the broker refuses a subscription. */
  static String subscriptionRefusedAlarm(String filter, long waitMillis) {
    String end =
        ". Allow it at the broker or change the topic. Trying again in "
            + Sizes.seconds(Math.max(1, Math.round(waitMillis / 1000.0)))
            + ".";
    String start = "The broker refused the subscription to ";
    int room = 200 - start.length() - end.length();
    return start
        + (filter.length() <= room ? filter : filter.substring(0, room - 1) + "\u2026")
        + end;
  }

  /** The short cause of a failed connect, for an alarm; the node log has the whole words. */
  static String shortCause(Throwable failure, String uri) {
    if (untrustedWords(failure, uri) != null) {
      return "the broker's certificate is not trusted: see the node log";
    }
    if (failure instanceof MqttException m) {
      switch (m.getReasonCode()) {
        case MqttException.REASON_CODE_FAILED_AUTHENTICATION:
          return CAUSE_SIGN_IN;
        case MqttException.REASON_CODE_NOT_AUTHORIZED:
          return CAUSE_NOT_ALLOWED;
        case MqttException.REASON_CODE_INVALID_CLIENT_ID:
          return CAUSE_CLIENT_ID;
        case MqttException.REASON_CODE_INVALID_PROTOCOL_VERSION:
          return CAUSE_PROTOCOL;
        default:
          break;
      }
    }
    for (Throwable t = failure; t != null; t = t.getCause()) {
      if (t instanceof java.net.UnknownHostException) return CAUSE_UNKNOWN_HOST;
      if (t instanceof java.net.ConnectException) {
        String m = t.getMessage() == null ? "" : t.getMessage().toLowerCase(Locale.ROOT);
        return m.contains("refused") ? CAUSE_REFUSED : CAUSE_NO_ANSWER;
      }
      if (t instanceof java.net.SocketTimeoutException
          || t instanceof java.net.NoRouteToHostException) {
        return CAUSE_NO_ANSWER;
      }
    }
    if (failure instanceof MqttException m
        && m.getReasonCode() == MqttException.REASON_CODE_CLIENT_TIMEOUT) {
      return CAUSE_NO_ANSWER;
    }
    return CAUSE_OTHER;
  }

  /**
   * The nodes' one alarm while the broker is not reached: since when, how many tries, the short
   * cause and the next try. No address (it may carry a user name): the node log has it.
   */
  static String notConnectedAlarm(Retry r) {
    long seconds = Math.max(1, Math.round(r.waitMillis() / 1000.0));
    String since =
        r.since() == null
            ? ""
            : " since "
                + java.time.format.DateTimeFormatter.ofPattern("HH:mm")
                    .withZone(java.time.ZoneOffset.UTC)
                    .format(r.since())
                + " UTC";
    String text =
        "Not connected to the broker"
            + since
            + " ("
            + r.tries()
            + (r.tries() == 1 ? " try" : " tries")
            + "): "
            + (r.cause() == null ? CAUSE_OTHER : r.cause())
            + ". Trying again in "
            + Sizes.seconds(seconds)
            + ".";
    return text.length() <= 200 ? text : text.substring(0, 199) + "\u2026";
  }

  /** What a client holds while connected, charged to the server's connections share. */
  static final long CLIENT_BYTES = 64 * 1024;

  /** And per topic filter it is subscribed to. */
  static final long SUBSCRIPTION_BYTES = 8 * 1024;

  /** The platform threads a Paho client runs while connected. */
  static final int CLIENT_THREADS = 4;

  /**
   * Where a connection takes its place in the server's connections share: a node's {@code
   * host.connections().open(need)} with the needs it declares (the connection rule). Each
   * throws {@link ConnectionsFull} when the server has no room.
   */
  interface Leases {
    /** The client's place: {@link #clientNeed}. */
    ConnectionLease client();

    /** A topic filter's place: {@link #filterNeed}. */
    ConnectionLease filter(String filter);

    /**
     * The node's working memory, from which a QoS 0 message is reserved before its body is read
     * ({@link MqttReadGate}). Null: not counted.
     */
    default com.modcron.node.NodeMemory memory() {
      return null;
    }

    /**
     * The working memory a QoS 0 message of this length needs while it is read and this node
     * builds its message from it. 0: nothing reserved.
     */
    default long qos0Need(long length) {
      return 0;
    }
  }

  /**
   * What a client to the broker of this service holds while connected: the node's declared
   * need. Nodes on one service share one client, and one place; the key is a hash, never a secret.
   */
  static com.modcron.node.ConnectionNeed clientNeed(Settings settings) {
    return new com.modcron.node.ConnectionNeed(
        sha256("mqtt-client\n" + settings.key()), "mqtt", CLIENT_BYTES, CLIENT_THREADS);
  }

  /** What one topic filter on that client holds. */
  static com.modcron.node.ConnectionNeed filterNeed(Settings settings, String filter) {
    return new com.modcron.node.ConnectionNeed(
        sha256("mqtt-filter\n" + settings.key() + "\n" + filter), "mqtt", SUBSCRIPTION_BYTES, 0);
  }

  /**
   * The broker settings of a service the config names, read at deploy (core's ServiceView), or null
   * when it is missing or not usable: then the node declares no need (the draft check reports the
   * config).
   */
  static Settings settingsOf(com.modcron.node.ServiceView services, String brokerService) {
    if (brokerService == null || brokerService.isBlank()) {
      return null;
    }
    MqttBroker b = services.service(brokerService, MqttBroker.class);
    if (b == null) {
      return null;
    }
    try {
      return b.settings();
    } catch (com.modcron.node.NodeError | RuntimeException e) {
      return null;
    }
  }

  /** What happens to a connection, told to every link on it. Called on threads of the client. */
  interface Events {
    /** Connected; {@code again} is true after a lost connection. */
    default void connected(boolean again) {}

    /** The connection was lost or could not be made; it will be tried again. */
    default void lost(String why) {}

    /** The connection will be tried again: see {@link Retry}. While drops > 0 the broker flaps. */
    default void retrying(Retry retry) {}

    /** A connection has stayed up long enough after drops in a row: the flapping is over. */
    default void stayedUp() {}

    /**
     * The broker refused the sign-in {@link MqttRefusals#GIVE_UP_AFTER} times: it is not tried
     * again until a node on this connection is started.
     */
    default void signInStopped(Throwable refusal) {}

    /** The broker refused this node's subscription; it is asked for again after this wait. */
    default void subscriptionRefused(String filter, String why, long waitMillis) {}

    /** A warning for the node log. */
    default void warned(String line) {}

    /** A subscription refused before is granted. */
    default void subscriptionGranted(String filter) {}

    /**
     * Asked every few seconds while the broker refuses the sign-in, and once it is not tried any
     * more: whether this node's service has another sign-in by now. If so the node closes this link
     * soon, by itself and on another thread, and opens one with that sign-in.
     */
    default boolean signInChanged() {
      return false;
    }

    /** The link's give-up time has passed. */
    default void failed(String why, Throwable cause) {}

    /**
     * This node refused a QoS 1/2 message and is offered it again at the busy back-off; {@code held}
     * messages for it are not yet taken (none of them acknowledged to the broker). Told at every
     * refusal.
     */
    default void waiting(int held) {}

    /**
     * Another node on this connection (subscribed to {@code refusingFilter}) refuses a message, and
     * {@code held} messages for this node wait behind it (head of line). Told at every refusal.
     */
    default void heldBack(String refusingFilter, int held) {}

    /** The message this node waited on ({@link #waiting} or {@link #heldBack}) has been taken. */
    default void flowing() {}

    /**
     * A QoS 1/2 message for this node was acknowledged and dropped: the connection holds as many
     * waiting messages as the server's connections share has room for (a clean session).
     */
    default void overflow(String topic) {}

    /**
     * A QoS 1/2 message was offered to this node, which stopped before taking it, while other
     * nodes keep the connection: acknowledged and dropped, so it does not hold the broker's window
     * .
     */
    default void droppedOnStop(String topic) {}

    /**
     * The connection was lost with {@code count} QoS 1/2 messages for this node read by Paho and
     * not yet handed over; with a clean session the broker does not send them again
     * (rule: counted and alarmed, never silently gone).
     */
    default void lostAtDrop(String topic, int count) {}

    /**
     * A clean session's connection was lost while this many QoS 1/2 messages for this node waited
     * for its flow. They are still handed over; what the broker had not sent yet is gone.
     */
    default void closedWhileHeld(int count) {}

    /** Something worth one info line in the node log (told to one node of the connection). */
    default void note(String line) {}

    /**
     * A message was not read, for want of room on this server: its size, topic and why, in words
     * for the node log; the connection was closed before its body was read, and the message was
     * not acknowledged. Told to every link on the connection.
     */
    default void notRead(String words) {}

    /**
     * A message on a topic this link subscribes to could never fit here and was dropped, {@code
     * words} for the node log: at QoS 0 one that needs more working memory than this server can ever
     * give, at QoS 1 and 2 one larger than the connections memory could ever give (read past, or
     * at QoS 2 on disk; acknowledged). The connection stays.
     */
    default void neverDropped(String words) {}

    /**
     * A QoS 2 message could not be written to disk and is held in memory only: {@code words} for the
     * node log. Told once until {@link #writtenAgain}.
     */
    default void notWritten(String words) {}

    /** QoS 2 messages are written to disk again. */
    default void writtenAgain() {}

    /**
     * {@code count} QoS 2 messages kept on disk from before were given up: {@code words}, how many,
     * the topics and why, for the node log.
     */
    default void keptDropped(int count, String words) {}
  }

  /**
   * The info line of {@link Connection#unsubscribeUnwanted} at most this often per topic: tests
   * shorten it.
   */
  static volatile long noteEveryMillis = 10 * 60_000;

  /**
   * The topic filters each kept session ({@link Settings#keepWhileAway}) has subscribed to in this
   * server run, by key: what a message no node wants any more can be unsubscribed by.
   */
  private static final Map<Key, java.util.Set<String>> SUBSCRIBED =
      new java.util.concurrent.ConcurrentHashMap<>();

  private static final Map<Key, Connection> CONNECTIONS = new HashMap<>();

  /** Opens a link to the connection for these settings, starting it if it is the first. */
  static Link open(Settings settings, long giveUpMillis, Events events) {
    return open(settings, giveUpMillis, events, null);
  }

  /** As {@link #open(Settings, long, Events, Leases)}, with the JVM's default TLS. */
  static Link open(Settings settings, long giveUpMillis, Events events, Leases leases) {
    return open(settings, giveUpMillis, events, leases, null);
  }

  /**
   * The socket factory a node's host gives for these settings ({@code host.tlsSocketFactory}),
   * checking the broker's certificate unless the service says not to; null without TLS.
   */
  static javax.net.ssl.SSLSocketFactory tlsFactory(
      com.modcron.node.NodeHost<?> host, Settings settings) throws com.modcron.node.NodeError {
    if (!settings.tls()) {
      return null;
    }
    return host.tlsSocketFactory(
        settings.skipsTlsChecks()
            ? com.modcron.node.TlsTrust.UNVERIFIED
            : com.modcron.node.TlsTrust.VERIFIED);
  }

  /**
   * As {@link #open(Settings, long, Events)}, the connection taking its place in the server's
   * connections share through {@code leases} (one place per shared connection, not per node), and
   * its TLS sockets made by {@code tls} (see {@link #tlsFactory}; null: Paho's default). The first
   * node's factory serves the connection: the nodes sharing it have the same settings, so the same
   * trust.
   */
  static Link open(
      Settings settings,
      long giveUpMillis,
      Events events,
      Leases leases,
      javax.net.ssl.SSLSocketFactory tls) {
    return open(settings, giveUpMillis, events, leases, tls, null, null);
  }

  /**
   * As above, with the plugin's folder for the whole server ({@link MqttQos2Store#serverFolder}), in
   * which a kept session's QoS 2 messages outlive the client; null: in memory only. {@code
   * dataMark}: the server's mark of that folder ({@link MqttStoreLock}).
   */
  static Link open(
      Settings settings,
      long giveUpMillis,
      Events events,
      Leases leases,
      javax.net.ssl.SSLSocketFactory tls,
      java.nio.file.Path serverFolder,
      String dataMark) {
    synchronized (CONNECTIONS) {
      Connection c =
          CONNECTIONS.computeIfAbsent(
              settings.key(), k -> new Connection(settings, ENDING.get(k), tls, serverFolder, dataMark));
      Link link = new Link(c, giveUpMillis, events, leases);
      c.links.add(link);
      c.start();
      if (c.connected) {
        // Joining a connection that is already up: this node still hears that it is connected.
        safely(() -> events.connected(false));
      }
      return link;
    }
  }

  /**
   * Connections closed and still ending (their client disconnecting), by key: a new connection of
   * the same key waits for its predecessor before it connects, so two clients of one client id
   * never overlap at the broker.
   */
  private static final Map<Key, Connection> ENDING = new java.util.concurrent.ConcurrentHashMap<>();

  /**
   * The connections that may still change QoS 2 messages on disk, closed ones included: a flow can
   * hold on to a message long after its connection has ended, whose file is deleted only then.
   */
  private static final java.util.Set<Connection> USE_STORE =
      java.util.concurrent.ConcurrentHashMap.newKeySet();

  /**
   * How long a stop lets a connect in flight resolve (CONNACK or failure) before forcing the client
   * closed: covers a broker's answer over a slow network; a broker that never answers costs a stop
   * this much once (stops run in parallel).
   */
  static final long CONNECT_RESOLVE_MILLIS = 3_000;

  /** How long a stop waits for its connection to end, and a successor for its predecessor. */
  static final long END_WAIT_MILLIS = 5_000;

  /**
   * How long a stopped client's own thread waits for Paho's threads its close left running to end,
   * once told to (they end within milliseconds; nothing waits when the close ended them).
   */
  static final long PAHO_END_MILLIS = 1_000;

  /** Tests: how long a closing client waits before it disconnects (a slow broker or network). */
  static volatile long slowDisconnectMillis = 0;

  /** MQTT clients that could not be closed after a stop, since start (said in the server log). */
  static final java.util.concurrent.atomic.AtomicInteger UNCLOSED =
      new java.util.concurrent.atomic.AtomicInteger();

  private static final System.Logger LOG = System.getLogger(MqttShared.class.getName());

  /** Connections forced closed while still connecting with a fixed client id (for tests). */
  static final java.util.concurrent.atomic.AtomicInteger PENDING_AT_BROKER =
      new java.util.concurrent.atomic.AtomicInteger();

  /** How many connections are open now (for tests). */
  static int openConnections() {
    synchronized (CONNECTIONS) {
      return CONNECTIONS.size();
    }
  }

  /**
   * The working memory a message's one node builds within: a QoS 0 message for one node builds
   * within what was reserved for its read (and may attach the payload from it without a copy);
   * several nodes share the message, so none does, and QoS 1/2 hold connections room instead.
   */
  static com.modcron.node.MemoryLease workFor(
      MqttReadGate g, Object message, int qos, int targets) {
    return qos == 0 && targets == 1 && g != null ? g.workLease(message) : null;
  }

  /**
   * How long a QoS 0 message waits for working memory other nodes hold, before its body is read:
   * the client's reading thread waits, so at most half the keepalive (pings are still answered
   * in time), and never longer than any node's wait for working memory.
   */
  static java.time.Duration qos0Wait() {
    return qos0Wait(keepAliveSeconds);
  }

  /** The same for a keepalive of these seconds; 0 (no pings): a node's wait for working memory. */
  static java.time.Duration qos0Wait(int keepAlive) {
    if (keepAlive <= 0) {
      return WorkWait.asked;
    }
    java.time.Duration half = java.time.Duration.ofSeconds(keepAlive).dividedBy(2);
    return half.compareTo(WorkWait.asked) < 0 ? half : WorkWait.asked;
  }

  /** A node's hold on a shared connection. */
  static final class Link implements AutoCloseable {
    private final Connection connection;
    final long giveUpMillis;
    final Events events;
    final List<Sub> subs = new CopyOnWriteArrayList<>();
    final Leases leases;
    volatile boolean givenUp;
    private volatile boolean closed;

    /**
     * Set once the link has left its connection, after the connection itself was closed if it was
     * the last: whoever sees it set also sees the connection's {@code closed} (the stop rule).
     */
    private volatile boolean gone;

    private Link(Connection connection, long giveUpMillis, Events events, Leases leases) {
      this.connection = connection;
      this.giveUpMillis = giveUpMillis;
      this.events = events;
      this.leases = leases;
    }

    /** Receives messages whose topic matches the filter. May be called while connecting. */
    void subscribe(String filter, int qos, Consumer<Incoming> consumer) {
      receive(
          filter,
          qos,
          in -> {
            consumer.accept(in);
            return Delivery.TAKEN;
          });
    }

    /**
     * Receives messages whose topic matches the filter, saying for each whether it was taken: a
     * QoS 1/2 message is acknowledged to the broker only once taken or dropped.
     */
    void receive(String filter, int qos, Receiver receiver) {
      Sub sub = new Sub(filter, qos, receiver);
      subs.add(sub);
      connection.subscribeLater(this, sub);
      connection.wakeDeliverer(); // a message on disk may be for it
    }

    /**
     * Hands over the QoS 2 messages for this filter that an earlier session of the node, at another
     * address or with another client id, has left on disk: the node goes on without that session, so
     * no PUBREL will ask for them. Waits while a connection still uses that session.
     *
     * @param folder the session's {@link MqttQos2Store#folderName}
     * @param done runs once nothing is left there for the filter
     */
    void takeOver(String folder, String filter, Runnable done) {
      Connection to = connection;
      if (to.store == null) {
        return;
      }
      Thread.ofVirtual()
          .name("mqtt-take-over")
          .start(
              () -> {
                boolean said = false;
                while (!closed) {
                  try {
                    boolean free;
                    synchronized (CONNECTIONS) { // none may start on that folder meanwhile
                      free = !closed && !uses(folder);
                      if (free) {
                        if (!to.enterStore()) {
                          return; // that connection has ended: the next start takes them over
                        }
                        try {
                          free = to.openStore();
                          if (free) {
                            to.store.takeOver(to.serverFolder, folder, t -> matches(filter, t));
                          }
                        } finally {
                          to.leaveStore();
                        }
                      }
                    }
                    if (free) {
                      to.handOverAside();
                      safely(done);
                      return;
                    }
                  } catch (java.io.IOException | RuntimeException e) {
                    if (!said) {
                      said = true;
                      String words =
                          "QoS 2 messages kept on disk for the client id or broker address used"
                              + " before cannot be taken from there now; tried again: "
                              + Why.of(e);
                      safely(() -> events.note(words));
                    }
                  }
                  try {
                    Thread.sleep(Math.max(1, unitMillis));
                  } catch (InterruptedException e) {
                    return;
                  }
                }
              });
    }

    /** Whether a connection, open or still ending, keeps its messages in this folder. */
    private static boolean uses(String folder) {
      return USE_STORE.stream()
          .anyMatch(c -> c.store.folder().getFileName().toString().equals(folder));
    }

    boolean connected() {
      return connection.connected;
    }

    /** True once the connection's thread has ended (for tests: stop cancels the wait and timer). */
    boolean ended() {
      Thread t = connection.thread;
      return t != null && !t.isAlive();
    }

    /** The client id in use (the generated one if none was set). */
    String clientId() {
      return connection.clientId;
    }

    /**
     * Publishes and waits until the broker has acknowledged it (for QoS 1 and 2), for at most the
     * time limit, which also covers waiting for the connection.
     */
    void publish(String topic, byte[] payload, int qos, boolean retain, long timeoutMillis)
        throws MqttException, java.util.concurrent.TimeoutException, InterruptedException {
      connection.publish(topic, payload, qos, retain, timeoutMillis);
    }

    @Override
    public void close() {
      if (closed) {
        return;
      }
      closed = true;
      boolean last;
      boolean wasConnected = connection.connected;
      synchronized (CONNECTIONS) {
        last = connection.links.stream().allMatch(l -> l == this);
        if (last) {
          CONNECTIONS.remove(connection.settings.key(), connection);
          ENDING.put(connection.settings.key(), connection);
          // before this node is removed: a message that arrived in between would be for no node, and
          // so acknowledged and dropped
          connection.close();
        }
        Runnable between = betweenStopSteps;
        if (between != null) {
          between.run();
        }
        connection.links.remove(this);
        connection.dropSubscriptions(this);
        gone = true;
      }
      connection.wakeDeliverer();
      if (last && wasConnected) {
        // the node's stop returns once its connected client has left the broker, bounded:
        // a stopped instance has let go (the disable rule). A client still connecting is let
        // resolve on the connection's own thread; the stop does not wait for that, the
        // next connection of the same client id does
        connection.awaitEnd(END_WAIT_MILLIS);
      }
    }
  }

  private record Sub(String filter, int qos, Receiver receiver) {}

  /** A message for one node's subscription. */
  private record Target(Link link, Sub sub) {}

  /**
   * A message as it arrived, waiting until every node it is for has taken it ({@code next} is the
   * first target not done), then acknowledged if its connection is still the one it came on.
   */
  private static final class Arrival {
    final Incoming in;
    final int id;
    final int qos;
    final long generation;
    final List<Target> targets;
    volatile int next;

    /**
     * Its acknowledgement is queued, and it is about to leave the line: a PUBREL for its id that
     * comes now is not for it. Under the arrivals' lock.
     */
    boolean acknowledged;

    /**
     * The later connection (generation) whose broker sent it again (dup) while it was still being
     * handed over: it is acknowledged on that one, once taken; -1: none. Set under the arrivals'
     * lock.
     */
    volatile long ackOn = -1;

    /** The message it is on disk, left by an earlier client, or null: it came from this one. */
    MqttQos2Restore.Entry fromDisk;

    /** The connection it is acknowledged on, and handed over for. */
    long ackGeneration() {
      long on = ackOn;
      return on >= 0 ? on : generation;
    }

    /** The bytes it holds, and the lease they were taken from (null: none). */
    long bytes;
    ConnectionLease charged;

    Arrival(Incoming in, int id, int qos, long generation, List<Target> targets) {
      this.in = in;
      this.id = id;
      this.qos = qos;
      this.generation = generation;
      this.targets = targets;
    }

    /** Whether a target from {@code next} on is this link's. */
    boolean pendingFor(Link link) {
      for (int i = next; i < targets.size(); i++) {
        if (targets.get(i).link() == link) {
          return true;
        }
      }
      return false;
    }
  }

  private static final class Connection implements MqttCallback {
    final Settings settings;
    final String clientId;
    final List<Link> links = new CopyOnWriteArrayList<>();
    final Semaphore lost = new Semaphore(0);
    final Semaphore retry = new Semaphore(0);
    final Object stateLock = new Object();
    volatile MqttAsyncClient client;

    volatile boolean connected;
    volatile boolean closed;

    /** The sign-in was refused too often: not tried again until a node starts. */
    volatile boolean refused;

    private final MqttRefusals refusals = new MqttRefusals();

    /** The short cause while the broker refuses the connection, for a publish that waits for it. */
    private volatile String refusedCause;

    private volatile Thread thread;

    /** Its places in the server's connections share while connected (client, filters), or null. */
    private volatile List<ConnectionLease> lease;

    /**
     * Whether this server counts the connections share, decided at the first {@link #takeLease}
     * and kept: null before it. A lease given back then reads as given back, never as uncounted.
     */
    private volatile Boolean shareCounts;

    private volatile long downSince = System.nanoTime();
    private volatile String lostWhy;

    /** Room for each message before its body is read; made with the client. */
    private volatile MqttReadGate gate;

    /** The gate's count of packets not read when the current connect began. */
    private volatile long refusalsBefore;

    /** How long one connect may take, CONNACK and the node's own leftover connect included. */
    static final long CONNECT_WAIT_MILLIS = 15_000;

    /** How often a connect being made is looked at. */
    static final long CONNECT_SLICE_MILLIS = 20;

    /** The words of the message not read last said to the nodes, until a message gets through. */
    private volatile String notReadSaid;

    /** Whether the last connection was closed because a message was not read (not a drop). */
    private volatile boolean lostNotRead;

    /** The connection of the same key that was closed just before this one, still ending. */
    private final Connection predecessor;

    /** Messages not yet taken by every node they are for, in arrival order; the lock for them. */
    private final java.util.ArrayDeque<Arrival> arrivals = new java.util.ArrayDeque<>();

    /**
     * The arrivals by packet id, oldest first (an id can be in line twice, from two connections), so
     * a message sent again is found without a look at each one held: a broker may have 65,535 in
     * flight. Under the arrivals' lock.
     */
    private final Map<Integer, List<Arrival>> byId = new HashMap<>();

    /** Forgets an arrival that has left the line. Under the arrivals' lock. */
    private void forgetId(Arrival a) {
      List<Arrival> same = byId.get(a.id);
      if (same != null && same.remove(a) && same.isEmpty()) {
        byId.remove(a.id);
      }
    }

    /** Counts the connections made: an acknowledgement goes only on the one the message came on. */
    private volatile long generation;

    /** Hands the arrivals to the nodes, in order. */
    private volatile Thread deliverer;

    /**
     * Makes its TLS sockets: from the host of the node that opened the connection; null for Paho's
     * default. The nodes that join later get the same trust: they share this connection only with
     * identical broker settings, the service's 'Don't check the server's certificate' included
     * (part of the key).
     */
    final javax.net.ssl.SSLSocketFactory tls;

    /**
     * The words for the last attempt when the broker's certificate was not trusted, else null: a
     * publish waiting for the connection says them.
     */
    private volatile String untrusted;

    /**
     * The QoS 2 messages on disk; null: the server gives no folder. Without a kept session only
     * messages set aside are in it, which the nodes' settings before had kept.
     */
    private final MqttQos2Store store;

    private final java.nio.file.Path serverFolder;

    private final String dataMark;

    /** What the client keeps, with those messages; null without {@link #store} or a kept session. */
    private final MqttQos2Persistence persistence;

    /** The messages an earlier client left, waiting to be handed over; null as above. */
    private final MqttQos2Restore restore;

    /** Held while this connection may change those messages; null: not (yet) got. */
    private MqttStoreLock storeLock; // guarded by storeUse

    /**
     * The threads that may change them: the connection's own until its end, the deliverer, and one
     * that takes over another session's. At 0 the connection is done with them for good.
     */
    private int storeUsers = 1; // guarded by storeUse

    private final Object storeUse = new Object();

    /** Its nodes are closing it, for another sign-in. */
    private volatile boolean leaving;

    /**
     * Until when the others may still follow (nanoseconds; counts while {@link #left}): nodes of
     * one service see its new sign-in at different looks. Not for ever: a node of another service
     * with the same settings stays.
     */
    private volatile long leftUntil;

    private volatile boolean left;

    /** Whether a connection made after this one must wait for what this one has on disk. */
    private boolean ends() {
      return closed || leaving || left && leftUntil - System.nanoTime() > 0;
    }

    /** Those made before this one that may still change the messages of the same session. */
    private List<Connection> earlier; // the connection's own thread, once started

    /** Counts what {@link #restore} was given, under the arrivals' lock. */
    private long restoreChanges;

    /** When the connection came up (nanoseconds), while {@link #connected}. */
    private volatile long upAt;

    Connection(
        Settings settings,
        Connection predecessor,
        javax.net.ssl.SSLSocketFactory tls,
        java.nio.file.Path serverFolder,
        String dataMark) {
      this.settings = settings;
      this.predecessor = predecessor;
      this.tls = tls;
      this.clientId =
          settings.clientId() == null || settings.clientId().isBlank()
              ? "modcron-" + UUID.randomUUID().toString().substring(0, 12)
              : settings.clientId();
      this.store =
          serverFolder == null
              ? null
              : new MqttQos2Store(
                  serverFolder,
                  settings.address(),
                  hasFixedClientId()
                      ? clientId
                      : MqttQos2Store.withoutClientId(settings.username()));
      this.serverFolder = serverFolder;
      this.dataMark = dataMark;
      boolean keeps = store != null && settings.keepWhileAway() && hasFixedClientId();
      this.persistence = keeps ? new MqttQos2Persistence(store, new DiskEvents()) : null;
      this.restore = store != null ? new MqttQos2Restore(store) : null;
      this.earlier =
          keeps
              ? USE_STORE.stream().filter(c -> c.store.folder().equals(store.folder())).toList()
              : List.of();
      if (store != null) {
        USE_STORE.add(this);
      }
    }

    synchronized void start() {
      if (thread == null) {
        thread = Thread.ofVirtual().name("mqtt-" + clientId).start(this::maintain);
      } else if (refused) {
        refused = false;
        retry.release();
      }
    }

    void close() {
      synchronized (arrivals) {
        // under the arrivals' lock: an acknowledgement is decided before the client is shut down
        // (on the connection's thread, after this), never during it
        closed = true;
      }
      // wake the loop wherever it waits, not only by interrupt: Paho turns an interrupt during a
      // subscribe's wait into an MqttException and clears it, and the loop then waited on lost
      // for ever, its client kept connected
      lost.release();
      retry.release();
      synchronized (arrivals) {
        arrivals.notifyAll(); // the deliverer ends; nothing more is acknowledged
      }
      interruptLoop();
    }

    private void interruptLoop() {
      synchronized (interruptLock) {
        // not once the client is being shut down: the loop may have ended by the releases in
        // close(), and a late interrupt cut short the disconnect's wait there, and the close that
        // followed it left Paho's threads running (see leave)
        Thread t = thread;
        if (t != null && !shuttingDown) {
          t.interrupt();
        }
      }
    }

    /** Guards {@link #shuttingDown} against the stop's interrupt. */
    private final Object interruptLock = new Object();

    /** Set when the connection's thread starts to shut its client down: no interrupt after it. */
    private boolean shuttingDown;

    /** Runs on the connection's own thread when it ends. */
    private void shutdownClient() {
      synchronized (interruptLock) {
        shuttingDown = true;
      }
      MqttAsyncClient c = client;
      if (c == null) {
        return;
      }
      MqttReadGate.unregister(c); // and what it held reserved is given back
      long slow = slowDisconnectMillis;
      if (slow > 0) {
        try {
          Thread.sleep(slow); // tests: a client that takes its time to leave
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      // the stop's interrupt may still be set on this thread: it would end every wait below at once
      boolean interrupted = Thread.interrupted();
      // A connect still in flight cannot be called back: its CONNECT may be on its way, and
      // closing our end does not stop the broker taking it, and with it the client id, from the
      // node's next connection (the new client kicked, its subscription gone). Paho's close()
      // refuses while connecting (CONNECT_IN_PROGRESS), and the connect token is spent by the
      // interrupt: so let the connect resolve, bounded, by asking close() again, leave as from a
      // connected client once it is connected, and only past the bound force it closed (a
      // client left as it was kept its threads and socket for good).
      long end = System.nanoTime() + CONNECT_RESOLVE_MILLIS * 1_000_000;
      // what the client runs, read before each close (close forgets it), ended after the last
      PahoTeardown.Parts parts = PahoTeardown.NONE;
      String notClosed = null;
      boolean connectThreadLeft = false;
      while (true) {
        if (c.isConnected()) {
          leave(c);
        }
        parts = PahoTeardown.of(c);
        try {
          c.close(true);
          break;
        } catch (MqttException e) {
          int why = e.getReasonCode();
          boolean resolving =
              why == MqttException.REASON_CODE_CONNECT_IN_PROGRESS
                  || why == MqttException.REASON_CODE_CLIENT_CONNECTED;
          if (resolving && System.nanoTime() < end) {
            try {
              Thread.sleep(20);
            } catch (InterruptedException ie) {
              interrupted = true;
            }
            continue;
          }
          // past the bound (a broker that never answers), or anything else: force it closed. Not
          // while Paho's connect thread (MQTT Con) is still starting the receiver: its start()
          // waits, without end, for a receiver stopped under it (Paho 1.2.5)
          if (resolving && hasFixedClientId()) {
            // its CONNECT may still reach the broker and take the id from the next connection,
            // which then reconnects (its lost and back-off are said as for any lost connection)
            PENDING_AT_BROKER.incrementAndGet();
            LOG.log(
                System.Logger.Level.WARNING,
                "An earlier connection of client id "
                    + clientId
                    + " to "
                    + settings.address()
                    + " was still connecting after "
                    + CONNECT_RESOLVE_MILLIS / 1000
                    + " s and was closed; it may still be pending at the broker, and if the broker"
                    + " takes it the next connection of that id is taken over and reconnects.");
          }
          connectThreadLeft = !awaitPahoThreadGone("MQTT Con: " + clientId, 1_000);
          try {
            c.disconnectForcibly(0, 0, false);
          } catch (MqttException fe) {
            // closing anyway
          }
          parts = PahoTeardown.of(c);
          try {
            c.close(true);
          } catch (MqttException ce) {
            notClosed = describe(ce);
          }
          break;
        }
      }
      // Paho's close can leave the client's sender, callback and keep-alive threads running (a
      // close while its disconnect is on its way): ended here, bounded, and a client whose
      // threads still run, or that could not be closed, is said and counted, never left silently
      List<String> left = new java.util.ArrayList<>(PahoTeardown.end(parts, PAHO_END_MILLIS));
      if (connectThreadLeft && !awaitPahoThreadGone("MQTT Con: " + clientId, 0)) {
        left.add(0, "Con");
      }
      if (notClosed != null || !left.isEmpty()) {
        int n = UNCLOSED.incrementAndGet();
        LOG.log(
            System.Logger.Level.WARNING,
            "An MQTT client to "
                + settings.address()
                + " (client id "
                + clientId
                + ") "
                + (notClosed != null
                    ? "could not be closed after it was stopped (" + notClosed + ")"
                    : "was closed, but its threads "
                        + String.join(", ", left.stream().map(k -> "MQTT " + k).toList())
                        + " did not end")
                + "; its threads and socket may remain until the server restarts. "
                + n
                + (n == 1 ? " such client" : " such clients")
                + " since start.");
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }

    /**
     * Disconnects a connected client, waiting for it a short while. A disconnect still on its way
     * after that (a broker that has stopped reading) is not left to a close: Paho's close() then
     * only marks it closing, and the disconnect's own shutdown, coming later, skips stopping the
     * client's threads and socket. It is forced through instead, on this thread.
     */
    private static void leave(MqttAsyncClient c) {
      IMqttToken token;
      try {
        token = c.disconnect(500);
      } catch (MqttException e) {
        return; // disconnecting or disconnected already
      }
      try {
        token.waitForCompletion(1000);
      } catch (MqttException e) {
        // timed out, or it failed: whether it is done is what counts
      }
      if (!token.isComplete()) {
        try {
          c.disconnectForcibly(0, 0, false);
        } catch (MqttException e) {
          // closing anyway
        }
      }
    }

    /** Whether the client id is set (not generated per connection): a take-over is possible. */
    private boolean hasFixedClientId() {
      return settings.clientId() != null && !settings.clientId().isBlank();
    }

    /** Waits, at most this long, until no live thread has this name; whether none has. */
    private static boolean awaitPahoThreadGone(String name, long millis) {
      // holds under an interrupt (the stop's): parked, not slept, and the
      // interrupt kept for the caller; polled every 50 ms, the JDK's thread list being the only
      // place to find Paho's connect thread
      long end = System.nanoTime() + millis * 1_000_000;
      boolean interrupted = Thread.interrupted();
      try {
        while (true) {
          boolean alive = false;
          for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (t.isAlive() && name.equals(t.getName())) {
              alive = true;
              break;
            }
          }
          if (!alive) {
            return true;
          }
          if (System.nanoTime() >= end) {
            return false;
          }
          java.util.concurrent.locks.LockSupport.parkNanos(50_000_000L);
          if (Thread.interrupted()) {
            interrupted = true;
          }
        }
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }

    /** The connection loop: connect, wait until lost, wait with back-off, again. */
    private void maintain() {
      try {
        if (predecessor != null && hasFixedClientId()) {
          // one client of this id at a time, and a predecessor's connect in flight
          // resolved (or forced closed) first, so the broker cannot take its CONNECT, and the id,
          // from this connection later. A generated id differs: nothing to take over
          predecessor.awaitEnd(END_WAIT_MILLIS);
        }
        if (!awaitEarlier()) {
          return;
        }
        do {
          setupFailed = false;
          loop();
          if (setupFailed) {
            setupTries++;
          }
        } while (setupFailed && !closed);
      } finally {
        shutdownClient();
        endStore();
        giveBackLease();
        ENDING.remove(settings.key(), this);
      }
    }

    /**
     * Takes this connection's place in the server's connections share before it connects: the
     * client and each topic filter it subscribes to. Null if no node of it gives a way to (an older
     * server): it connects without.
     *
     * @throws ConnectionsFull when the server has no room for it now
     */
    private void takeLease() {
      if (lease != null) {
        return;
      }
      List<ConnectionLease> taken = new java.util.ArrayList<>();
      try {
        boolean client = false;
        java.util.Set<String> filters = new java.util.HashSet<>();
        for (Link l : links) {
          if (l.leases == null) {
            continue;
          }
          if (!client) {
            taken.add(l.leases.client());
            client = true;
          }
          for (Sub s : l.subs) {
            if (filters.add(s.filter())) {
              taken.add(l.leases.filter(s.filter()));
            }
          }
        }
        lease = taken;
        if (shareCounts == null) {
          shareCounts = !taken.isEmpty();
        }
      } catch (UnsupportedOperationException e) {
        // A server without the connections share (before 0.3): nothing to take.
        closeAll(taken);
        if (shareCounts == null) {
          shareCounts = false;
        }
      } catch (RuntimeException e) {
        closeAll(taken); // all or nothing: a refused filter gives back the client's place too
        if (shareCounts == null) {
          shareCounts = true; // it counts: it refused
        }
        throw e;
      }
    }

    private static void closeAll(List<ConnectionLease> leases) {
      for (ConnectionLease l : leases) {
        try {
          l.close();
        } catch (RuntimeException e) {
          // Closing a lease does not fail; nothing to do if it did.
        }
      }
    }

    /** Gives back the place in the share: whenever the client is not connected. */
    private void giveBackLease() {
      List<ConnectionLease> l = lease;
      lease = null;
      if (l != null) {
        closeAll(l);
      }
    }

    /** Waits, at most this long, until this connection's thread has ended (client gone). */
    void awaitEnd(long millis) {
      Thread t = thread;
      if (t == null || t == Thread.currentThread()) {
        return;
      }
      try {
        t.join(millis);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    /** The client could not be made: {@link #loop} is run again. The connection's thread only. */
    private boolean setupFailed;

    private int setupTries;

    private void loop() {
      int attempt = 0;
      int drops = 0;
      int tries = 0;
      java.time.Instant since = null;
      String lastWhy = null;
      String lastCause = null; // the short cause of the last attempt that did not connect
      boolean again = false;
      boolean serverRefused = false; // the last attempt was refused by this server
      boolean mustChange = false; // the last attempt was refused until something is changed
      boolean signInRefused = false; // the last attempt was a refused sign-in
      int storeTries = 0;
      try {
        client = 
            new MqttAsyncClient(
                settings.uri(),
                clientId,
                persistence != null ? persistence : new MemoryPersistence());
        client.setCallback(this);
        // acknowledged once the nodes have taken it; QoS 0 has nothing to acknowledge
        client.setManualAcks(true);
        gate =
            new MqttReadGate(
                () -> {
                  List<ConnectionLease> l = lease;
                  if (l != null && !l.isEmpty()) {
                    return l.get(0);
                  }
                  // given back (the connection ending) is not a server that cannot count
                  return Boolean.TRUE.equals(shareCounts) ? MqttReadGate.GIVEN_BACK : null;
                },
                this::readMemory,
                this::qos0Need,
                MqttShared::qos0Wait);
        gate.onNeverDropped =
            (topic, words) -> {
              for (Link l : links) {
                for (Sub sub : l.subs) {
                  if (topic == null || matches(sub.filter(), topic)) {
                    safely(() -> l.events.neverDropped(words));
                    break;
                  }
                }
              }
            };
        gate.onNeverId =
            (id, qos) -> {
              // what is remembered of an earlier message with that id would be taken for the next
              synchronized (arrivals) {
                takenNotAcked.remove(id);
                ackedAgain.remove(id);
                if (qos == 2) {
                  completed.set(id); // its PUBREL comes, and the drop was said
                }
              }
            };
        MqttAsyncClient made = client;
        gate.beforeNotRead =
            () -> {
              // from here no acknowledgement is queued for this connection (it would be queued
              // as Paho closes it); those queued before are written first
              synchronized (arrivals) {
                ending = generation;
              }
              awaitAcksSent(made);
            };
        if (persistence != null) {
          store.tidy();
          gate.onReleased = this::releasedOnDisk;
          gate.diskFirst = diskFirst;
        }
        gate.countsSmallHeld = settings.keepWhileAway();
        gate.nothingWaitsForFlow =
            () -> {
              synchronized (arrivals) {
                return arrivals.isEmpty();
              }
            };
        gate.ownHeld = this::ownHeldBytes;
        gate.waitsForOwnRoom = this::waitsForOwnRoom;
        MqttReadGate.register(client, gate);
        checkPahoInbound(client);
        enterStore();
        deliverer = Thread.ofVirtual().name("mqtt-deliver-" + clientId).start(this::deliverToEnd);
      } catch (MqttException | IllegalArgumentException e) {
        // settings the client does not take: somebody has to change them
        String why = "Cannot set up the MQTT client: " + Why.of(e);
        long wait = refusalBackoffMillis(setupTries);
        var retryNow =
            new Retry(0, wait, why, setupTries + 1, java.time.Instant.now(), false, CAUSE_OTHER);
        for (Link l : links) {
          safely(() -> l.events.lost(why));
          safely(() -> l.events.retrying(retryNow));
        }
        setupFailed = sleepUntil(System.nanoTime() + wait * 1_000_000, false);
        return;
      }
      while (!closed) {
        try {
          lost.drainPermits();
          String storeWhy = persistence == null ? null : whyStoreNotOpen();
          if (storeWhy != null) {
            // Never without them: the client would answer the PUBREL of a message that is on disk,
            // and the broker would forget it. Not counted for "Give up after": it is this server's.
            long wait = unitMillis;
            if (++storeTries > STORE_QUIET_TRIES) {
              serverRefused = true;
              lastWhy = storeWhy;
              wait = backoffMillis(attempt++);
              var notOpen = new Retry(drops, wait, storeWhy, tries, since, true);
              for (Link l : links) {
                safely(() -> l.events.lost(storeWhy));
                safely(() -> l.events.retrying(notOpen));
              }
            }
            if (!sleepUntil(System.nanoTime() + wait * 1_000_000, false)) {
              return;
            }
            continue;
          }
          if (storeTries > 0) {
            storeTries = 0;
            attempt = 0;
            downSince = System.nanoTime(); // the broker was not asked, as in awaitEarlier
          }
          try {
            takeLease();
          } catch (ConnectionsFull e) {
            // This server, not the broker: never a failure of the node, nor towards "Give up
            // after"; it tries again at the growing wait, with the alarm saying why.
            serverRefused = true;
            lastWhy = "this server refused it: " + Why.of(e);
            String why = lastWhy;
            for (Link l : links) {
              safely(() -> l.events.lost(why));
            }
            if (closed) {
              return;
            }
            long wait = backoffMillis(attempt++);
            var refusedNow = new Retry(drops, wait, why, tries, since, true);
            for (Link l : links) {
              safely(() -> l.events.retrying(refusedNow));
            }
            if (!sleepUntil(System.nanoTime() + wait * 1_000_000, false)) {
              return;
            }
            continue;
          }
          // before the connect: a kept session's messages may come before connectOnce returns
          generation++;
          MqttReadGate g0 = gate;
          refusalsBefore = g0 == null ? 0 : g0.refusals();
          if (persistence != null) {
            persistence.connecting();
          }
          connectOnce();
          Runnable forgetting = beforeSessionForget;
          if (forgetting != null) {
            forgetting.run();
          }
          forgetUnlessSessionPresent();
          storeAfterConnect();
          untrusted = null;
          long upSince = System.nanoTime();
          upAt = upSince;
          synchronized (stateLock) {
            connected = true;
            stateLock.notifyAll();
          }
          tries = 0;
          since = null;
          refusals.clear();
          refusedCause = null;
          // Not attempt = 0 here: a broker may accept and drop at once. Only a connection that
          // stays up a while starts the wait again.
          // A refused subscription is reported to the links that asked; the connection stays.
          resubscribeAll();
          boolean reconnect = again;
          if (noAnswerAt != generation) {
            for (Link l : links) {
              safely(() -> l.events.connected(reconnect));
            }
          }
          again = true;
          long stayLeft = stableMillis - (System.nanoTime() - upSince) / 1_000_000;
          if (lost.tryAcquire(Math.max(0, stayLeft), TimeUnit.MILLISECONDS)) {
            if (!lostNotRead) {
              drops++; // lost before it stayed up long enough
            } // else closed by us for a message not read: not the broker flapping
          } else {
            attempt = 0;
            // The broker counts as reachable again, for "Give up after" too, only now.
            downSince = Long.MAX_VALUE;
            for (Link l : links) {
              l.givenUp = false;
            }
            if (drops > 0 || serverRefused) {
              drops = 0;
              serverRefused = false;
              for (Link l : links) {
                safely(l.events::stayedUp);
              }
            }
            lost.acquire();
          }
          // Lost: connectionLost has set connected to false and told the links.
          lastWhy = lostWhy;
          lastCause = null;
          giveBackLease();
        } catch (MqttException e) {
          giveBackLease();
          if (closed) {
            return;
          }
          MqttRefusals.Kind refusal = refusals.failed(e.getReasonCode());
          if (refusal == MqttRefusals.Kind.ASK_AGAIN) {
            continue;
          }
          mustChange = refusal == MqttRefusals.Kind.MUST_CHANGE;
          signInRefused = refusal == MqttRefusals.Kind.SIGN_IN;
          refusedCause =
              refusal == MqttRefusals.Kind.NONE ? null : shortCause(e, settings.uri());
          if (refusal != MqttRefusals.Kind.NONE) {
            drops = 0; // an answer: the broker does not flap
            serverRefused = false;
          }
          if (refusal == MqttRefusals.Kind.SIGN_IN && refusals.givenUp()) {
            // Not failed: the engine starts a failed trigger again by itself, several times,
            // and each start would sign in again
            refused = true;
            synchronized (stateLock) {
              stateLock.notifyAll(); // publishes waiting for the connection end now
            }
            for (Link l : links) {
              safely(() -> l.events.signInStopped(e));
            }
            try {
              // until a node starts, or a service has another sign-in
              while (!closed
                  && !retry.tryAcquire(SIGN_IN_LOOK_UNITS * unitMillis, TimeUnit.MILLISECONDS)) {
                letGoOfChangedSignIns();
              }
            } catch (InterruptedException ie) {
              return;
            }
            if (closed) {
              return;
            }
            refusals.clear();
            refusedCause = null;
            signInRefused = false;
            attempt = 0;
            tries = 0;
            since = null;
            continue;
          }
          if (notRead()) {
            // a kept session's broker sent the message not read again while connecting: closed by
            // us, said once (notRead), neither a broker that flaps nor one not reached
            if (downSince == Long.MAX_VALUE) {
              downSince = System.nanoTime();
            }
            lastWhy = describe(e);
            lastCause = null;
          } else if (e.getReasonCode() == MqttException.REASON_CODE_CONNECTION_LOST) {
            drops++; // the broker took the connection and dropped it before it was up
            tries = 0;
            since = null;
          } else {
            tries++;
            if (since == null) {
              since = java.time.Instant.now();
            }
          }
          if (!lostNotRead) {
            if (downSince == Long.MAX_VALUE) {
              downSince = System.nanoTime();
            }
            untrusted = untrustedWords(e, settings.uri());
            lastWhy = untrusted != null ? untrusted : describe(e);
            lastCause = shortCause(e, settings.uri());
            String why = lastWhy;
            for (Link l : links) {
              safely(() -> l.events.lost(why));
            }
          }
        } catch (InterruptedException e) {
          return;
        }
        if (closed) {
          return;
        }
        // Refused sign-ins end by themselves, after five. "Give up after" fails the node, and each
        // start by the engine after that would sign in again.
        boolean giveUpCounts = !signInRefused;
        long wait;
        if (signInRefused) {
          wait = signInWaitMillis(refusals.signInWaitSeconds());
        } else {
          wait = mustChange ? refusalBackoffMillis(attempt++) : backoffMillis(attempt++);
        }
        mustChange = false;
        signInRefused = false;
        var retryNow = new Retry(drops, wait, lastWhy, tries, since, false, lastCause);
        for (Link l : links) {
          safely(() -> l.events.retrying(retryNow));
        }
        long until = System.nanoTime() + wait * 1_000_000;
        try {
          while (refusals.signInRefused() && !closed) {
            letGoOfChangedSignIns();
            long look = System.nanoTime() + SIGN_IN_LOOK_UNITS * unitMillis * 1_000_000;
            if (look >= until) {
              break;
            }
            if (!sleepUntil(look, giveUpCounts)) {
              return;
            }
          }
        } catch (InterruptedException e) {
          return;
        }
        if (!sleepUntil(until, giveUpCounts)) {
          return;
        }
        if (refusals.signInRefused()) {
          try {
            letGoOfChangedSignIns(); // the last look before the refused one is tried again
          } catch (InterruptedException e) {
            return;
          }
        }
      }
    }

    /**
     * Lets the nodes go whose service has another sign-in by now, so the refused one is not tried
     * for them again: they open a connection with the new one. The nodes that stay go on with this
     * one.
     */
    private void letGoOfChangedSignIns() throws InterruptedException {
      List<Link> changed = new java.util.ArrayList<>();
      leaving = true; // before the first node opens its new connection
      try {
        for (Link l : links) {
          safely(
              () -> {
                if (l.events.signInChanged()) {
                  changed.add(l);
                }
              });
        }
        while (!closed && links.stream().anyMatch(changed::contains)) {
          Thread.sleep(Math.max(1, Math.min(20, unitMillis)));
        }
        if (!changed.isEmpty()) {
          leftUntil = System.nanoTime() + 2 * SIGN_IN_LOOK_UNITS * unitMillis * 1_000_000;
          left = true;
        }
      } finally {
        leaving = false;
      }
    }

    /** Waits until then, or until closed; false if interrupted. */
    private boolean sleepUntil(long until, boolean giveUpCounts) {
      long slice = Math.max(1, unitMillis);
      while (!closed && System.nanoTime() < until) {
        if (giveUpCounts) {
          checkGiveUp();
        }
        try {
          Thread.sleep(Math.min(slice, Math.max(1, (until - System.nanoTime()) / 1_000_000)));
        } catch (InterruptedException e) {
          return false;
        }
      }
      return true;
    }

    private void connectOnce() throws MqttException {
      MqttConnectOptions o = new MqttConnectOptions();
      // a kept session: the broker keeps the subscriptions and the QoS 1/2 messages while
      // the client is away, and sends again what was not acknowledged
      o.setCleanSession(!settings.keepWhileAway());
      o.setAutomaticReconnect(false);
      o.setMqttVersion(refusals.version());
      o.setConnectionTimeout(10);
      o.setKeepAliveInterval(keepAliveSeconds);
      if (tls != null && settings.tls()) {
        // the host's factory: the authorities the server trusts, or none checked
        o.setSocketFactory(tls);
        if (settings.skipsTlsChecks()) {
          o.setHttpsHostnameVerificationEnabled(false); // Paho checks the name itself
        }
      }
      if (settings.username() != null && !settings.username().isBlank()) {
        o.setUserName(settings.username());
      }
      if (settings.password() != null && !settings.password().isEmpty()) {
        o.setPassword(settings.password().toCharArray());
      }
      long end = System.nanoTime() + CONNECT_WAIT_MILLIS * 1_000_000;
      IMqttToken token;
      // an acknowledgement left from the connection before would stop this connect's sender
      List<Integer> left = dropLeftAcks(client);
      if (!left.isEmpty() && settings.keepWhileAway()) {
        synchronized (arrivals) {
          takenNotAcked.addAll(left); // the broker sends them again: acknowledged then
        }
      }
      connectToken = null;
      while (true) {
        try {
          token = client.connect(o);
          connectToken = token;
          break;
        } catch (MqttException e) {
          int why = e.getReasonCode();
          if (why == MqttException.REASON_CODE_CLIENT_CONNECTED) {
            // a connect this node made before and stopped waiting for got through (Paho's own
            // second try at MQTT 3.1 after a close for a message not read): connected
            return;
          }
          if (why != MqttException.REASON_CODE_CONNECT_IN_PROGRESS) {
            throw e;
          }
          // that connect is still being made: not a broker that cannot be reached. Let it
          // resolve (a message not read ends it too), bounded, then connect again.
          if (!pauseUntil(end)) {
            throw e;
          }
        }
      }
      // Not one wait for the whole bound: the read gate may close the connection, for a message
      // not read, after CONNACK and before Paho completes the connect for us, and then the token
      // never completes. Paho's token keeps a timeout once thrown, so it is asked only at the end.
      int idleLooks = 0;
      // Paho sets a failed connect's exception at once and marks the token complete only later,
      // on its callback thread (after its own second try at MQTT 3.1): a token with an exception
      // is done, as its own waitForCompletion takes it. Looking at isComplete() alone, every plain
      // failure (refused, untrusted certificate, refused sign-in) waited the whole bound.
      while (!token.isComplete() && token.getException() == null) {
        // Ended early only once Paho is no longer connecting: closed before CONNACK, it connects
        // again on its own (at MQTT 3.1) under the same token, and that connect must end with
        // this one, not read on after the node let go of the connection.
        // Paho ends a connect and starts its second try from the same thread, a moment apart:
        // not connecting at two looks in a row
        if (refusedSinceConnect() && !client.isConnected() && !pahoConnecting(client)) {
          if (++idleLooks >= 2) {
            throw new MqttException(MqttException.REASON_CODE_CONNECTION_LOST);
          }
        } else {
          idleLooks = 0;
        }
        if (!pauseUntil(end)) {
          break;
        }
      }
      token.waitForCompletion(1); // the connect's result, or the timeout past the bound
    }

    /** Sleeps a slice of {@link #CONNECT_SLICE_MILLIS}; false once past end. */
    private boolean pauseUntil(long end) throws MqttException {
      long left = (end - System.nanoTime()) / 1_000_000;
      if (left <= 0) {
        return false;
      }
      try {
        Thread.sleep(Math.min(CONNECT_SLICE_MILLIS, left));
      } catch (InterruptedException ie) {
        Thread.currentThread().interrupt();
        throw new MqttException(MqttException.REASON_CODE_CLIENT_EXCEPTION, ie);
      }
      return true;
    }

    /** Whether the read gate refused a message since this connect began (no words said). */
    private boolean refusedSinceConnect() {
      MqttReadGate g = gate;
      return g != null && g.refusals() != refusalsBefore;
    }

    /** Subscribes to every wanted filter once, at the highest QoS asked for. */
    private boolean resubscribeAll() {
      Map<String, Integer> wanted = new HashMap<>();
      for (Link l : links) {
        for (Sub s : l.subs) {
          wanted.merge(s.filter(), s.qos(), Math::max);
        }
      }
      boolean ok = true;
      for (Map.Entry<String, Integer> e : wanted.entrySet()) {
        ok &= subscribeNow(e.getKey(), e.getValue());
      }
      return ok;
    }

    private boolean subscribeNow(String filter, int qos) {
      try {
        if (settings.keepWhileAway()) {
          SUBSCRIBED
              .computeIfAbsent(settings.key(), k -> java.util.concurrent.ConcurrentHashMap.newKeySet())
              .add(filter);
        }
        SubscribeHook hook = beforeSubscribe;
        if (hook != null) {
          hook.before(filter);
        }
        long asked = System.nanoTime();
        MqttReadGate g = gate;
        long ownBefore = g == null ? 0 : g.ownWaitNanos();
        IMqttToken token = client.subscribe(filter, qos);
        // answered once the SUBACK is read or the subscribe failed. Not waitForCompletion with a
        // short timeout: Paho keeps that timeout on the token as its failure, and a token with a
        // failure is not failed again when the connection is lost, so it would never end
        while (!answered(token)) {
          try {
            Thread.sleep(20);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
          }
          long own = g == null ? 0 : g.ownWaitNanos() - ownBefore;
          if (!answered(token)
              && subscribeWaitOver(asked, System.nanoTime(), own, keepAliveSeconds)) {
            noAnswer(filter, (System.nanoTime() - asked) / 1_000_000);
            return false;
          }
        }
        if (token.getException() != null) {
          // no answer was read: the client fails a subscribe only as it loses its connection (for
          // a packet it cannot read, too), and the loop connects and subscribes again. A refusal
          // is an answer, below
          return false;
        }
        int[] granted = token.getGrantedQos();
        if (granted != null && granted.length > 0 && granted[0] == 0x80) {
          throw new MqttException(MqttException.REASON_CODE_NOT_AUTHORIZED);
        }
        if (refusedFilters.remove(filter) != null) {
          tellSubscribers(filter, l -> l.events.subscriptionGranted(filter));
        }
        return true;
      } catch (MqttException e) {
        if (e.getReasonCode() == MqttException.REASON_CODE_CLIENT_NOT_CONNECTED
            || e.getReasonCode() == MqttException.REASON_CODE_CONNECTION_LOST
            || e.getReasonCode() == MqttException.REASON_CODE_CLIENT_DISCONNECTING) {
          // The loop will reconnect and subscribe again. Disconnecting: the connection is being
          // closed under the subscribe (a message not read, which a kept session's broker sends
          // right after the connect), not a refusal by the broker.
          return false;
        }
        subscriptionRefused(filter, describe(e));
        return false;
      }
    }

    /** The filters the broker refuses, each with its latest refusal. */
    private final Map<String, RefusedFilter> refusedFilters =
        new java.util.concurrent.ConcurrentHashMap<>();

    /** A new one at each refusal: a wait begun for an older one then ends without asking. */
    private record RefusedFilter(int times) {
      @Override
      public boolean equals(Object o) {
        return this == o;
      }

      @Override
      public int hashCode() {
        return System.identityHashCode(this);
      }
    }

    /** Asks again later, on this connection: it stays for the other nodes. */
    private void subscriptionRefused(String filter, String why) {
      RefusedFilter now =
          refusedFilters.compute(
              filter, (f, before) -> new RefusedFilter(before == null ? 1 : before.times() + 1));
      long on = generation;
      long wait = refusalBackoffMillis(now.times() - 1);
      tellSubscribers(filter, l -> l.events.subscriptionRefused(filter, why, wait));
      Thread.ofVirtual()
          .name("mqtt-subscribe-" + clientId)
          .start(
              () -> {
                long until = System.nanoTime() + wait * 1_000_000;
                while (System.nanoTime() < until) {
                  // in slices: a closed connection must not be kept for minutes
                  if (closed || generation != on || refusedFilters.get(filter) != now) {
                    return;
                  }
                  try {
                    Thread.sleep(
                        Math.clamp((until - System.nanoTime()) / 1_000_000, 1, unitMillis));
                  } catch (InterruptedException e) {
                    return;
                  }
                }
                int qos = -1;
                for (Link l : links) {
                  for (Sub s : l.subs) {
                    if (s.filter().equals(filter)) {
                      qos = Math.max(qos, s.qos());
                    }
                  }
                }
                if (qos < 0) {
                  refusedFilters.remove(filter, now); // no node wants it any more
                } else if (!closed
                    && connected
                    && generation == on
                    && refusedFilters.get(filter) == now) {
                  subscribeNow(filter, qos);
                }
              });
    }

    private void tellSubscribers(String filter, Consumer<Link> tell) {
      for (Link l : links) {
        if (l.subs.stream().anyMatch(s -> s.filter().equals(filter))) {
          safely(() -> tell.accept(l));
        }
      }
    }

    /** Whether a subscribe has its answer (the SUBACK read) or has failed. */
    private static boolean answered(IMqttToken token) {
      return token.isComplete() || token.getResponse() != null || token.getException() != null;
    }

    /** The generation whose connection was closed for a subscription with no answer. */
    private volatile long noAnswerAt = -1;

    /**
     * The broker did not answer a subscription: not a refusal (the node does not fail), a broker
     * not answering. The connection is closed and made again, as for one lost before it stayed up.
     */
    private void noAnswer(String filter, long waitedMillis) {
      if (noAnswerAt == generation) {
        return;
      }
      noAnswerAt = generation;
      String why =
          "the broker did not answer the subscription to "
              + filter
              + " within "
              + Math.max(1, Math.round(waitedMillis / 1000.0))
              + " seconds";
      MqttAsyncClient c = client;
      try {
        c.disconnectForcibly(0, 0, false);
      } catch (MqttException e) {
        // closing anyway
      }
      lostFor(why);
    }

    void subscribeLater(Link link, Sub sub) {
      if (connected) {
        Thread.ofVirtual().start(() -> subscribeNow(sub.filter(), sub.qos()));
      }
    }

    void dropSubscriptions(Link link) {
      if (!connected || closed) {
        return;
      }
      if (settings.keepWhileAway()) {
        // a node stopped to be disabled or redeployed keeps its subscription at the broker, so the
        // messages meanwhile are kept for it; a stop cannot tell a disable from a removal,
        // so a filter no node wants any more is unsubscribed when a message comes for it
        // (unsubscribeUnwanted), that message acknowledged and dropped
        return;
      }
      for (Sub s : link.subs) {
        boolean stillWanted = false;
        for (Link l : links) {
          for (Sub other : l.subs) {
            stillWanted |= other.filter().equals(s.filter());
          }
        }
        if (!stillWanted) {
          try {
            client.unsubscribe(s.filter());
          } catch (MqttException e) {
            // The connection is on its way out anyway.
          }
        }
      }
    }

    private void checkGiveUp() {
      if (connected || downSince == Long.MAX_VALUE) {
        return;
      }
      long downMillis = (System.nanoTime() - downSince) / 1_000_000;
      for (Link l : links) {
        if (l.giveUpMillis > 0 && downMillis >= l.giveUpMillis && !l.givenUp) {
          l.givenUp = true;
          String why =
              "The broker has not been reachable for " + Sizes.minutes(downMillis / 60_000);
          safely(() -> l.events.failed(why, new java.io.IOException(why)));
        }
      }
    }

    void publish(String topic, byte[] payload, int qos, boolean retain, long timeoutMillis)
        throws MqttException, java.util.concurrent.TimeoutException, InterruptedException {
      long deadline = System.nanoTime() + timeoutMillis * 1_000_000;
      synchronized (stateLock) {
        while (!connected) {
          if (refused) {
            throw new MqttException(MqttException.REASON_CODE_NOT_AUTHORIZED);
          }
          long left = (deadline - System.nanoTime()) / 1_000_000;
          if (left <= 0) {
            String u = untrusted != null ? untrusted : refusedCause;
            throw new java.util.concurrent.TimeoutException(
                "Not connected to the broker" + (u == null ? "" : ": " + u));
          }
          stateLock.wait(left);
        }
      }
      MqttMessage m = new MqttMessage(payload);
      m.setQos(qos);
      m.setRetained(retain);
      IMqttToken token;
      while (true) {
        try {
          token = client.publish(topic, m);
          break;
        } catch (MqttException e) {
          if (e.getReasonCode() != MqttException.REASON_CODE_MAX_INFLIGHT) {
            throw e;
          }
          // Paho holds at most MAX_INFLIGHT_DEFAULT publishes awaiting the broker's acknowledgement and
          // refuses the next at once: this one waits for a place, up to its time limit.
          if (deadline - System.nanoTime() <= 0) {
            throw new java.util.concurrent.TimeoutException(
                "There were already "
                    + MqttConnectOptions.MAX_INFLIGHT_DEFAULT
                    + " publishes on this connection waiting for the broker's acknowledgement, and"
                    + " none was acknowledged in time");
          }
          Thread.sleep(5);
        }
      }
      long left = Math.max(1, (deadline - System.nanoTime()) / 1_000_000);
      token.waitForCompletion(left);
      if (!token.isComplete()) {
        throw new java.util.concurrent.TimeoutException("The broker did not acknowledge in time");
      }
    }

    // ---- MqttCallback (called on Paho's thread)

    /**
     * Whether this connection, or this attempt to connect, ended because the read gate did not read
     * a message: the gate refused one since the connect began. One test for both ends: a kept
     * session's broker sends the message again while the client is still connecting, and then the
     * connect fails (or times out) rather than the connection being lost. Sets {@link
     * #lostNotRead}, and tells the links the words once per episode: said again only after a
     * message got through, or for another message.
     */
    private boolean notRead() {
      MqttReadGate g = gate;
      MqttReadGate.NotRead n =
          g != null && g.refusals() != refusalsBefore ? g.lastRefusal() : null;
      lostNotRead = n != null;
      if (n != null) {
        String words = n.words;
        if (!words.equals(notReadSaid)) {
          notReadSaid = words;
          for (Link l : links) {
            safely(() -> l.events.notRead(words));
          }
        }
      }
      return n != null;
    }

    /** The working memory of the first node on this connection that gives one, or null. */
    private com.modcron.node.NodeMemory readMemory() {
      for (Link l : links) {
        if (l.leases != null && !l.gone) {
          try {
            com.modcron.node.NodeMemory m = l.leases.memory();
            if (m != null) {
              return m;
            }
          } catch (RuntimeException e) {
            // a stale host: the next link's
          }
        }
      }
      return null;
    }

    /**
     * What a QoS 0 message of this length needs: the most any node on this connection needs (they
     * build their messages from it one after the other).
     */
    private long qos0Need(long length) {
      long most = 0;
      for (Link l : links) {
        if (l.leases != null && !l.gone) {
          try {
            most = Math.max(most, l.leases.qos0Need(length));
          } catch (RuntimeException e) {
            // a stale host: the others'
          }
        }
      }
      return most;
    }

    @Override
    public void connectionLost(Throwable cause) {
      if (noAnswerAt == generation) {
        return; // closed by us for a subscription with no answer: said and counted already
      }
      lostFor(cause == null ? "unknown reason" : Why.of(cause));
    }

    /** The connection is lost, for the words {@code why}. */
    private void lostFor(String why) {
      synchronized (stateLock) {
        connected = false;
      }
      MqttReadGate g = gate;
      if (g != null) {
        g.clear(); // what Paho still holds is gone with the connection
      }
      boolean notRead = notRead();
      if (downSince == Long.MAX_VALUE) {
        downSince = System.nanoTime(); // not while it is flapping: the clock runs on
      }
      if (settings.keepWhileAway()) {
        // the broker sends again what was not acknowledged: not handed over twice from here
        synchronized (arrivals) {
          arrivals.removeIf(
              a -> {
                if (a.next == 0 && a != delivering) {
                  release(a);
                  forgetId(a);
                  return true;
                }
                return false;
              });
          arrivals.notifyAll();
        }
      }
      if (!settings.keepWhileAway()) {
        // Paho has stopped its callback thread and clears what it still holds at the next
        // connect; a clean session means the broker never sends those again: say so per node.
        // (A kept session: the broker sends them again, unacknowledged as they are.)
        Map<Link, Integer> waiting = new java.util.LinkedHashMap<>();
        synchronized (arrivals) {
          for (Arrival a : arrivals) {
            for (int i = a.qos > 0 ? a.next : a.targets.size(); i < a.targets.size(); i++) {
              waiting.merge(a.targets.get(i).link(), 1, Integer::sum);
            }
          }
        }
        // before the messages lost here: the alarm then says those
        waiting.forEach((l, n) -> safely(() -> l.events.closedWhileHeld(n)));
        MqttAsyncClient c = client;
        if (c != null) {
          Map<Link, Map<String, Integer>> stranded = new java.util.LinkedHashMap<>();
          var inbound = pahoInbound(c);
          for (var p : inbound == null ? List.<org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish>of() : inbound) {
            for (Link l : links) {
              for (Sub s : l.subs) {
                if (matches(s.filter(), p.getTopicName())) {
                  stranded
                      .computeIfAbsent(l, k -> new java.util.LinkedHashMap<>())
                      .merge(p.getTopicName(), 1, Integer::sum);
                }
              }
            }
          }
          stranded.forEach(
              (l, byTopic) ->
                  byTopic.forEach((t, n) -> safely(() -> l.events.lostAtDrop(t, n))));
        }
      }
      sayUnknownReleased();
      lostWhy = why;
      if (!notRead) { // a message not read: its own words say the connection was closed
        for (Link l : links) {
          safely(() -> l.events.lost(why));
        }
      }
      lost.release();
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
      var seen = onArrived;
      if (seen != null) {
        seen.accept(message);
      }
      try {
        arrived(topic, message);
      } finally {
        // handed to the nodes, held (and counted as held), or dropped: the read's room is given back
        MqttReadGate g = gate;
        if (g != null) {
          g.handedOver(message);
        }
      }
    }

    /** The subscriptions a message on this topic is for. */
    private List<Target> targets(String topic) {
      List<Target> targets = new java.util.ArrayList<>();
      for (Link l : links) {
        for (Sub s : l.subs) {
          if (matches(s.filter(), topic)) {
            targets.add(new Target(l, s));
          }
        }
      }
      return targets;
    }

    private void arrived(String topic, MqttMessage message) {
      List<Target> targets = targets(topic);
      com.modcron.node.MemoryLease work = workFor(gate, message, message.getQos(), targets.size());
      Incoming in =
          new Incoming(
              topic,
              message.getPayload(),
              message.getQos(),
              message.isRetained(),
              message.isDuplicate(),
              work);
      // Paho's callback thread never waits here: it also reads PINGRESPs' turn and completes MQTT
      // Out's tokens, so a wait for the flow would cost the connection.
      if (message.getQos() == 0) {
        notReadSaid = null; // a message got through: the next one not read is a new episode
        // nothing to acknowledge, nothing to hold: handed over at once, out of the line, a refused
        // one dropped with the node's alarm
        for (Target t : targets) {
          safely(() -> t.sub().receiver().receive(in));
        }
        if (targets.isEmpty() && settings.keepWhileAway()) {
          unsubscribeUnwanted(topic);
        }
        return;
      }
      Arrival a = new Arrival(in, message.getId(), message.getQos(), generation, targets);
      MqttReadGate g = gate;
      boolean full;
      MqttReadGate.HeldRoom pre;
      synchronized (arrivals) {
        // the held room taken before the body was read, if it was large: now this arrival's. Under
        // the arrivals' lock, so a message waiting for its connection's own room (ownHeldBytes,
        // after the gate's own count) never sees it in neither place
        pre = g == null ? null : g.heldRoom(message);
        Runnable passing = onHeldRoomPassed;
        if (passing != null) {
          passing.run();
        }
        if (closed) {
          giveBack(pre);
          return; // not acknowledged: the broker has it (sent again with a kept session)
        }
        // the same message sent again on a later connection of the session (MQTT 3.1.1 4.3.2:
        // its id is not used again before its acknowledgement; a QoS 2 one comes again with the
        // PUBREL, from Paho's own store, so only its id says it)
        boolean again =
            settings.keepWhileAway()
                && (a.qos == 2 || message.isDuplicate())
                && sessionPresent();
        Long matchedOn = ackedAgain.get(a.id);
        if (matchedOn != null && matchedOn != a.generation) {
          // acknowledged on an earlier connection: a copy the broker sends again and a new message
          // that reuses the id look the same here. Both are handed over: at least once, never
          // dropped
          ackedAgain.remove(a.id);
          matchedOn = null;
        }
        // sent again on this same connection after we acknowledged it (a broker that resends on a
        // timer, before it read our PUBACK): with a kept session or a clean one, the same message
        boolean againHere = a.qos == 1 && message.isDuplicate() && matchedOn != null;
        if (againHere || again && (matchedOn != null || takenNotAcked.remove(a.id))) {
          // taken already: acknowledged now, not handed over again
          ackedAgain.put(a.id, a.generation);
          giveBack(pre);
          ackAgain(a);
          return;
        }
        if (a.qos == 1 && !message.isDuplicate()) {
          // a new message with that id: the broker had the PUBACK
          takenNotAcked.remove(a.id);
          ackedAgain.remove(a.id);
        }
        for (Arrival h : byId.getOrDefault(a.id, List.of())) {
          if (h.generation == a.generation || h.ackOn == a.generation) {
            // the broker sent it again while we hold it unacknowledged (some brokers resend on a
            // timer, Moquette among them): the held one is acknowledged when taken
            giveBack(pre);
            return;
          }
          if (again) {
            // still being handed over from the connection before: acknowledged on this one once
            // taken (not if it ends not taken: then the broker sends it again)
            h.ackOn = a.generation;
            giveBack(pre);
            return;
          }
        }
        full = !hold(a, pre);
        if (!full) {
          arrivals.add(a);
          byId.computeIfAbsent(a.id, k -> new java.util.ArrayList<>(1)).add(a);
          arrivals.notifyAll();
        }
      }
      if (full) {
        // acknowledged out of the line's order (brokers match acknowledgements by packet id) and
        // dropped, said on each node it was for
        acknowledge(a, false);
        for (Target t : targets) {
          safely(() -> t.link().events.overflow(topic));
        }
      }
    }

    private static void giveBack(MqttReadGate.HeldRoom pre) {
      if (pre != null) {
        try {
          pre.lease().give(pre.bytes());
        } catch (RuntimeException e) {
          // a closed lease has given everything back already
        }
      }
    }

    /**
     * Holds the arrival in the server's connections share, the only bound there is: the broker's own
     * in-flight window says how many messages come. {@code pre}: the room taken for it before it was
     * read (null: none). False if the share has no room, only with a clean session. A kept one's
     * messages had their room before they were read; one that has none now (a QoS 2 message released
     * on a later connection than it came on, its room given back with that one, or read without room
     * while others waited for their PUBREL) is in memory already
     * and is held uncounted, for acknowledging it would lose it.
     */
    private boolean hold(Arrival a, MqttReadGate.HeldRoom pre) {
      if (pre != null) {
        a.bytes = pre.bytes();
        a.charged = pre.lease();
        return true;
      }
      long bytes = frameBytes(a.in);
      List<ConnectionLease> l = lease;
      ConnectionLease share = l == null || l.isEmpty() ? null : l.get(0);
      if (share != null) {
        try {
          if (!share.take(bytes)) {
            if (!settings.keepWhileAway()) {
              return false;
            }
            share = null;
          }
        } catch (RuntimeException e) {
          share = null; // a lease that cannot count bytes: held uncounted
        }
      }
      a.bytes = bytes;
      a.charged = share;
      return true;
    }

    /** What this connection's held arrivals hold in the share now (their room until taken). */
    private long ownHeldBytes() {
      long n = 0;
      synchronized (arrivals) {
        for (Arrival a : arrivals) {
          if (a.charged != null) {
            n += a.bytes;
          }
        }
      }
      return n;
    }

    /** The generation the 'waits for its own room' line was last written for. */
    private volatile long ownRoomSaid = -1;

    /** One info line per connection: a message waits for the room its connection's own hold. */
    private void waitsForOwnRoom(long bytes, long waitMillis) {
      if (ownRoomSaid == generation) {
        return;
      }
      ownRoomSaid = generation;
      long seconds = Math.max(1, Math.round(waitMillis / 1000.0));
      String line =
          "A message of "
              + Sizes.words(bytes)
              + " waits up to "
              + seconds
              + (seconds == 1 ? " second" : " seconds")
              + " for room in this server's connections memory: the messages before it on this"
              + " broker connection hold that room until the flow takes them.";
      for (Link l : links) {
        if (!l.closed) {
          safely(() -> l.events.note(line));
          break;
        }
      }
    }

    /** Gives back what a held arrival took from the share. Under the arrivals' lock. */
    private static void release(Arrival a) {
      ConnectionLease c = a.charged;
      a.charged = null;
      if (c != null) {
        try {
          c.give(a.bytes);
        } catch (RuntimeException e) {
          // a closed lease has given everything back already
        }
      }
      a.bytes = 0;
    }

    /** Wakes the deliverer, waiting out a back-off for a node that has just left. */
    void wakeDeliverer() {
      synchronized (arrivals) {
        arrivals.notifyAll();
      }
    }

    /** The arrival being handed over now (kept when a lost connection drops the others). */
    private volatile Arrival delivering;

    private void deliverToEnd() {
      try {
        deliverAll();
      } finally {
        leaveStore();
      }
    }

    /** The deliverer's loop: each arrival in turn, to every node it is for, then acknowledged. */
    private void deliverAll() {
      while (true) {
        long changes;
        synchronized (arrivals) {
          changes = restoreChanges;
        }
        Arrival fromDisk = nextFromDisk();
        String pauseOver = diskFirst.looked(fromDisk != null);
        if (pauseOver != null) {
          note(pauseOver);
        }
        Arrival a;
        synchronized (arrivals) {
          while (fromDisk == null && arrivals.isEmpty() && !closed && restoreChanges == changes) {
            try {
              if (restore == null || restore.isEmpty()) {
                arrivals.wait();
              } else {
                // nothing says when the server's share has room again, or the time to give up what
                // no node wants has come
                arrivals.wait(Math.max(1, unitMillis));
                break;
              }
            } catch (InterruptedException e) {
              return;
            }
          }
          if (fromDisk != null) {
            arrivals.addFirst(fromDisk);
            byId.computeIfAbsent(fromDisk.id, k -> new java.util.ArrayList<>(1)).add(0, fromDisk);
            restore.remove(fromDisk.fromDisk);
          }
          if (closed) {
            for (Arrival left : arrivals) {
              release(left);
            }
            return;
          }
          a = arrivals.peek();
          if (a == null) {
            continue;
          }
          delivering = a;
        }
        boolean done = deliver(a);
        if (done) {
          // a message got through: the next one not read is a new episode (one the server can
          // never take, read and refused at every connection, is not)
          notReadSaid = null;
          acknowledge(a, true); // while still held: a resend of it meanwhile is recognised, not queued
          Runnable hook = afterAck;
          if (hook != null) {
            hook.run();
          }
        }
        synchronized (arrivals) {
          delivering = null;
          arrivals.remove(a);
          forgetId(a);
          release(a);
          diskFirst.gone++;
          arrivals.notifyAll();
        }
        if (done && a.targets.isEmpty() && settings.keepWhileAway()) {
          unsubscribeUnwanted(a.in.topic());
        }
      }
    }

    /**
     * Hands one arrival to each node it is for, offering it again to a node that refuses it.
     * True if every node took or dropped it, or stopped before taking it while others keep the
     * connection (dropped); false if it must stay unacknowledged (the connection closed, or,
     * with a kept session, the connection was lost: the broker sends it again).
     */
    private boolean deliver(Arrival a) {
      for (int i = 0; i < a.targets.size(); i++) {
        a.next = i;
        Target t = a.targets.get(i);
        int attempt = 0;
        java.util.Set<Link> told = new java.util.LinkedHashSet<>();
        while (true) {
          if (closed || stale(a)) {
            tellFlowing(told);
            return false;
          }
          if (t.link().gone) {
            if (closed) {
              tellFlowing(told);
              return false; // it was the last: the connection's end decides, as above
            }
            // its node stopped and the others keep the connection: not acknowledging would hold
            // a slot of the broker's window until the next reconnect, and a clean session never
            // sends it again; acknowledged and dropped, said in its node log
            safely(() -> t.link().events.droppedOnStop(a.in.topic()));
            break;
          }
          Delivery d;
          try {
            d = t.sub().receiver().receive(a.in);
          } catch (RuntimeException e) {
            d = Delivery.DROPPED; // a node's own handler failed; it must not stop the others
          }
          if (d != Delivery.REFUSED || a.qos == 0) {
            break; // a QoS 0 message is never offered again: nothing holds it at the broker
          }
          told.add(t.link());
          safely(() -> t.link().events.waiting(heldFor(t.link())));
          for (Link other : links) {
            if (other != t.link()) {
              int held = heldFor(other);
              if (held > 0) {
                told.add(other);
                safely(() -> other.events.heldBack(t.sub().filter(), held));
              }
            }
          }
          long until = System.nanoTime() + refusedBackoffMillis(attempt++) * 1_000_000;
          synchronized (arrivals) {
            long left;
            while (!closed && !t.link().gone && (left = until - System.nanoTime()) > 0) {
              try {
                arrivals.wait(Math.max(1, left / 1_000_000));
              } catch (InterruptedException e) {
                return false;
              }
            }
          }
        }
        tellFlowing(told);
      }
      a.next = a.targets.size();
      return true;
    }

    /** With a kept session, an arrival from a lost connection: the broker sends it again. */
    private boolean stale(Arrival a) {
      if (a.fromDisk != null && a.fromDisk.aside()) {
        return false; // of a session that is gone: no broker sends it again
      }
      return settings.keepWhileAway() && a.ackGeneration() != generation;
    }

    /**
     * Packet ids of messages every node took whose acknowledgement could not go (the connection
     * was ending or lost), with a kept session: the broker sends them again on the next connection
     * of the session (MQTT 3.1.1 4.3.2: an id is not used again before its acknowledgement), and
     * that one is acknowledged, not handed over again. Forgotten with a session the broker no
     * longer has. Under the arrivals' lock.
     */
    private final java.util.Set<Integer> takenNotAcked = new java.util.HashSet<>();

    /**
     * Packet ids of QoS 1 messages acknowledged on this connection (generation): taken and
     * acknowledged, or matched in {@link #takenNotAcked} and acknowledged again. The broker may send
     * that message once more on the same connection before our PUBACK reaches it (some resend on a
     * timer, Moquette among them), and that one is acknowledged too, not handed over. Only for the
     * connection it was acknowledged on: on the next one our PUBACK may have reached the broker and
     * the id be used for a new message, which cannot be told from the old one, so it is handed over
     * (a duplicate rather than a loss). Under the arrivals' lock.
     */
    private final Map<Integer, Long> ackedAgain = new HashMap<>();

    /** The generation whose close for a message not read has begun: no acknowledgement for it from then; under the arrivals' lock. */
    private long ending = -1;

    /** The connect token of the current connection (its CONNACK's session present), or null. */
    private volatile IMqttToken connectToken;

    /** Whether the broker said the session was present at this connection: false if not known. */
    private boolean sessionPresent() {
      IMqttToken t = connectToken;
      try {
        // Paho sets it from the CONNACK on its reading thread, before it reads what follows
        return t != null && t.getSessionPresent();
      } catch (RuntimeException e) {
        return false;
      }
    }

    /** After a connect: a session the broker no longer has forgets what was taken on it. */
    private void forgetUnlessSessionPresent() {
      if (!sessionPresent()) {
        synchronized (arrivals) {
          takenNotAcked.clear();
          completed.clear();
          setAsideIds.clear();
          // not what was acknowledged on this connection already: a broker may send right after
          // the CONNACK, before the connect returns here, and send a message again before our PUBACK
          ackedAgain.values().removeIf(on -> on != generation);
        }
      }
    }

    private static void tellFlowing(java.util.Set<Link> told) {
      for (Link l : told) {
        if (!l.closed) {
          safely(l.events::flowing);
        }
      }
      told.clear();
    }

    /** How many arrivals still wait to be handed to this link. */
    private int heldFor(Link link) {
      synchronized (arrivals) {
        int n = 0;
        for (Arrival a : arrivals) {
          if (a.pendingFor(link)) {
            n++;
          }
        }
        return n;
      }
    }

    /**
     * A kept session got a message no node wants (its node was removed or its topic changed by a
     * deploy; a stop cannot tell that from a disable): acknowledged already, so it never blocks
     * the line; now the filters that brought it are unsubscribed, with one info line. The
     * filters are the ones this server run subscribed to that match the topic and no node wants;
     * if none is known (subscribed in an earlier run), the topic itself.
     */
    private void unsubscribeUnwanted(String topic) {
      if (closed) {
        return;
      }
      java.util.Set<String> known = SUBSCRIBED.getOrDefault(settings.key(), java.util.Set.of());
      List<String> unwanted = new java.util.ArrayList<>();
      for (String f : known) {
        if (matches(f, topic) && !wanted(f)) {
          unwanted.add(f);
        }
      }
      boolean guessed = false;
      if (unwanted.isEmpty() && !wanted(topic)) {
        // from an earlier run: its filter is unknown, and if it was a wildcard (a/#) unsubscribing
        // the topic does not end it; such messages keep coming, each acknowledged and dropped
        unwanted.add(topic);
        guessed = true;
      }
      if (unwanted.isEmpty()) {
        return; // a node wants it again (it subscribed meanwhile)
      }
      for (String f : unwanted) {
        known.remove(f);
        try {
          client.unsubscribe(f); // not waited for: the deliverer goes on with the line
        } catch (MqttException | RuntimeException e) {
          // the connection is going; the next message for it tries again
        }
      }
      // one line per filter (or topic) per noteEveryMillis, with a count: a busy stale topic must
      // not flood the node log
      String what = String.join(", ", unwanted);
      int unsaid;
      synchronized (notes) {
        long now = System.nanoTime();
        long[] n = notes.computeIfAbsent(what, k -> new long[] {Long.MIN_VALUE, 0});
        if (n[0] != Long.MIN_VALUE && now - n[0] < noteEveryMillis * 1_000_000) {
          n[1]++;
          return;
        }
        unsaid = (int) n[1];
        n[0] = now;
        n[1] = 0;
      }
      String line =
          "A message on "
              + topic
              + " came for no node and was acknowledged and dropped; unsubscribed "
              + what
              + " for client id "
              + clientId
              + " (kept from a node that was removed, changed or is disabled)"
              + (unsaid == 0 ? "" : "; " + unsaid + " more such since the last line")
              + (guessed
                  ? ". If an earlier filter of this session was a wildcard, its messages keep"
                      + " coming: clear the session at the broker."
                  : ".");
      for (Link l : links) {
        if (!l.closed) {
          safely(() -> l.events.note(line));
          break;
        }
      }
    }

    /** Per filter (or topic) unsubscribed: when its line was written, and how many since. */
    private final Map<String, long[]> notes = new HashMap<>();

    /** Whether a node on this connection is subscribed to exactly this filter. */
    private boolean wanted(String filter) {
      for (Link l : links) {
        for (Sub s : l.subs) {
          if (s.filter().equals(filter)) {
            return true;
          }
        }
      }
      return false;
    }

    /**
     * Acknowledges, on this connection, a message the broker sent again that every node took
     * already on the connection before; if it cannot go now, it is remembered again. Under the
     * arrivals' lock.
     */
    private void ackAgain(Arrival a) {
      MqttAsyncClient c = client;
      if (closed || c == null || ending == generation || !c.isConnected()) {
        takenNotAcked.add(a.id);
        return;
      }
      try {
        c.messageArrivedComplete(a.id, a.qos);
        if (a.qos == 2) {
          completed.set(a.id);
        }
      } catch (MqttException | RuntimeException e) {
        takenNotAcked.add(a.id);
      }
    }

    /**
     * Tells the broker the message is taken (or dropped, {@code taken} false): only on the
     * connection it came on (or was sent again on, {@link Arrival#ackOn}), while connected and
     * not closing for a message not read.
     */
    private void acknowledge(Arrival a, boolean taken) {
      if (a.qos == 0) {
        return;
      }
      if (a.fromDisk != null && a.fromDisk.aside()) {
        store.delete(a.fromDisk.name); // no broker waits for its acknowledgement
        return;
      }
      Runnable hook = beforeAck;
      if (hook != null) {
        hook.run();
      }
      synchronized (arrivals) {
        MqttAsyncClient c = client;
        long on = a.ackGeneration();
        if (closed || c == null || on != generation || ending == on || !c.isConnected()) {
          // the broker sends it again with the session, or it is gone with a clean one. Not
          // while the client is not connected (its connection lost, the next not yet made) or
          // closing for a message not read: Paho 1.2.5 queues the PUBACK anyway, and a queued
          // flow that is not a CONNECT makes the next connect's sender stop at once, so that
          // CONNECT is never written. One taken is not handed over again when it comes again.
          if (taken && settings.keepWhileAway()) {
            takenNotAcked(a);
          }
          return;
        }
        Runnable between = betweenAckCheckAndQueue;
        if (between != null) {
          between.run();
        }
        try {
          c.messageArrivedComplete(a.id, a.qos); // queues the PUBACK/PUBCOMP; does not wait
        } catch (MqttException | RuntimeException e) {
          // the connection is going: the broker has it unacknowledged, as above
          if (taken && settings.keepWhileAway()) {
            takenNotAcked(a);
          }
          return;
        }
        if (taken && a.qos == 1) {
          // a copy the broker sends again on this connection before it reads the PUBACK is this one
          ackedAgain.put(a.id, generation);
        }
        // the broker may send the next message before the deliverer takes this one out of line:
        // its room is given back now, or that message could find none and be dropped or not read
        // although nothing waits
        a.acknowledged = true;
        if (a.qos == 2) {
          completed.set(a.id);
        }
        release(a);
      }
    }

    /** Remembers a message taken but not acknowledged. Under the arrivals' lock. */
    private void takenNotAcked(Arrival a) {
      takenNotAcked.add(a.id);
      if (a.qos == 2 && store != null) {
        // not after a restart either: the PUBREL that comes then finds nothing and is answered
        store.delete(MqttQos2Store.name(a.id));
      }
    }

    // ---- QoS 2 messages on disk (MqttQos2Store)

    /**
     * The broker released a QoS 2 message (on the client's reading thread): true if it is one an
     * earlier client left on disk, which is then handed over by the deliverer and acknowledged once
     * taken; false if the client has it, or nobody does, and the client answers.
     */
    private boolean releasedOnDisk(int id) {
      if (persistence.inClient(id)) {
        return false;
      }
      synchronized (arrivals) {
        if (takenNotAcked.remove(id)) {
          completed.set(id);
          return false; // taken before, its file gone
        }
        for (Arrival h : arrivals) {
          if (h.fromDisk != null && !h.fromDisk.aside() && h.id == id && !h.acknowledged) {
            if (h.generation != generation) {
              h.ackOn = generation; // being handed over since the connection before
            }
            return true;
          }
        }
        if (!store.has(id)) {
          if (setAsideIds.get(id) && !completed.get(id)) {
            completed.set(id);
            releasedAside++;
            sayReleasedSoon();
          } else if (!completed.get(id)) {
            unknownReleased++;
            sayReleasedSoon();
          }
          return false;
        }
        restore.released(id, generation);
        restoreChanges++;
        arrivals.notifyAll();
        return true;
      }
    }

    /**
     * The packet ids of the QoS 2 messages this connection has finished: a PUBREL for one comes
     * again when our PUBCOMP was lost, and that message is no unknown one. Under the arrivals' lock.
     */
    private final java.util.BitSet completed = new java.util.BitSet();

    /** The PUBRELs for messages nobody here has, not said yet. Under the arrivals' lock. */
    private int unknownReleased;

    /**
     * The packet ids the messages set aside had: the broker may still finish sending those, or
     * others an older version took under the same ids. Which, nobody can tell. Under the arrivals'
     * lock.
     */
    private final java.util.BitSet setAsideIds = new java.util.BitSet();

    /** The PUBRELs for those, not said yet. Under the arrivals' lock. */
    private int releasedAside;

    /** The connection a line about them was last begun for. Under the arrivals' lock. */
    private long unknownSaidFor = -1;

    /** They come together, right after a connect: said in one line a little later. */
    private void sayReleasedSoon() {
      if (unknownSaidFor == generation) {
        return; // said with the others, or as the connection ends
      }
      unknownSaidFor = generation;
      Thread.ofVirtual()
          .name("mqtt-released-" + clientId)
          .start(
              () -> {
                try {
                  Thread.sleep(UNKNOWN_RELEASED_UNITS * unitMillis);
                } catch (InterruptedException e) {
                  return;
                }
                sayUnknownReleased();
              });
    }

    private void sayUnknownReleased() {
      int n;
      int aside;
      synchronized (arrivals) {
        n = unknownReleased;
        unknownReleased = 0;
        aside = releasedAside;
        releasedAside = 0;
      }
      if (aside > 0) {
        String line =
            "Check your flow: the broker finished sending "
                + (aside == 1
                    ? "1 QoS 2 message that has the number of a message set aside. The node cannot tell"
                        + " if an older version took it; the broker does not send it again."
                    : Sizes.count(aside)
                        + " QoS 2 messages that have the numbers of messages set aside. The node cannot"
                        + " tell if an older version took them; the broker does not send them again.");
        tellOne(l -> l.events.warned(line));
      }
      if (n > 0) {
        String line =
            "Check whether your flow got every QoS 2 message: the broker finished sending "
                + Sizes.count(n)
                + " that this node no longer has. The node cannot tell whether the flow took "
                + (n == 1
                    ? "it; the broker does not send it again."
                    : "them; the broker does not send them again.");
        tellOne(l -> l.events.warned(line));
      }
    }

    /** After a connect: what the broker's answer means for the messages on disk. */
    private void storeAfterConnect() {
      if (store == null) {
        return;
      }
      if (!settings.keepWhileAway()) {
        if (!store.isEmpty()) {
          handOverEndedSession(); // one with nothing there needs no lock: it writes no message
        }
        return;
      }
      IMqttToken t = connectToken;
      if (t != null
          && t.getResponse() instanceof org.eclipse.paho.client.mqttv3.internal.wire.MqttConnack
          && !t.getSessionPresent()) {
        persistence.sessionGone();
      }
      handOverAside();
    }

    private final java.util.concurrent.atomic.AtomicBoolean handsOverSession =
        new java.util.concurrent.atomic.AtomicBoolean();

    /**
     * Hands over what the kept session of this client id left on disk: this clean one has ended it at
     * the broker, which sends none of it again. Not before the connections of that session are done
     * with it: a message their flow still has would be handed over twice. And nothing while an older
     * version of the plugin uses it. This connection does not wait for that, a clean session needs
     * nothing of what is on disk.
     */
    private void handOverEndedSession() {
      if (!handsOverSession.compareAndSet(false, true)) {
        return; // since an earlier connect
      }
      if (!enterStore()) {
        return;
      }
      Thread.ofVirtual()
          .name("mqtt-session-" + clientId)
          .start(
              () -> {
                try {
                  setEndedSessionAside();
                } catch (InterruptedException e) {
                  // the next start looks again
                } finally {
                  handsOverSession.set(false);
                  leaveStore();
                }
              });
    }

    private void setEndedSessionAside() throws InterruptedException {
      boolean said = false;
      boolean asideBefore = false; // what was aside already is handed over: it waits for nobody
      while (!closed) {
        try {
          boolean open;
          boolean free;
          synchronized (CONNECTIONS) { // none may start on that folder meanwhile
            open = !closed && openStore();
            free = open && !keptSessionInUse();
            if (free) {
              store.setSessionAside();
            }
          }
          if (free || open && !asideBefore) {
            asideBefore = true; // once: one the flow has just now would be listed again
            handOverAside();
          }
          if (free) {
            return;
          }
        } catch (java.io.IOException | RuntimeException e) {
          if (!said) {
            said = true;
            note(
                "QoS 2 messages kept on disk from an earlier session cannot be handed over now; the"
                    + " node tries again every second ("
                    + Why.of(e)
                    + ").");
          }
        }
        Thread.sleep(Math.max(1, unitMillis));
      }
    }

    /** Whether another connection, ended ones included, may still use the kept session on disk. */
    private boolean keptSessionInUse() {
      return USE_STORE.stream()
          .anyMatch(
              c -> c != this && c.persistence != null && c.store.folder().equals(store.folder()));
    }

    /** Hands over the messages set aside that do not wait for it yet. */
    private void handOverAside() {
      int n = restore.addAside();
      if (n > 0) {
        note(
            qos2Messages(n)
                + " kept on disk from an earlier session: handed over now. Any the flow took before"
                + " may arrive twice.");
        synchronized (arrivals) {
          restoreChanges++;
          arrivals.notifyAll();
        }
      }
    }

    /** The connection it was last said for that a message on disk waits for room or is unreadable. */
    private long diskWaitSaid = -1;

    /** The size of a message on disk that found no room at the last look (the deliverer's), or 0. */
    private long diskNeeds;

    /**
     * Holds back the reading of new QoS 1/2 messages while one on disk waits for room and messages
     * in line hold some: the flow gives that back. Never for room that messages waiting for their
     * PUBREL hold: the pause would stop those PUBRELs. All of it under the arrivals' lock.
     */
    private final class DiskBeforeNew implements MqttReadGate.DiskFirst {
      private volatile boolean waits;

      /** How many arrivals have left the line. */
      long gone;

      /** How often the line was empty and there was still no room: others hold it. */
      private int inVain;

      private boolean resting;

      /** When the reading may be held back again, while {@link #resting}. */
      private long restsUntil;

      /** How long the reading was held back for the message that waits now. */
      private long pausedNanos;

      /** When the pause going on now began, while {@link #pausing}. */
      private long pauseBegan;

      private boolean pausing;

      /** The connection a pause was last said for. */
      private long said = -1;

      @Override
      public boolean waits() {
        return waits;
      }

      @Override
      public void await(long end) throws InterruptedException {
        String over = null;
        synchronized (arrivals) {
          long goneBefore = gone;
          pausing = true;
          pauseBegan = System.nanoTime();
          try {
            long left;
            while (waits && !closed && (left = end - System.nanoTime()) > 0) {
              arrivals.wait(Math.max(1, left / 1_000_000));
            }
          } finally {
            endPause();
          }
          if (waits && !closed && gone == goneBefore) {
            rest(); // the flow takes nothing: the next message would wait as long for nothing
            over = over(false);
          }
        }
        if (over != null) {
          note(over);
        }
      }

      /** Counts the pause going on, once: the deliverer may have counted it before it ends. */
      private void endPause() {
        if (pausing) {
          pausedNanos += System.nanoTime() - pauseBegan;
          pausing = false;
        }
      }

      private void rest() {
        waits = false;
        inVain = 0;
        resting = true;
        restsUntil = System.nanoTime() + diskFirstRestMillis * 1_000_000;
      }

      /**
       * The deliverer has looked at the disk. {@code found}: a message had room. Gives what to say
       * of a pause that is over, or null.
       */
      String looked(boolean found) {
        synchronized (arrivals) {
          boolean before = waits;
          if (resting && System.nanoTime() - restsUntil >= 0) {
            resting = false;
          }
          if (found || diskNeeds == 0) {
            waits = false;
            inVain = 0;
          } else if (resting) {
            waits = false;
          } else if (ownHeldBytes() > 0) {
            waits = true;
          } else {
            waits = false;
            if (before && ++inVain >= DISK_FIRST_TRIES) {
              rest();
            }
          }
          if (before && !waits) {
            arrivals.notifyAll();
          }
          return found || resting ? over(found) : null;
        }
      }

      /** What to say of the pauses for one message, once per connection; null: nothing. */
      private String over(boolean found) {
        endPause();
        long paused = pausedNanos;
        pausedNanos = 0;
        if (paused == 0 || said == generation) {
          return null;
        }
        said = generation;
        return "New QoS 1 and 2 messages were not read for "
            + Math.max(1, paused / 1_000_000)
            + " milliseconds, so that a QoS 2 message kept on disk could get room in this server's"
            + " connections memory. "
            + (found
                ? "It has the room now."
                : "It did not get the room and stays on disk; new messages are read again.");
      }
    }

    private final DiskBeforeNew diskFirst = new DiskBeforeNew();

    /** The next message on disk to hand over, read, with its room taken; null: none now. */
    private Arrival nextFromDisk() {
      diskNeeds = 0;
      if (restore == null || restore.isEmpty() || closed) {
        return null;
      }
      long on = generation;
      List<ConnectionLease> l = lease;
      MqttAsyncClient c = client;
      boolean counts = !Boolean.FALSE.equals(shareCounts); // false: a server without the share
      if (l == null && counts || c == null || !c.isConnected()) {
        return null; // no place in the share now, or nothing to acknowledge on
      }
      boolean upLong =
          connected && System.nanoTime() - upAt >= stableMillis * 1_000_000;
      MqttQos2Restore.Found f =
          restore.next(
              on,
              topic -> !targets(topic).isEmpty(),
              upLong,
              roomFor(l));
      for (MqttQos2Restore.Entry e : f.never()) {
        dropNever(e, on, roomFor(l).capacity());
      }
      giveUp(
          f.unwanted(),
          on,
          "no node on this broker connection wants "
              + (f.unwanted().size() == 1 ? "its topic" : "their topics"));
      giveUp(
          f.broken(),
          on,
          (f.broken().size() == 1 ? "its file was " : "their files were ")
              + f.why()
              + " and cannot be read");
      diskNeeds = f.noRoom();
      if ((f.noRoom() > 0 || f.unreadable() != null) && diskWaitSaid != on) {
        diskWaitSaid = on;
        note(
            f.noRoom() > 0
                ? "A QoS 2 message kept on disk ("
                    + Sizes.words(f.noRoom())
                    + ") waits there until this server's connections memory has room for it (the"
                    + " setting modcron.connections.memory)."
                : "A QoS 2 message kept on disk cannot be read now and is tried again: "
                    + Why.of(f.unreadable()));
      }
      MqttQos2Restore.Loaded got = f.loaded();
      if (got == null) {
        return null;
      }
      Arrival a = fromDisk(got.entry(), got.publish(), on);
      a.bytes = got.held().bytes();
      a.charged = got.held().lease();
      return a;
    }

    /** The room for messages on disk in these places in the share; null or none: not counted. */
    private MqttQos2Restore.Room roomFor(List<ConnectionLease> l) {
      ConnectionLease place = l == null || l.isEmpty() ? null : l.get(0);
      return new MqttQos2Restore.Room() {
        @Override
        public MqttQos2Restore.Held take(long bytes) {
          if (place == null) {
            return new MqttQos2Restore.Held(null, 0);
          }
          try {
            return place.take(bytes) ? new MqttQos2Restore.Held(place, bytes) : null;
          } catch (RuntimeException e) {
            // a lease that cannot count bytes (an older server), or one given back meanwhile
            return lease == l ? new MqttQos2Restore.Held(null, 0) : null;
          }
        }

        @Override
        public long capacity() {
          return place == null ? -1 : place.capacity();
        }
      };
    }

    /**
     * Acknowledges and deletes a message on disk that needs more room than there could ever be: left
     * there, it would take a place in the broker's window for good. Said as any message that can
     * never fit.
     */
    private void dropNever(MqttQos2Restore.Entry e, long on, long most) {
      String words =
          "A message of "
              + Sizes.words(e.payloadLength())
              + " on "
              + e.topic()
              + " can never fit and was dropped: it was kept on disk and needs "
              + Sizes.words(e.bytes())
              + " of this server's connections memory, which can give one connection at most "
              + Sizes.words(most)
              + " (the setting modcron.connections.memory). It was acknowledged, so the broker does"
              + " not send it again.";
      java.util.Set<Link> wanting = new java.util.LinkedHashSet<>();
      targets(e.topic()).forEach(t -> wanting.add(t.link()));
      drop(e, on);
      for (Link l : wanting) {
        safely(() -> l.events.neverDropped(words));
      }
    }

    /** Acknowledges and deletes a message on disk without handing it over. */
    private void drop(MqttQos2Restore.Entry e, long on) {
      restore.remove(e);
      var nothing =
          new org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish(e.topic(), new MqttMessage());
      acknowledge(fromDisk(e, nothing, on), false);
      store.delete(e.name);
    }

    private Arrival fromDisk(
        MqttQos2Restore.Entry e,
        org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish p,
        long on) {
      MqttMessage m = p.getMessage();
      Incoming in =
          new Incoming(p.getTopicName(), m.getPayload(), 2, m.isRetained(), m.isDuplicate());
      Arrival a = new Arrival(in, e.id, 2, on, targets(p.getTopicName()));
      a.fromDisk = e;
      return a;
    }

    /** Acknowledges and deletes messages on disk that cannot be handed over, in words. */
    private void giveUp(List<MqttQos2Restore.Entry> entries, long on, String why) {
      if (entries.isEmpty()) {
        return;
      }
      java.util.Set<String> topics = new java.util.TreeSet<>();
      for (MqttQos2Restore.Entry e : entries) {
        if (!e.topic().isEmpty()) {
          topics.add(e.topic());
        }
        drop(e, on);
      }
      int n = entries.size();
      String some = String.join(", ", topics.stream().limit(5).toList());
      String words =
          qos2Messages(n)
              + " kept on disk"
              + (topics.isEmpty() ? "" : " (" + some + (topics.size() > 5 ? ", \u2026" : "") + ")")
              + (n == 1 ? " was" : " were")
              + " acknowledged and dropped: "
              + why;
      tellOne(l -> l.events.keptDropped(n, words));
    }

    private static String qos2Messages(int n) {
      return n == 1 ? "A QoS 2 message" : Sizes.count(n) + " QoS 2 messages";
    }

    private void note(String line) {
      tellOne(l -> l.events.note(line));
    }

    /** Tells one node of the connection: one that receives messages, if there is one. */
    private void tellOne(Consumer<Link> what) {
      Link to = null;
      for (Link l : links) {
        if (!l.closed && (to == null || to.subs.isEmpty() && !l.subs.isEmpty())) {
          to = l;
        }
      }
      if (to != null) {
        Link one = to;
        safely(() -> what.accept(one));
      }
    }

    /** One more thread may change the messages on disk; false once the connection is done with them. */
    private boolean enterStore() {
      synchronized (storeUse) {
        if (storeUsers == 0) {
          return false;
        }
        storeUsers++;
        return true;
      }
    }

    /**
     * Waits until the connections before this one are done with the messages of the same session.
     * Otherwise one their flow still has is handed over here too, and its end deletes the file of a
     * new message that has the same id by then. The broker keeps the others meanwhile. The engine
     * bounds this: it refuses a message that has waited too long for room.
     *
     * <p>Not for one that stays open: two services may have the same client id.
     *
     * @return false if this connection was closed meanwhile
     */
    private boolean awaitEarlier() {
      long say = System.nanoTime() + SAY_WAIT_UNITS * unitMillis * 1_000_000;
      boolean said = false;
      while (!closed && earlier.stream().anyMatch(c -> c.ends() && USE_STORE.contains(c))) {
        if (!said && System.nanoTime() - say >= 0) {
          said = true;
          note(
              "Not connected yet: the flow still has a QoS 2 message of the connection before this"
                  + " one. The node connects once the flow has taken or refused it.");
        }
        try {
          Thread.sleep(Math.max(1, Math.min(20, unitMillis)));
        } catch (InterruptedException e) {
          return false;
        }
      }
      learnTaken();
      downSince = System.nanoTime(); // the broker was not asked: nothing for "Give up after"
      return !closed;
    }

    /**
     * What the flow took of the connections before this one while the broker could not be told: it
     * finishes sending those messages here, and they are not said as ones this node no longer has.
     */
    private void learnTaken() {
      for (Connection c : earlier) {
        if (!c.closed) {
          continue; // another service's, still at work
        }
        List<Integer> ids;
        synchronized (c.arrivals) {
          ids = List.copyOf(c.takenNotAcked);
        }
        synchronized (arrivals) {
          ids.forEach(completed::set);
        }
      }
      earlier = List.of(); // or each would keep all those before it in memory
    }

    /**
     * Opens the messages on disk for this connection, once: no other version of the plugin uses them
     * from now on, and what an older one may have left is set aside.
     *
     * @return false while another version uses them
     * @throws java.io.IOException if some could not be set aside: none may be used
     */
    private boolean openStore() throws java.io.IOException {
      synchronized (storeUse) {
        if (storeLock != null) {
          return true;
        }
        storeLock = MqttStoreLock.take(serverFolder, dataMark);
        if (storeLock == null) {
          return false;
        }
      }
      List<Integer> ids = store.asideIds();
      synchronized (arrivals) {
        ids.forEach(setAsideIds::set);
      }
      return true;
    }

    /** As {@link #openStore}; null once it is open, else why not. */
    private String whyStoreNotOpen() {
      try {
        return openStore() ? null : STORE_HELD;
      } catch (java.io.IOException | RuntimeException e) {
        return STORE_NOT_SET_ASIDE + Why.of(e);
      }
    }

    /**
     * A thread that could change the messages on disk has ended; the last one lets go of the lock.
     * The deliverer may be the last: a flow can hold on to a message long after the stop, and its
     * file is deleted only then.
     */
    private void leaveStore() {
      synchronized (storeUse) {
        if (--storeUsers > 0) {
          return;
        }
        if (storeLock != null) {
          storeLock.letGo();
          storeLock = null;
        }
        USE_STORE.remove(this);
      }
    }

    /** The connection ended: an empty folder goes with it, one with messages stays. */
    private void endStore() {
      try {
        endMessagesOnDisk();
      } finally {
        leaveStore();
      }
    }

    private void endMessagesOnDisk() {
      if (store == null) {
        return;
      }
      if (persistence != null) {
        persistence.end();
      }
      Thread d = deliverer;
      if (d != null) {
        // the message it is handing over is deleted if it is taken: the next connection must not
        // find it
        awaitThread(d, 1_000);
      }
      store.removeIfEmpty();
    }

    /** What the nodes hear when a message cannot be written, on the client's reading thread. */
    private final class DiskEvents implements MqttQos2Persistence.Events {
      @Override
      public void notWritten(String topic, long bytes, Exception why) {
        String words =
            "A QoS 2 message of "
                + Sizes.words(bytes)
                + " on "
                + topic
                + " could not be written to disk: "
                + Why.of(why)
                + ". It is held in memory, as are those after it while this lasts: they are lost if"
                + " the server stops before the flow takes them.";
        boolean told = false;
        for (Link l : links) {
          if (l.subs.stream().anyMatch(s -> matches(s.filter(), topic))) {
            safely(() -> l.events.notWritten(words));
            told = true;
          }
        }
        if (!told) {
          tellOne(l -> l.events.notWritten(words));
        }
      }

      @Override
      public void writtenAgain() {
        for (Link l : links) {
          safely(l.events::writtenAgain);
        }
      }

      @Override
      public boolean sessionPresent() {
        MqttReadGate g = gate;
        return g != null && g.sessionPresent();
      }
    }

    @Override
    public void deliveryComplete(org.eclipse.paho.client.mqttv3.IMqttDeliveryToken token) {}
  }

  /**
   * Waits until the thread has ended, for at most this long. An interrupt does not cut the wait
   * short and is kept: a connection's close may interrupt its thread as late as this.
   */
  static void awaitThread(Thread t, long millis) {
    long end = System.nanoTime() + millis * 1_000_000;
    boolean interrupted = false;
    long left;
    while (t.isAlive() && (left = end - System.nanoTime()) > 0) {
      try {
        t.join(Math.max(1, left / 1_000_000));
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /** Why a connection waits: a node of an older version has not stopped yet. */
  static final String STORE_HELD =
      "an older version of MQTT In still holds the QoS 2 messages on disk";

  /** Why a connection waits, before the cause. */
  static final String STORE_NOT_SET_ASIDE = "the QoS 2 messages on disk cannot be set aside: ";

  /** An old node may take this many seconds to stop, as at any update, before it is said. */
  static final int STORE_QUIET_TRIES = 5;

  /** What an alarm says for {@link #untrustedWords}: it fits; the node log has the sentence. */
  static final String UNTRUSTED_SHORT = "The broker's certificate is not trusted: see the node log";

  /** Whether {@code why} is the sentence of {@link #untrustedWords}. */
  static boolean isUntrusted(String why) {
    return why != null
        && why.startsWith("The certificate of ")
        && why.endsWith(" or turn on the broker service's option not to check the server's"
            + " certificate.");
  }

  /**
   * The words for a connection refused because no authority the server trusts vouches for the
   * broker's certificate, or null when that is not why: core's sentence for the connections nodes
   * make, naming both ways out, the option being on the broker service.
   */
  static String untrustedWords(Throwable failure, String uri) {
    boolean pkix = false;
    for (Throwable t = failure; t != null && !pkix; t = t.getCause()) {
      String m = t.getMessage() == null ? "" : t.getMessage();
      pkix =
          t instanceof java.security.cert.CertPathBuilderException
              || t instanceof java.security.cert.CertPathValidatorException
              || m.contains("PKIX path building failed")
              || m.contains("PKIX path validation failed");
    }
    if (!pkix) {
      return null;
    }
    String host;
    try {
      host = URI.create(uri).getHost();
    } catch (RuntimeException e) {
      host = null;
    }
    return "The certificate of "
        + (host == null ? "the broker" : host)
        + " is not one this server trusts. Put its authority's certificate in"
        + " modcron.tls.extra-certificates and restart, or turn on the broker service's option not"
        + " to check the server's certificate.";
  }

  private static void safely(Runnable r) {
    try {
      r.run();
    } catch (RuntimeException e) {
      // A node's own handler failed; it must not break the shared connection.
    }
  }

  private static String describe(MqttException e) {
    String m = e.getMessage();
    Throwable c = e.getCause();
    return (m == null ? "error " + e.getReasonCode() : m)
        + (c != null && c.getMessage() != null ? " (" + c.getMessage() + ")" : "");
  }

  /** 1, 2, 4 ... 300 seconds, each 20 % earlier or later at random. */
  static long refusalBackoffMillis(int attempt) {
    long base = Math.min(MAX_REFUSAL_BACKOFF_SECONDS, 1L << Math.min(attempt, 20)) * unitMillis;
    return Math.max(1, Math.round(base * jitter.getAsDouble()));
  }

  /** So many seconds, up to 20 % later at random and never earlier. */
  static long signInWaitMillis(int seconds) {
    return Math.round(seconds * unitMillis * Math.max(1, jitter.getAsDouble()));
  }

  /** 1, 2, 4 ... 60 seconds, each 20 % earlier or later at random. */
  static long backoffMillis(int attempt) {
    long base = Math.min(MAX_BACKOFF_SECONDS, 1L << Math.min(attempt, 20)) * unitMillis;
    return Math.max(1, Math.round(base * jitter.getAsDouble()));
  }

  /**
   * What a node's alarm says while a broker flaps. Its main words describe the last attempt: a
   * connection made and dropped again (how many times in a row), or no connection at all (since
   * when, how many tries) and then the reason. Plain words, under 200 characters, no secrets.
   */
  static String retryAlarm(String address, Retry r) {
    long seconds = Math.max(1, Math.round(r.waitMillis() / 1000.0));
    String why = r.why() == null || r.why().isBlank() ? "" : r.why().strip();
    if (isUntrusted(why)) {
      why = UNTRUSTED_SHORT; // the whole sentence is in the node log
    }
    String text;
    if (why.equals(STORE_HELD)) {
      // what to do goes first, so the 200 characters always keep it
      text =
          "Restart the server: "
              + STORE_HELD
              + ", so this node does not connect to "
              + address
              + ". Trying again in "
              + Sizes.seconds(seconds)
              + ".";
    } else if (why.startsWith(STORE_NOT_SET_ASIDE)) {
      text =
          "Check the disk and the rights on the server's data folder: QoS 2 messages there cannot be"
              + " set aside, so this node does not connect to "
              + address
              + ". Trying again in "
              + Sizes.seconds(seconds)
              + ": "
              + why.substring(STORE_NOT_SET_ASIDE.length());
    } else if (r.serverRefused()) {
      // the setting goes first, so the 200 characters always keep it
      boolean threads = why.contains("modcron.connections.threads");
      text =
          "This server has no room for the connection to "
              + address
              + (threads
                  ? ": its connections hold all the threads it allows"
                      + " (modcron.connections.threads)"
                  : ": too many connections for its memory (modcron.connections.memory)")
              + ". Trying again in "
              + Sizes.seconds(seconds)
              + ".";
    } else if (r.tries() > 0) {
      String at =
          r.since() == null
              ? ""
              : " since "
                  + java.time.format.DateTimeFormatter.ofPattern("HH:mm")
                      .withZone(java.time.ZoneOffset.UTC)
                      .format(r.since())
                  + " UTC";
      text =
          "Could not connect to "
              + address
              + at
              + " ("
              + r.tries()
              + (r.tries() == 1 ? " try" : " tries")
              + ")"
              + (why.isEmpty() ? "" : ": " + why)
              + ". Trying again in "
              + Sizes.seconds(seconds)
              + ".";
    } else {
      text =
          address
              + " accepts the connection and drops it again within "
              + Sizes.seconds(STABLE_SECONDS)
              + (r.dropsInARow() > 1 ? ", " + r.dropsInARow() + " times in a row" : "")
              + ". Trying again in "
              + Sizes.seconds(seconds)
              + "."
              + (why.isEmpty() ? "" : " Last: " + why);
    }
    return text.length() <= 200 ? text : text.substring(0, 199) + "\u2026";
  }

  /**
   * Turns what a person types into a client URI, such as {@code tcp://host:1883}. Accepts a bare
   * host or host:port, and the schemes tcp, mqtt, ssl, mqtts, tls, ws and wss. TLS is on if the
   * flag is set or the scheme says so.
   *
   * @throws IllegalArgumentException if it is not usable; the message says why
   */
  static String serverUri(String text, boolean tls) {
    if (text == null || text.isBlank()) {
      throw new IllegalArgumentException("A broker address is required");
    }
    String s = text.strip();
    String scheme = "tcp";
    int at = s.indexOf("://");
    if (at >= 0) {
      scheme = s.substring(0, at).toLowerCase(Locale.ROOT);
      s = s.substring(at + 3);
    }
    int authorityEnd = s.length();
    for (char stop : new char[] {'/', '?', '#'}) {
      int i = s.indexOf(stop);
      if (i >= 0 && i < authorityEnd) {
        authorityEnd = i;
      }
    }
    if (s.substring(0, authorityEnd).contains("@")) {
      // The address is not repeated here: it holds what a person typed as a password.
      throw new IllegalArgumentException(
          "The broker address must not hold a user name or password (user:password@host): the"
              + " broker would not be signed in to with them, and they would show in logs. Put"
              + " them in the User name and Password fields.");
    }
    boolean web;
    switch (scheme) {
      case "tcp", "mqtt" -> web = false;
      case "ssl", "mqtts", "tls" -> {
        web = false;
        tls = true;
      }
      case "ws" -> web = true;
      case "wss" -> {
        web = true;
        tls = true;
      }
      default ->
          throw new IllegalArgumentException(
              "Unknown scheme '" + scheme + "': use tcp, ssl, ws or wss");
    }
    if (!web && s.endsWith("/")) {
      s = s.substring(0, s.length() - 1);
    }
    String out = (web ? (tls ? "wss" : "ws") : (tls ? "ssl" : "tcp")) + "://" + s;
    try {
      URI u = new URI(out);
      if (u.getHost() == null || u.getHost().isBlank()) {
        throw new IllegalArgumentException("No host in the broker address: " + text.strip());
      }
      if (!web && u.getPath() != null && !u.getPath().isEmpty()) {
        throw new IllegalArgumentException(
            "A path is only allowed with ws or wss: " + text.strip());
      }
    } catch (java.net.URISyntaxException e) {
      throw new IllegalArgumentException("Not a valid broker address: " + text.strip());
    }
    return out;
  }

  /**
   * The address without user info ({@code tcp://user:pass@host:1883} becomes {@code
   * tcp://host:1883}). Anything else is returned as it is.
   */
  static String withoutUserInfo(String address) {
    if (address == null) {
      return null;
    }
    int scheme = address.indexOf("://");
    int start = scheme < 0 ? 0 : scheme + 3;
    int end = address.length();
    for (char stop : new char[] {'/', '?', '#'}) {
      int i = address.indexOf(stop, start);
      if (i >= 0 && i < end) {
        end = i;
      }
    }
    int at = address.lastIndexOf('@', end - 1);
    return at >= start ? address.substring(0, start) + address.substring(at + 1) : address;
  }

  /** MQTT topic filter matching, with + and # and the rule for topics that start with $. */
  static boolean matches(String filter, String topic) {
    if (topic.startsWith("$") && (filter.startsWith("#") || filter.startsWith("+"))) {
      return false;
    }
    String[] f = filter.split("/", -1);
    String[] t = topic.split("/", -1);
    for (int i = 0; i < f.length; i++) {
      if (f[i].equals("#")) {
        return true;
      }
      if (i >= t.length) {
        return false;
      }
      if (f[i].equals("+")) {
        continue;
      }
      if (!f[i].equals(t[i])) {
        return false;
      }
    }
    return f.length == t.length;
  }

  private static String sha256(String s) {
    try {
      byte[] d =
          MessageDigest.getInstance("SHA-256")
              .digest((s == null ? "" : s).getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(d);
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
