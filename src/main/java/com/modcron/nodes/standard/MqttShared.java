// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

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
 * time. Subscriptions are made again after each reconnect, because sessions are always
 * clean. Nothing here throws to the engine: events go to the links.
 */
final class MqttShared {
  private MqttShared() {}

  /** The most seconds between two connection attempts. */
  static final int MAX_BACKOFF_SECONDS = 60;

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
      String uri, String clientId, String username, String password, boolean insecureTls) {
    Settings(String uri, String clientId, String username, String password) {
      this(uri, clientId, username, password, false);
    }

    /** The address for logs and messages: never with user info, whatever {@link #uri} holds. */
    String address() {
      return withoutUserInfo(uri);
    }

    /** What makes two nodes share a connection. The password is only kept as a hash. */
    Key key() {
      return new Key(
          uri, clientId, username == null ? "" : username, sha256(password), insecureTls);
    }
  }

  record Key(
      String uri, String clientId, String username, String passwordHash, boolean insecureTls) {}

  /** One incoming message, as the broker sent it. */
  record Incoming(String topic, byte[] payload, int qos, boolean retained, boolean duplicate) {}

  /**
   * The connection will be tried again after {@code waitMillis}. {@code dropsInARow} is how many
   * connections in a row were made and then lost within {@link #STABLE_SECONDS} seconds (0 if the
   * broker is simply not there, or the last connection stayed up long enough). {@code tries} is how
   * many attempts in a row since then could not connect at all (0 if the last attempt was a
   * connection that was made and dropped), and {@code since} when the first of them failed.
   */
  record Retry(int dropsInARow, long waitMillis, String why, int tries, java.time.Instant since) {}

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
     * The connection cannot recover: the broker refuses us, a subscription is refused, or the
     * link's give-up time has passed.
     */
    default void failed(String why, Throwable cause) {}
  }

  private static final Map<Key, Connection> CONNECTIONS = new HashMap<>();

  /** Opens a link to the connection for these settings, starting it if it is the first. */
  static Link open(Settings settings, long giveUpMillis, Events events) {
    synchronized (CONNECTIONS) {
      Connection c =
          CONNECTIONS.computeIfAbsent(settings.key(), k -> new Connection(settings, ENDING.get(k)));
      Link link = new Link(c, giveUpMillis, events);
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
   * How long a stop lets a connect in flight resolve (CONNACK or failure) before forcing the client
   * closed: covers a broker's answer over a slow network; a broker that never answers costs a stop
   * this much once (stops run in parallel).
   */
  static final long CONNECT_RESOLVE_MILLIS = 3_000;

  /** How long a stop waits for its connection to end, and a successor for its predecessor. */
  static final long END_WAIT_MILLIS = 5_000;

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

  /** A node's hold on a shared connection. */
  static final class Link implements AutoCloseable {
    private final Connection connection;
    final long giveUpMillis;
    final Events events;
    final List<Sub> subs = new CopyOnWriteArrayList<>();
    volatile boolean givenUp;
    private volatile boolean closed;

    private Link(Connection connection, long giveUpMillis, Events events) {
      this.connection = connection;
      this.giveUpMillis = giveUpMillis;
      this.events = events;
    }

    /** Receives messages whose topic matches the filter. May be called while connecting. */
    void subscribe(String filter, int qos, Consumer<Incoming> consumer) {
      Sub sub = new Sub(filter, qos, consumer);
      subs.add(sub);
      connection.subscribeLater(this, sub);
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
        connection.links.remove(this);
        connection.dropSubscriptions(this);
        last = connection.links.isEmpty();
        if (last) {
          CONNECTIONS.remove(connection.settings.key(), connection);
          ENDING.put(connection.settings.key(), connection);
          connection.close();
        }
      }
      if (last && wasConnected) {
        // the node's stop returns once its connected client has left the broker, bounded:
        // a stopped instance has let go (the disable rule). A client still connecting is let
        // resolve on the connection's own thread; the stop does not wait for that, the
        // next connection of the same client id does
        connection.awaitEnd(END_WAIT_MILLIS);
      }
    }
  }

  private record Sub(String filter, int qos, Consumer<Incoming> consumer) {}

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
    volatile boolean refused;
    private volatile Thread thread;
    private volatile long downSince = System.nanoTime();
    private volatile String lostWhy;

    /** The connection of the same key that was closed just before this one, still ending. */
    private final Connection predecessor;

    Connection(Settings settings, Connection predecessor) {
      this.settings = settings;
      this.predecessor = predecessor;
      this.clientId =
          settings.clientId() == null || settings.clientId().isBlank()
              ? "modcron-" + UUID.randomUUID().toString().substring(0, 12)
              : settings.clientId();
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
      closed = true;
      // wake the loop wherever it waits, not only by interrupt: Paho turns an interrupt during a
      // subscribe's wait into an MqttException and clears it, and the loop then waited on lost
      // for ever, its client kept connected
      lost.release();
      retry.release();
      Thread t = thread;
      if (t != null) {
        t.interrupt();
      }
    }

    /** Runs on the connection's own thread when it ends. */
    private void shutdownClient() {
      MqttAsyncClient c = client;
      if (c == null) {
        return;
      }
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
      while (true) {
        if (c.isConnected()) {
          try {
            c.disconnect(500).waitForCompletion(1000);
          } catch (MqttException e) {
            // closing anyway
          }
        }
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
          awaitPahoThreadGone("MQTT Con: " + clientId, 1_000);
          try {
            c.disconnectForcibly(0, 0, false);
          } catch (MqttException fe) {
            // closing anyway
          }
          try {
            c.close(true);
          } catch (MqttException ce) {
            // still not closed after the forced disconnect: said, and counted, never dropped
            // silently
            int n = UNCLOSED.incrementAndGet();
            LOG.log(
                System.Logger.Level.WARNING,
                "An MQTT client to "
                    + settings.address()
                    + " (client id "
                    + clientId
                    + ") could not be closed after it was stopped ("
                    + describe(ce)
                    + "); its threads and socket may remain until the server restarts. "
                    + n
                    + (n == 1 ? " such client" : " such clients")
                    + " since start.");
          }
          break;
        }
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }

    /** Whether the client id is set (not generated per connection): a take-over is possible. */
    private boolean hasFixedClientId() {
      return settings.clientId() != null && !settings.clientId().isBlank();
    }

    /** Waits, at most this long, until no live thread has this name. */
    private static void awaitPahoThreadGone(String name, long millis) {
      // holds under an interrupt (the stop's): parked, not slept, and the
      // interrupt kept for the caller; polled every 50 ms, the JDK's thread list being the only
      // place to find Paho's connect thread
      long end = System.nanoTime() + millis * 1_000_000;
      boolean interrupted = Thread.interrupted();
      try {
        while (System.nanoTime() < end) {
          boolean alive = false;
          for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (t.isAlive() && name.equals(t.getName())) {
              alive = true;
              break;
            }
          }
          if (!alive) {
            return;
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
        loop();
      } finally {
        shutdownClient();
        ENDING.remove(settings.key(), this);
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

    private void loop() {
      int attempt = 0;
      int drops = 0;
      int tries = 0;
      java.time.Instant since = null;
      String lastWhy = null;
      boolean again = false;
      try {
        client = new MqttAsyncClient(settings.uri(), clientId, new MemoryPersistence());
        client.setCallback(this);
      } catch (MqttException e) {
        refuse("Cannot set up the MQTT client: " + e.getMessage(), e);
        return;
      }
      while (!closed) {
        try {
          lost.drainPermits();
          connectOnce();
          long upSince = System.nanoTime();
          synchronized (stateLock) {
            connected = true;
            stateLock.notifyAll();
          }
          tries = 0;
          since = null;
          // Not attempt = 0 here: a broker may accept and drop at once. Only a connection that
          // stays up a while starts the wait again.
          // A refused subscription is reported to the links that asked; the connection stays.
          resubscribeAll();
          boolean reconnect = again;
          for (Link l : links) {
            safely(() -> l.events.connected(reconnect));
          }
          again = true;
          long stayLeft = stableMillis - (System.nanoTime() - upSince) / 1_000_000;
          if (lost.tryAcquire(Math.max(0, stayLeft), TimeUnit.MILLISECONDS)) {
            drops++; // lost before it stayed up long enough
          } else {
            attempt = 0;
            // The broker counts as reachable again, for "Give up after" too, only now.
            downSince = Long.MAX_VALUE;
            for (Link l : links) {
              l.givenUp = false;
            }
            if (drops > 0) {
              drops = 0;
              for (Link l : links) {
                safely(l.events::stayedUp);
              }
            }
            lost.acquire();
          }
          // Lost: connectionLost has set connected to false and told the links.
          lastWhy = lostWhy;
        } catch (MqttException e) {
          if (closed) {
            return;
          }
          if (permanent(e)) {
            refuse("The broker refused the connection: " + describe(e), e);
            try {
              retry.acquire();
            } catch (InterruptedException ie) {
              return;
            }
            attempt = 0;
            drops = 0;
            continue;
          }
          if (e.getReasonCode() == MqttException.REASON_CODE_CONNECTION_LOST) {
            drops++; // the broker took the connection and dropped it before it was up
            tries = 0;
            since = null;
          } else {
            tries++;
            if (since == null) {
              since = java.time.Instant.now();
            }
          }
          if (downSince == Long.MAX_VALUE) {
            downSince = System.nanoTime();
          }
          lastWhy = describe(e);
          String why = lastWhy;
          for (Link l : links) {
            safely(() -> l.events.lost(why));
          }
        } catch (InterruptedException e) {
          return;
        }
        if (closed) {
          return;
        }
        long wait = backoffMillis(attempt++);
        var retryNow = new Retry(drops, wait, lastWhy, tries, since);
        for (Link l : links) {
          safely(() -> l.events.retrying(retryNow));
        }
        long slice = Math.max(1, unitMillis);
        long until = System.nanoTime() + wait * 1_000_000;
        while (!closed && System.nanoTime() < until) {
          checkGiveUp();
          try {
            Thread.sleep(Math.min(slice, Math.max(1, (until - System.nanoTime()) / 1_000_000)));
          } catch (InterruptedException e) {
            return;
          }
        }
      }
    }

    private void connectOnce() throws MqttException {
      MqttConnectOptions o = new MqttConnectOptions();
      o.setCleanSession(true);
      o.setAutomaticReconnect(false);
      o.setConnectionTimeout(10);
      o.setKeepAliveInterval(30);
      if (settings.insecureTls() && settings.uri().startsWith("ssl")) {
        o.setSocketFactory(insecureSocketFactory());
        o.setHttpsHostnameVerificationEnabled(false);
      } else if (settings.insecureTls() && settings.uri().startsWith("wss")) {
        o.setSocketFactory(insecureSocketFactory());
        o.setHttpsHostnameVerificationEnabled(false);
      }
      if (settings.username() != null && !settings.username().isBlank()) {
        o.setUserName(settings.username());
      }
      if (settings.password() != null && !settings.password().isEmpty()) {
        o.setPassword(settings.password().toCharArray());
      }
      client.connect(o).waitForCompletion(15_000);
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
        IMqttToken token = client.subscribe(filter, qos);
        token.waitForCompletion(15_000);
        int[] granted = token.getGrantedQos();
        if (granted != null && granted.length > 0 && granted[0] == 0x80) {
          throw new MqttException(MqttException.REASON_CODE_NOT_AUTHORIZED);
        }
        return true;
      } catch (MqttException e) {
        if (e.getReasonCode() == MqttException.REASON_CODE_CLIENT_NOT_CONNECTED
            || e.getReasonCode() == MqttException.REASON_CODE_CONNECTION_LOST) {
          return false; // The loop will reconnect and subscribe again.
        }
        String why = "The broker refused the subscription to " + filter + ": " + describe(e);
        for (Link l : links) {
          for (Sub s : l.subs) {
            if (s.filter().equals(filter)) {
              safely(() -> l.events.failed(why, e));
              break;
            }
          }
        }
        return false;
      }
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
              "The broker has not been reachable for " + (downMillis / 60_000) + " minutes";
          safely(() -> l.events.failed(why, new java.io.IOException(why)));
        }
      }
    }

    private void refuse(String why, Throwable cause) {
      refused = true;
      for (Link l : links) {
        safely(() -> l.events.failed(why, cause));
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
            throw new java.util.concurrent.TimeoutException("Not connected to the broker");
          }
          stateLock.wait(left);
        }
      }
      MqttMessage m = new MqttMessage(payload);
      m.setQos(qos);
      m.setRetained(retain);
      IMqttToken token = client.publish(topic, m);
      long left = Math.max(1, (deadline - System.nanoTime()) / 1_000_000);
      token.waitForCompletion(left);
      if (!token.isComplete()) {
        throw new java.util.concurrent.TimeoutException("The broker did not acknowledge in time");
      }
    }

    // ---- MqttCallback (called on Paho's thread)

    @Override
    public void connectionLost(Throwable cause) {
      synchronized (stateLock) {
        connected = false;
      }
      if (downSince == Long.MAX_VALUE) {
        downSince = System.nanoTime(); // not while it is flapping: the clock runs on
      }
      String why = cause == null ? "unknown reason" : String.valueOf(cause.getMessage());
      lostWhy = why;
      for (Link l : links) {
        safely(() -> l.events.lost(why));
      }
      lost.release();
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
      Incoming in =
          new Incoming(
              topic,
              message.getPayload(),
              message.getQos(),
              message.isRetained(),
              message.isDuplicate());
      for (Link l : links) {
        for (Sub s : l.subs) {
          if (matches(s.filter(), topic)) {
            // An exception here would make the client drop the connection.
            safely(() -> s.consumer().accept(in));
          }
        }
      }
    }

    @Override
    public void deliveryComplete(org.eclipse.paho.client.mqttv3.IMqttDeliveryToken token) {}
  }

  /** A socket factory that accepts any certificate. Only used when a node asks for it. */
  private static javax.net.ssl.SSLSocketFactory insecureSocketFactory() throws MqttException {
    try {
      javax.net.ssl.SSLContext ctx = javax.net.ssl.SSLContext.getInstance("TLS");
      ctx.init(null, new javax.net.ssl.TrustManager[] {new TrustEverything()}, null);
      return ctx.getSocketFactory();
    } catch (java.security.GeneralSecurityException e) {
      throw new MqttException(e);
    }
  }

  private static final class TrustEverything extends javax.net.ssl.X509ExtendedTrustManager {
    public void checkClientTrusted(java.security.cert.X509Certificate[] c, String a) {}

    public void checkServerTrusted(java.security.cert.X509Certificate[] c, String a) {}

    public void checkClientTrusted(
        java.security.cert.X509Certificate[] c, String a, java.net.Socket s) {}

    public void checkServerTrusted(
        java.security.cert.X509Certificate[] c, String a, java.net.Socket s) {}

    public void checkClientTrusted(
        java.security.cert.X509Certificate[] c, String a, javax.net.ssl.SSLEngine e) {}

    public void checkServerTrusted(
        java.security.cert.X509Certificate[] c, String a, javax.net.ssl.SSLEngine e) {}

    public java.security.cert.X509Certificate[] getAcceptedIssuers() {
      return new java.security.cert.X509Certificate[0];
    }
  }

  private static void safely(Runnable r) {
    try {
      r.run();
    } catch (RuntimeException e) {
      // A node's own handler failed; it must not break the shared connection.
    }
  }

  private static boolean permanent(MqttException e) {
    return switch (e.getReasonCode()) {
      case MqttException.REASON_CODE_INVALID_PROTOCOL_VERSION,
          MqttException.REASON_CODE_INVALID_CLIENT_ID,
          MqttException.REASON_CODE_FAILED_AUTHENTICATION,
          MqttException.REASON_CODE_NOT_AUTHORIZED ->
          true;
      default -> false;
    };
  }

  private static String describe(MqttException e) {
    String m = e.getMessage();
    Throwable c = e.getCause();
    return (m == null ? "error " + e.getReasonCode() : m)
        + (c != null && c.getMessage() != null ? " (" + c.getMessage() + ")" : "");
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
    String text;
    if (r.tries() > 0) {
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
              + seconds
              + " s.";
    } else {
      text =
          "The broker at "
              + address
              + " accepts the connection and drops it again within "
              + STABLE_SECONDS
              + " s"
              + (r.dropsInARow() > 1 ? ", " + r.dropsInARow() + " times in a row" : "")
              + ". Trying again in "
              + seconds
              + " s."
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
