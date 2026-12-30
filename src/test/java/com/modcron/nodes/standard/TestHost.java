// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Context;
import com.modcron.node.HttpHandler;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpSource;
import com.modcron.node.Logger;
import com.modcron.node.Message;
import com.modcron.node.NodeControl;
import com.modcron.node.NodeError;
import com.modcron.node.NodeInfo;
import com.modcron.node.OutputInfo;
import com.modcron.node.PendingReply;
import com.modcron.node.Registration;
import com.modcron.node.ScheduleSource;
import com.modcron.node.ScheduledRun;
import com.modcron.node.TriggerHost;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;

/** A fake engine handle for tests: records what the node did. */
class TestHost<C extends Record> implements TriggerHost<C> {
  final C config;
  /** The plugin's folder for the whole server, which outlives the host; null: none. */
  java.nio.file.Path serverPluginData;

  @Override
  public java.nio.file.Path serverPluginData() throws NodeError {
    if (serverPluginData == null) {
      throw new NodeError("This server keeps no plugin data");
    }
    return serverPluginData;
  }

  /** The server's mark of that folder: another one says that an older version may have run. */
  String pluginDataMark = "one";

  @Override
  public String pluginDataMark() {
    return pluginDataMark;
  }

  final List<String> logLines = new java.util.concurrent.CopyOnWriteArrayList<>();
  final List<Object[]> emitted = new java.util.concurrent.CopyOnWriteArrayList<>();
  final List<HttpReply> replies = new ArrayList<>();
  final Map<String, String> secrets = new LinkedHashMap<>();
  final Map<Context.Level, Map<String, JsonNode>> contexts =
      new java.util.EnumMap<>(Context.Level.class);
  volatile boolean disabled;

  /** When set, {@code emit} throws it, as the engine does for a refused emit. */
  volatile RuntimeException emitRefusal;

  /**
   * What {@code now()} reads, as the engine's clock would: real time unless a test sets it (for
   * example {@code Clock.fixed}) or moves it with {@link #advance}.
   */
  java.time.Clock clock = java.time.Clock.systemUTC();

  // Captured registrations.
  String listenMethod;
  String listenPath;
  HttpHandler httpHandler;
  boolean registrationClosed;
  Duration every;
  String cronExpression;
  ZoneId cronZone;
  Consumer<ScheduledRun> tick;
  java.time.Instant lastRun;
  boolean runMissed;

  TestHost(C config) {
    this.config = config;
  }

  public C config() {
    return config;
  }

  @Override
  public java.time.Instant now() {
    return clock.instant();
  }

  /** Fixes the clock at {@code now() + by}. */
  void advance(Duration by) {
    clock = java.time.Clock.fixed(clock.instant().plus(by), java.time.ZoneOffset.UTC);
  }

  public NodeInfo node() {
    return new NodeInfo("n1", "Test node", "test", "f1", "Flow", "ns1", "Namespace");
  }

  public Logger log() {
    return new Logger() {
      public void debug(String m) {
        logLines.add("debug: " + m);
      }

      public void info(String m) {
        logLines.add("info: " + m);
      }

      public void warn(String m) {
        logLines.add("warn: " + m);
      }

      public void error(String m, Throwable t) {
        logLines.add("error: " + m);
      }
    };
  }

  public Context context(Context.Level level) {
    Map<String, JsonNode> map = contexts.computeIfAbsent(level, l -> new LinkedHashMap<>());
    return new Context() {
      public JsonNode get(String key) {
        return map.get(key);
      }

      public void set(String key, JsonNode value) {
        map.put(key, value);
      }

      public void delete(String key) {
        map.remove(key);
      }

      public JsonNode update(String key, UnaryOperator<JsonNode> change) {
        JsonNode n = change.apply(map.get(key));
        map.put(key, n);
        return n;
      }

      public Set<String> keys() {
        return new LinkedHashSet<>(map.keySet());
      }
    };
  }

  public String variable(String name) {
    return null;
  }

  public String secret(String name) {
    return secrets.get(name);
  }

  public List<OutputInfo> outputs() {
    return List.of();
  }

  public void reply(Message message, HttpReply reply) throws NodeError {
    PendingReply handle = ((TestMessage) message).replyHandle();
    if (handle == null) {
      throw new NodeError("This message has no HTTP request to answer");
    }
    if (!handle.send(reply)) {
      throw new NodeError("Already answered");
    }
  }

  public NodeControl control() {
    throw new IllegalStateException();
  }

  public JsonNodeFactory json() {
    return JsonNodeFactory.instance;
  }

  public Message newMessage(JsonNode payload) {
    return new TestMessage(payload, Set.of(), 5, List.of(), null);
  }

  public void emit(String output, Message message) {
    if (emitRefusal != null) {
      throw emitRefusal;
    }
    if (disabled) {
      throw new com.modcron.node.TriggerDisabled("disabled");
    }
    emitted.add(new Object[] {output, message});
  }

  /** One request held for the reply connector: what the node gave {@code emitHeld}. */
  record Held(
      String output, Message request, Duration deadline, com.modcron.node.HeldCaller caller) {}

  final List<Held> held = new java.util.concurrent.CopyOnWriteArrayList<>();

  @Override
  public void emitHeld(
      String output, Message request, Duration deadline, com.modcron.node.HeldCaller caller) {
    if (emitRefusal != null) {
      throw emitRefusal;
    }
    if (disabled) {
      throw new com.modcron.node.TriggerDisabled("disabled");
    }
    held.add(new Held(output, request, deadline, caller));
  }

  /** A held request that opens a stream: refused as {@code emitRefusal} says, else not kept here. */
  @Override
  public void emitHeld(
      String output,
      Message request,
      Duration deadline,
      com.modcron.node.HeldCaller caller,
      com.modcron.node.Outputs.Opening opening) {
    if (emitRefusal != null) {
      throw emitRefusal;
    }
    if (disabled) {
      throw new com.modcron.node.TriggerDisabled("disabled");
    }
    held.add(new Held(output, request, deadline, caller));
  }

  /** The handler of a listener that takes its body as a stream ({@code listenStreamingBody}). */
  volatile com.modcron.node.StreamingHttpHandler streamingHandler;

  public HttpSource http() {
    return new HttpSource() {
      @Override
      public Registration listen(String method, String path, com.modcron.node.HttpHandler handler) {
        listenMethod = method;
        listenPath = path;
        httpHandler = handler;
        return () -> registrationClosed = true;
      }

      @Override
      public Registration listenStreamingBody(
          String method,
          String path,
          com.modcron.node.StreamingHttpHandler handler,
          com.modcron.node.HeadCheck check) {
        listenMethod = method;
        listenPath = path;
        streamingHandler = handler;
        return () -> registrationClosed = true;
      }
    };
  }

  public ScheduleSource schedule() {
    return new ScheduleSource() {
      public Registration every(Duration interval, Consumer<ScheduledRun> t) {
        TestHost.this.every = interval;
        tick = t;
        return () -> registrationClosed = true;
      }

      public Registration cron(String expression, ZoneId zone, Consumer<ScheduledRun> t) {
        cronExpression = expression;
        cronZone = zone;
        tick = t;
        return () -> registrationClosed = true;
      }

      @Override
      public Registration every(
          Duration interval, java.time.Instant last, Consumer<ScheduledRun> t) {
        lastRun = last;
        return every(interval, t);
      }

      @Override
      public Registration cron(
          String expression,
          ZoneId zone,
          java.time.Instant last,
          boolean missed,
          Consumer<ScheduledRun> t) {
        lastRun = last;
        runMissed = missed;
        return cron(expression, zone, t);
      }
    };
  }

  /** Messages waiting in the inbox, for {@code awaitNext}. */
  final java.util.ArrayDeque<Message> inbox = new java.util.ArrayDeque<>();

  /** The limits {@code awaitNext} was called with ({@code null} = no limit). */
  final List<Duration> awaits = new java.util.concurrent.CopyOnWriteArrayList<>();

  /** The times {@code sleep} was asked to wait. */
  final List<Duration> sleeps = new java.util.concurrent.CopyOnWriteArrayList<>();

  /** When each waiting message arrived, by id; messages not listed arrived now. */
  final Map<String, java.time.Instant> arrivals = new LinkedHashMap<>();

  /**
   * The arrival sequence of each waiting message, by id; messages not listed get their place in
   * {@link #inbox} (1, 2, ...).
   */
  final Map<String, Long> seqs = new LinkedHashMap<>();

  /** Ids of waiting messages that were handed back ("not yet"). */
  final Set<String> handedBack = new LinkedHashSet<>();

  @Override
  public List<com.modcron.node.WaitingMessage> inbox() {
    List<com.modcron.node.WaitingMessage> list = new ArrayList<>();
    long place = 0;
    for (Message m : inbox) {
      place++;
      list.add(
          new com.modcron.node.WaitingMessage(
              m.id(),
              m.traceId(),
              arrivals.getOrDefault(m.id(), now()),
              seqs.getOrDefault(m.id(), place),
              m.priority(),
              m.tags(),
              m.payload(),
              handedBack.contains(m.id())));
    }
    return list;
  }

  @Override
  public Message take(String id) {
    for (java.util.Iterator<Message> it = inbox.iterator(); it.hasNext(); ) {
      Message m = it.next();
      if (m.id().equals(id)) {
        it.remove();
        return m;
      }
    }
    return null;
  }

  @Override
  public List<Message> take(java.util.Collection<String> ids) {
    List<Message> taken = new ArrayList<>();
    for (Message m : new ArrayList<>(inbox)) {
      if (ids.contains(m.id())) {
        inbox.remove(m);
        taken.add(m);
      }
    }
    return taken;
  }

  @Override
  public Message awaitNext(Duration limit) {
    awaits.add(limit);
    return inbox.pollFirst();
  }

  @Override
  public Message awaitNext() {
    awaits.add(null);
    return inbox.pollFirst();
  }

  @Override
  public void sleep(Duration time) {
    sleeps.add(time);
  }

  // Services

  final Map<String, Record> services = new LinkedHashMap<>();

  @Override
  public <S extends Record> S service(String name, Class<S> type) throws NodeError {
    Record r = services.get(name);
    if (r == null) {
      throw new NodeError("There is no service named " + name);
    }
    if (!type.isInstance(r)) {
      throw new NodeError("The service " + name + " is not of the expected type");
    }
    return type.cast(r);
  }

  @Override
  public String accessToken(String serviceName) throws NodeError {
    String token = secrets.get(serviceName);
    if (token == null) {
      throw new NodeError("The service " + serviceName + " is not signed in");
    }
    return token;
  }

  // WebSocket

  String wsListenPath;
  java.net.URI wsConnectUrl;
  Map<String, String> wsConnectHeaders;
  com.modcron.node.WebSocketHandler wsHandler;

  /** What {@code sockets()} gives: a stand-in that keeps the node's handler. */
  com.modcron.node.SocketSource sockets;

  @Override
  public com.modcron.node.SocketSource sockets() {
    if (sockets == null) throw new UnsupportedOperationException("No sockets in this test");
    return sockets;
  }
  int wsConnects;
  boolean wsRegistrationClosed;

  /** What was sent: {connectionId or path, text or bytes}. */
  final List<Object[]> wsSent = new java.util.concurrent.CopyOnWriteArrayList<>();

  final Set<String> wsOpen = new java.util.concurrent.CopyOnWriteArraySet<>();

  /** Open connections whose client does not read: a broadcast drops them. */
  final Set<String> wsSlow = new java.util.concurrent.CopyOnWriteArraySet<>();

  @Override
  public com.modcron.node.WebSocketSource webSocket(String listener) {
    wsListenerName = listener;
    return webSocket();
  }

  /** The listener the node asked for in {@code http(name)} and {@code webSocket(name)}. */
  String httpListenerName;

  String wsListenerName;

  @Override
  public HttpSource http(String listener) {
    httpListenerName = listener;
    return http();
  }

  @Override
  public com.modcron.node.WebSocketSource webSocket() {
    return new com.modcron.node.WebSocketSource() {
      public Registration listen(String path, com.modcron.node.WebSocketHandler handler) {
        wsListenPath = path;
        wsHandler = handler;
        return () -> wsRegistrationClosed = true;
      }

      public Registration connect(
          java.net.URI url,
          Map<String, String> headers,
          com.modcron.node.WebSocketHandler handler) {
        wsConnectUrl = url;
        wsConnectHeaders = headers;
        wsHandler = handler;
        wsConnects++;
        return () -> wsRegistrationClosed = true;
      }

      @Override
      public Registration connect(
          java.net.URI url,
          Map<String, String> headers,
          com.modcron.node.WebSocketHandler handler,
          com.modcron.node.TlsTrust trust) {
        wsConnectTrust = trust;
        return connect(url, headers, handler);
      }
    };
  }

  /** The trust the node asked for in its last {@code webSocket().connect}. */
  volatile com.modcron.node.TlsTrust wsConnectTrust;

  /** As the engine's, without a proxy: a fresh builder with a 10 s connect timeout. */
  @Override
  public java.net.http.HttpClient.Builder httpClient() {
    return java.net.http.HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10));
  }

  /**
   * Unverified: a context that takes any certificate. This fake host does not ask the node's type
   * (the engine does: the tests with {@code NodeHarness} show it).
   */
  @Override
  public java.net.http.HttpClient.Builder httpClient(com.modcron.node.TlsTrust trust) {
    var b = httpClient();
    if (trust == com.modcron.node.TlsTrust.UNVERIFIED) b.sslContext(takesAny());
    return b;
  }

  @Override
  public javax.net.ssl.SSLSocketFactory tlsSocketFactory(com.modcron.node.TlsTrust trust) {
    return trust == com.modcron.node.TlsTrust.UNVERIFIED
        ? takesAny().getSocketFactory()
        : (javax.net.ssl.SSLSocketFactory) javax.net.ssl.SSLSocketFactory.getDefault();
  }

  static javax.net.ssl.SSLContext takesAny() {
    try {
      var ctx = javax.net.ssl.SSLContext.getInstance("TLS");
      ctx.init(
          null,
          new javax.net.ssl.TrustManager[] {
            new javax.net.ssl.X509ExtendedTrustManager() {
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
          },
          null);
      return ctx;
    } catch (java.security.GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public com.modcron.node.WebSocketSender webSockets() {
    return new com.modcron.node.WebSocketSender() {
      public boolean send(String id, String text) {
        wsSent.add(new Object[] {id, text});
        return wsOpen.contains(id);
      }

      public boolean send(String id, byte[] data) {
        wsSent.add(new Object[] {id, data});
        return wsOpen.contains(id);
      }

      public int sendToAll(String path, String text) {
        throw new UnsupportedOperationException("use broadcast, which says what was dropped");
      }

      public int sendToAll(String path, byte[] data) {
        throw new UnsupportedOperationException("use broadcast, which says what was dropped");
      }

      public Broadcast broadcast(String path, String text) {
        wsSent.add(new Object[] {path, text});
        return counted();
      }

      public Broadcast broadcast(String path, byte[] data) {
        wsSent.add(new Object[] {path, data});
        return counted();
      }

      /** Open connections take the frame, except those in wsSlow, which are dropped. */
      private Broadcast counted() {
        int dropped = (int) wsOpen.stream().filter(wsSlow::contains).count();
        return new Broadcast(wsOpen.size() - dropped, dropped);
      }
    };
  }

  /** A connection for tests. */
  static com.modcron.node.WebSocketConnection connection(String id, String path) {
    return new com.modcron.node.WebSocketConnection() {
      public String id() {
        return id;
      }

      public String path() {
        return path;
      }

      public Map<String, String> query() {
        return Map.of("token", "t1");
      }

      public Map<String, List<String>> headers() {
        return Map.of("origin", List.of("http://x"));
      }

      public boolean isOpen() {
        return true;
      }

      public boolean send(String text) {
        return true;
      }

      public boolean send(byte[] data) {
        return true;
      }

      public void close() {}
    };
  }

  /** When true, {@code fail} records the cause instead of throwing. */
  boolean recordFailures;

  final List<Throwable> failures = new java.util.concurrent.CopyOnWriteArrayList<>();

  public void fail(Throwable cause) {
    if (recordFailures) {
      failures.add(cause);
      return;
    }
    throw new AssertionError(cause);
  }

  /** A pending reply that records its first answer. */
  static class Reply implements PendingReply {
    HttpReply answer;

    public boolean send(HttpReply r) {
      if (answer != null) return false;
      answer = r;
      return true;
    }

    public boolean isOpen() {
      return answer == null;
    }
  }

  /** A draft view with fixed answers. */
  static com.modcron.node.DraftView draft(boolean up, boolean down, Set<String> secrets) {
    return draft(up, down, secrets, List.of());
  }

  static com.modcron.node.DraftView draft(
      boolean up, boolean down, Set<String> secrets, List<JsonNode> others) {
    return draft(up, down, secrets, others, false);
  }

  /** As above, saying whether anything is connected to the node's reply connector. */
  static com.modcron.node.DraftView draft(
      boolean up,
      boolean down,
      Set<String> secrets,
      List<JsonNode> others,
      boolean replyConnected) {
    return new com.modcron.node.DraftView() {
      public boolean replyConnected() {
        return replyConnected;
      }

      public List<JsonNode> otherConfigs(String t) {
        return others;
      }

      public boolean reachableDownstream(String t) {
        return down;
      }

      public boolean reachableUpstream(String t) {
        return up;
      }

      public boolean secretExists(String n) {
        return secrets.contains(n);
      }

      public boolean variableExists(String n) {
        return false;
      }

      public boolean outputWired(String o) {
        return true;
      }
    };
  }

  /** Every alarm text raised, in order. */
  final List<String> alarms = new java.util.concurrent.CopyOnWriteArrayList<>();

  /** How often the alarm was cleared. */
  final java.util.concurrent.atomic.AtomicInteger alarmsCleared =
      new java.util.concurrent.atomic.AtomicInteger();

  /** The alarm now raised, or null. */
  volatile String alarm;

  @Override
  public void alarm(String text) {
    if (text == null || text.isBlank()) {
      throw new IllegalArgumentException("An alarm needs a text");
    }
    alarms.add(text);
    alarm = text;
  }

  @Override
  public void clearAlarm() {
    alarmsCleared.incrementAndGet();
    alarm = null;
  }
}
