// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import io.moquette.BrokerConstants;
import io.moquette.broker.Server;
import io.moquette.broker.config.MemoryConfig;
import io.moquette.broker.security.IAuthenticator;
import io.moquette.interception.AbstractInterceptHandler;
import io.moquette.interception.messages.InterceptConnectionLostMessage;
import io.moquette.interception.messages.InterceptDisconnectMessage;
import io.moquette.interception.messages.InterceptSubscribeMessage;
import io.moquette.interception.messages.InterceptUnsubscribeMessage;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.util.Properties;

/** An MQTT broker inside the test JVM (Moquette), on a free local port. */
final class EmbeddedBroker implements AutoCloseable {
  final int port;
  private final IAuthenticator authenticator;
  private final String dataPath;
  private Server server;

  /** The TLS port, when {@link #withTls()} was used; 0 otherwise. */
  int sslPort;

  private String keystore;

  EmbeddedBroker() throws IOException {
    this(null);
  }

  /** With an authenticator, anonymous clients are refused. */
  EmbeddedBroker(IAuthenticator authenticator) throws IOException {
    this(freePort(), authenticator);
  }

  EmbeddedBroker(int port, IAuthenticator authenticator) throws IOException {
    this.port = port;
    this.authenticator = authenticator;
    this.dataPath = Files.createTempDirectory("modcron-broker").toString();
    start();
  }

  static int freePort() throws IOException {
    try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      return s.getLocalPort();
    }
  }

  /** Also listens with TLS (a self-signed certificate made with keytool). Call before start. */
  EmbeddedBroker withTls() throws Exception {
    stop();
    keystore = dataPath + "/broker.jks";
    Process p =
        new ProcessBuilder(
                System.getProperty("java.home") + "/bin/keytool",
                "-genkeypair",
                "-alias",
                "b",
                "-keyalg",
                "RSA",
                "-keysize",
                "2048",
                "-dname",
                "CN=not-localhost.invalid",
                "-validity",
                "2",
                "-storetype",
                "JKS",
                "-keystore",
                keystore,
                "-storepass",
                "changeit",
                "-keypass",
                "changeit")
            .redirectErrorStream(true)
            .start();
    p.getInputStream().readAllBytes();
    if (p.waitFor() != 0) throw new IOException("keytool failed");
    sslPort = freePort();
    start();
    return this;
  }

  String url() {
    return "tcp://127.0.0.1:" + port;
  }

  void start() throws IOException {
    Properties p = new Properties();
    p.setProperty(BrokerConstants.HOST_PROPERTY_NAME, "127.0.0.1");
    p.setProperty(BrokerConstants.PORT_PROPERTY_NAME, String.valueOf(port));
    p.setProperty(BrokerConstants.PERSISTENCE_ENABLED_PROPERTY_NAME, "false");
    p.setProperty(BrokerConstants.DATA_PATH_PROPERTY_NAME, dataPath);
    p.setProperty(BrokerConstants.ENABLE_TELEMETRY_NAME, "false");
    // messages up to 1 MB (Moquette's default is 8,092 bytes): large enough for a JSON body MQTT
    // In counts before it parses it (64 KB and more)
    p.setProperty(BrokerConstants.NETTY_MAX_BYTES_PROPERTY_NAME, String.valueOf(1 << 20));
    p.setProperty(
        BrokerConstants.ALLOW_ANONYMOUS_PROPERTY_NAME, String.valueOf(authenticator == null));
    if (sslPort > 0) {
      p.setProperty(BrokerConstants.SSL_PORT_PROPERTY_NAME, String.valueOf(sslPort));
      p.setProperty(BrokerConstants.JKS_PATH_PROPERTY_NAME, keystore);
      p.setProperty(BrokerConstants.KEY_STORE_PASSWORD_PROPERTY_NAME, "changeit");
      p.setProperty(BrokerConstants.KEY_MANAGER_PASSWORD_PROPERTY_NAME, "changeit");
    }
    subscribed.clear();
    unsubscribed.clear();
    server = new Server();
    server.startServer(new MemoryConfig(p), java.util.List.of(tracker), null, authenticator, null);
  }

  /** How many times each client id has connected. */
  private final java.util.Map<String, Integer> connects =
      new java.util.concurrent.ConcurrentHashMap<>();

  /** How many times a client of this id has connected so far. */
  int connects(String clientId) {
    return connects.getOrDefault(clientId, 0);
  }

  /** The subscriptions the broker has been told of and not told to end: "client id: filter". */
  private final java.util.Set<String> subscribed =
      java.util.concurrent.ConcurrentHashMap.newKeySet();

  /**
   * The unsubscribes the broker has handled, as "client id: filter". Unlike {@link #subscribed}
   * it is not emptied when the client disconnects, so a kept session's unsubscribe can be waited
   * for after the node's connection has been taken over.
   */
  private final java.util.Set<String> unsubscribed =
      java.util.concurrent.ConcurrentHashMap.newKeySet();

  private final AbstractInterceptHandler tracker =
      new AbstractInterceptHandler() {
        @Override
        public String getID() {
          return "embedded-broker-tracker";
        }

        @Override
        public void onSubscribe(InterceptSubscribeMessage m) {
          subscribed.add(m.getClientID() + ": " + m.getTopicFilter());
        }

        @Override
        public void onUnsubscribe(InterceptUnsubscribeMessage m) {
          subscribed.remove(m.getClientID() + ": " + m.getTopicFilter());
          unsubscribed.add(m.getClientID() + ": " + m.getTopicFilter());
        }

        @Override
        public void onDisconnect(InterceptDisconnectMessage m) {
          forget(m.getClientID());
        }

        @Override
        public void onConnectionLost(InterceptConnectionLostMessage m) {
          forget(m.getClientID());
        }

        @Override
        public void onSessionLoopError(Throwable error) {}

        @Override
        public void onConnect(io.moquette.interception.messages.InterceptConnectMessage m) {
          connects.merge(m.getClientID(), 1, Integer::sum);
        }

        private void forget(String clientId) {
          // a client id taken over at once (a quick disable and enable): the old connection's
          // end can be told after the new one has subscribed (seen: sub, then the old one's lost
          // 1 ms later). It is not that client's end while one of that id is still connected,
          // and forgetting then dropped the new subscription from this record (the
          // MqttDisableEnableTest flake, 2 in 7: "connected and subscribed" never true again)
          if (server != null
              && server.listConnectedClients().stream()
                  .anyMatch(c -> c.getClientID().equals(clientId))) return;
          subscribed.removeIf(s -> s.startsWith(clientId + ": "));
        }
      };

  /** The ids of the clients the broker has connected now. */
  java.util.Set<String> clientIds() {
    var ids = new java.util.TreeSet<String>();
    if (server != null) {
      server.listConnectedClients().forEach(c -> ids.add(c.getClientID()));
    }
    return ids;
  }

  /** The subscriptions the broker holds now, as "client id: filter" (clean sessions only). */
  java.util.Set<String> subscriptions() {
    return new java.util.TreeSet<>(subscribed);
  }

  /**
   * The unsubscribes the broker has handled since it started, as "client id: filter", whatever
   * became of the client since. The broker has dropped the subscription before it is listed here.
   */
  java.util.Set<String> unsubscribes() {
    return new java.util.TreeSet<>(unsubscribed);
  }

  /** Stops the broker; every client loses its connection. */
  void stop() {
    if (server != null) {
      server.stopServer();
      server = null;
    }
  }

  int connectedClients() {
    return server == null ? 0 : server.listConnectedClients().size();
  }

  @Override
  public void close() {
    stop();
  }
}
