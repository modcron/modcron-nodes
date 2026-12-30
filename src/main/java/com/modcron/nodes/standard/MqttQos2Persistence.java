// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.util.Enumeration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.eclipse.paho.client.mqttv3.MqttClientPersistence;
import org.eclipse.paho.client.mqttv3.MqttPersistable;
import org.eclipse.paho.client.mqttv3.MqttPersistenceException;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

/**
 * What the MQTT client (Paho) keeps, in memory as with its own {@link MemoryPersistence}, and the
 * received QoS 2 messages also on disk ({@link MqttQos2Store}).
 *
 * <p>The client is never given what an earlier client left on disk ({@link #keys}): it reads all
 * of it into the heap when it is made, and nothing would have taken room for it. {@link
 * MqttQos2Restore} reads those, one at a time.
 */
final class MqttQos2Persistence implements MqttClientPersistence {
  /** Paho's prefix for the key of a received QoS 2 message; the packet id follows. */
  private static final String RECEIVED = "r-";

  /** Told of what happens to the files. Called on the client's threads. */
  interface Events {
    /** The message is not on disk (memory only); once until a message is written again. */
    void notWritten(String topic, long bytes, Exception why);

    /** A message was written after {@link #notWritten}. */
    void writtenAgain();

    /** Whether the broker said it has the session of this connection. */
    boolean sessionPresent();
  }

  private final MemoryPersistence memory = new MemoryPersistence();
  private final MqttQos2Store store;
  private final Events events;

  /** Packet ids of the messages the client itself has: it answers their PUBREL. */
  private final Set<Integer> inClient = ConcurrentHashMap.newKeySet();

  /** Packet ids received since the current connect began: of the session as it is now. */
  private final Set<Integer> sinceConnect = ConcurrentHashMap.newKeySet();

  private volatile boolean failing;

  /** Guards {@link #ended} together with the write it allows. */
  private final Object files = new Object();

  private boolean ended;

  MqttQos2Persistence(MqttQos2Store store, Events events) {
    this.store = store;
    this.events = events;
  }

  /** The packet id of a received QoS 2 message's key, or -1 for any other key. */
  private static int received(String key) {
    return key.startsWith(RECEIVED) ? Integer.parseInt(key.substring(RECEIVED.length())) : -1;
  }

  boolean inClient(int id) {
    return inClient.contains(id);
  }

  /**
   * The connection has ended: from here no message is written. A thread of the client can outlive
   * its close, and the files may be another connection's by then.
   */
  void end() {
    synchronized (files) {
      ended = true;
    }
  }

  /** A connect begins. */
  void connecting() {
    sinceConnect.clear();
  }

  /** The broker no longer has the session: what came before this connect is set aside. */
  void sessionGone() {
    for (int id : store.ids()) {
      if (!sinceConnect.contains(id)) {
        setAside(id);
      }
    }
  }

  private void setAside(int id) {
    try {
      store.setAside(id);
    } catch (IOException e) {
      // it stays under its id, until a new message with that id
    }
  }

  @Override
  public void put(String key, MqttPersistable message) throws MqttPersistenceException {
    int id = received(key);
    if (id < 0) {
      memory.put(key, message);
      return;
    }
    Exception failed = null;
    synchronized (files) {
      if (ended) {
        // refused, the client sends no PUBREC: the broker keeps the message
        throw new MqttPersistenceException();
      }
      memory.put(key, message);
      if (sinceConnect.add(id) && store.has(id) && !events.sessionPresent()) {
        setAside(id); // a new message with the id of one from a session that is gone
      }
      inClient.add(id);
      try {
        store.write(id, message.getHeaderBytes(), message.getPayloadBytes());
      } catch (IOException | RuntimeException e) {
        failed = e; // never a failure to the client: it would end the connection
      }
    }
    if (failed == null) {
      if (failing) {
        failing = false;
        events.writtenAgain();
      }
    } else if (!failing) {
      failing = true;
      String topic = message instanceof MqttPublish p ? p.getTopicName() : "";
      events.notWritten(topic, message.getPayloadLength(), failed);
    }
  }

  @Override
  public void remove(String key) throws MqttPersistenceException {
    int id = received(key);
    if (id >= 0) {
      inClient.remove(id);
      store.delete(MqttQos2Store.name(id));
    }
    memory.remove(key);
  }

  @Override
  public void clear() throws MqttPersistenceException {
    memory.clear();
    inClient.clear();
    store.clear();
  }

  // Closed at every lost connection and opened at the next connect: the client keeps its received
  // messages across both, and so do the files.

  @Override
  public void open(String clientId, String serverUri) throws MqttPersistenceException {
    memory.open(clientId, serverUri);
  }

  @Override
  public void close() throws MqttPersistenceException {
    memory.close();
  }

  @Override
  public MqttPersistable get(String key) throws MqttPersistenceException {
    return memory.get(key);
  }

  @Override
  public Enumeration<String> keys() throws MqttPersistenceException {
    return memory.keys();
  }

  @Override
  public boolean containsKey(String key) throws MqttPersistenceException {
    return memory.containsKey(key);
  }
}
