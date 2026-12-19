// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.ConnectionLease;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.function.Supplier;

/**
 * Room for an MQTT packet before its body is read. The MQTT client (Paho) reads a whole packet into
 * one array before it hands it over; the fixed header says how long the rest is. This gate sits on
 * the client's socket stream: when a header's remaining length is known, and before a byte of the
 * body is read, it reserves working memory for the packet while it is read and decoded (twice its
 * length: the client holds the packet and then the message's own copy of the body). A packet past
 * the most one message may take, or one the server has no working memory for now, is not read: the
 * connection is closed instead, with the reason in words ({@link NotRead}), and the message is not
 * acknowledged.
 *
 * <p>A QoS 1 or 2 message is also held until the flow takes it, from the connection's place in
 * the server's connections share: that room is taken before the body is read too, and the message
 * is not read if there is none (it would otherwise be read, acknowledged and dropped). The held
 * room passes to the message ({@link #heldRoom}).
 *
 * <p>The reservation of a message stays with it until the nodes have been handed it ({@link
 * #handedOver}); it is given back at once for a packet that is not a message, and for all of them
 * when the connection ends ({@link #clear}).
 */
public final class MqttReadGate {

  /**
   * Packets up to this length are read without a reservation: they fit in the place the client
   * already holds in the server's connections share ({@link MqttShared#CLIENT_BYTES}).
   */
  static final long UNCOUNTED_BYTES = 8 * 1024;

  /** The most one message may be: this part of the server's working memory. */
  static final int SHARE_PARTS = 3;

  /** The PUBLISH packet type: the one whose topic the words can name. */
  private static final int PUBLISH = 3;

  /** Why a packet was not read, in words; closes the connection (an IOException to the client). */
  public static final class NotRead extends IOException {
    private static final long serialVersionUID = 1L;

    /** The words for the node log: what, how large, why, what follows. */
    final String words;

    NotRead(String shortWords, String words) {
      super(shortWords);
      this.words = words;
    }
  }

  private static final Map<Object, MqttReadGate> GATES =
      java.util.Collections.synchronizedMap(new WeakHashMap<>());

  /** The gate of this MQTT client, or null (none registered: packets are read as they come). */
  public static MqttReadGate of(Object client) {
    return client == null ? null : GATES.get(client);
  }

  static void register(Object client, MqttReadGate gate) {
    GATES.put(client, gate);
  }

  static void unregister(Object client) {
    MqttReadGate g = GATES.remove(client);
    if (g != null) {
      g.clear();
    }
  }

  private final Supplier<NodeMemory> memory;
  private final Supplier<ConnectionLease> share;

  /** What a packet read and not yet handed to the nodes holds: working memory, and held room. */
  private record Room(MemoryLease work, ConnectionLease share, long shareBytes) {
    void close() {
      if (work != null) {
        work.close();
      }
      if (share != null) {
        try {
          share.give(shareBytes);
        } catch (RuntimeException e) {
          // a closed lease has given everything back already
        }
      }
    }
  }

  /** The held room a QoS 1/2 message brings with it: taken from {@code lease}. */
  record HeldRoom(ConnectionLease lease, long bytes) {}

  /** What messages read and not yet handed to the nodes hold, by message. */
  private final Map<Object, Room> held = new IdentityHashMap<>();

  /** What the packet being read now holds (the client's one reading thread), or null. */
  private volatile Room reading;

  /**
   * @param memory the working memory of a node on the connection, asked at each packet (null: not
   *     counted, packets are read as they come)
   * @param share the connection's place in the server's connections share, for the room a QoS 1/2
   *     message holds until it is taken (null, or a null place: not counted)
   */
  MqttReadGate(Supplier<NodeMemory> memory, Supplier<ConnectionLease> share) {
    this.memory = memory;
    this.share = share;
  }

  /** The most one message may be on this server: a part of its working memory; 0 for no bound. */
  static long mostBytes(NodeMemory m) {
    long share = m == null ? 0 : m.share();
    return share <= 0 ? 0 : share / SHARE_PARTS;
  }

  /**
   * The client's socket stream, watched: each fixed header is read through it, and the body only
   * once there is room for it.
   */
  public InputStream watch(InputStream raw) {
    return new Watch(raw);
  }

  /**
   * The packet just read has been decoded: a message's reservation is kept for it until {@link
   * #handedOver}; any other packet's ({@code message} null) is given back.
   */
  public void decoded(Object message) {
    Room r = reading;
    reading = null;
    if (r == null) {
      return;
    }
    if (message == null) {
      r.close();
      return;
    }
    Room old;
    synchronized (held) {
      old = held.put(message, r);
    }
    if (old != null) {
      old.close();
    }
  }

  /**
   * The held room this message brought (a QoS 1/2 message's, taken before it was read), now the
   * caller's to give back; null if it brought none.
   */
  HeldRoom heldRoom(Object message) {
    synchronized (held) {
      Room r = held.get(message);
      if (r == null || r.share() == null) {
        return null;
      }
      held.put(message, new Room(r.work(), null, 0));
      return new HeldRoom(r.share(), r.shareBytes());
    }
  }

  /** The nodes have been handed this message (or it was dropped): what it holds is given back. */
  void handedOver(Object message) {
    Room r;
    synchronized (held) {
      r = held.remove(message);
    }
    if (r != null) {
      r.close();
    }
  }

  /** The connection ended: what the client still held is gone with it, and so are their reservations. */
  void clear() {
    Room r = reading;
    reading = null;
    if (r != null) {
      r.close();
    }
    java.util.List<Room> all;
    synchronized (held) {
      all = new java.util.ArrayList<>(held.values());
      held.clear();
    }
    for (Room l : all) {
      l.close();
    }
  }

  /** Whether messages are held with a reservation now (tests). */
  int heldCount() {
    synchronized (held) {
      return held.size();
    }
  }

  /**
   * Reserves room for a packet of this remaining length before its body is read.
   *
   * @return null if it may be read; else the reason it may not, without the topic
   */
  private Refusal admit(long remaining, boolean held) {
    Room old = reading;
    reading = null;
    if (old != null) {
      old.close();
    }
    if (remaining <= UNCOUNTED_BYTES) {
      return null;
    }
    NodeMemory m = memory == null ? null : memory.get();
    if (m == null) {
      return null;
    }
    long most = mostBytes(m);
    if (most > 0 && remaining > most) {
      return new Refusal(
          "larger than this server takes for one MQTT message ("
              + Sizes.words(most)
              + ", a third of its working memory)");
    }
    MemoryLease work;
    try {
      work = m.reserve(2 * remaining);
    } catch (Overloaded e) {
      return new Refusal(
          "this server has no working memory for it now ("
              + Sizes.words(2 * remaining)
              + " while it is read): "
              + e.fact());
    } catch (RuntimeException e) {
      work = null; // a host that cannot count: read as before
    }
    ConnectionLease place = held && share != null ? share.get() : null;
    long shareBytes = remaining + HELD_EXTRA_BYTES;
    if (place != null) {
      boolean taken;
      try {
        taken = place.take(shareBytes);
      } catch (RuntimeException e) {
        taken = true; // a lease that cannot count bytes (an older server): not counted
        place = null;
      }
      if (!taken) {
        if (work != null) {
          work.close();
        }
        return new Refusal(
            "this server's connections have no room to hold it until the flow takes it ("
                + Sizes.words(shareBytes)
                + "; their memory is the setting modcron.connections.memory)");
      }
    }
    reading = new Room(work, place, place == null ? 0 : shareBytes);
    return null;
  }

  /** Held room taken for a QoS 1/2 message besides its length: the frame around it. */
  static final long HELD_EXTRA_BYTES = 16;

  private record Refusal(String why) {}

  /** The words for a message that was not read. */
  static NotRead notRead(long remaining, String topic, String why) {
    String what =
        "A message of "
            + Sizes.words(remaining)
            + (topic == null ? "" : " on " + topic)
            + " was not read";
    String words =
        what
            + ": "
            + why
            + ". The connection was closed before its body was read, and it was not"
            + " acknowledged; the connection is made again. With a clean session the broker does"
            + " not send it again; with 'Keep messages while away' at QoS 1 or 2 it does, and it"
            + " is not read again each time, until it is removed at the broker.";
    return new NotRead(what + " (too large for this server: see the node log)", words);
  }

  /** The socket stream, read header by header; a body only once it has room. */
  private final class Watch extends FilterInputStream {
    private static final int FIRST = 0; // the next byte starts a packet
    private static final int LENGTH = 1; // reading the remaining length
    private static final int BODY = 2; // reading a body of `left` bytes

    private int state = FIRST;
    private int type;
    private int qos;
    private long length;
    private long multiplier;
    private long left;

    Watch(InputStream in) {
      super(in);
    }

    @Override
    public int read() throws IOException {
      int b = in.read();
      if (b < 0) {
        return b;
      }
      switch (state) {
        case FIRST -> {
          type = (b >> 4) & 15;
          qos = (b >> 1) & 3;
          length = 0;
          multiplier = 1;
          state = LENGTH;
        }
        case LENGTH -> {
          length += (b & 127) * multiplier;
          multiplier *= 128;
          if ((b & 128) == 0) {
            headerDone();
          }
        }
        default -> bodyRead(1);
      }
      return b;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      if (len == 0) {
        return 0;
      }
      if (state != BODY) {
        int one = read();
        if (one < 0) {
          return -1;
        }
        b[off] = (byte) one;
        return 1;
      }
      int n = in.read(b, off, (int) Math.min(len, left));
      if (n > 0) {
        bodyRead(n);
      }
      return n;
    }

    @Override
    public long skip(long n) throws IOException {
      // the client never skips; reading keeps the packet count right
      long done = 0;
      while (done < n && read() >= 0) {
        done++;
      }
      return done;
    }

    @Override
    public boolean markSupported() {
      return false;
    }

    private void headerDone() throws IOException {
      left = length;
      state = left == 0 ? FIRST : BODY;
      Refusal r = admit(length, type == PUBLISH && qos > 0);
      if (r == null) {
        return;
      }
      String topic = type == PUBLISH ? readTopic() : null;
      throw notRead(length, topic, r.why());
    }

    /** The topic at the start of a PUBLISH body (at most 64 KB), for the words; null if unreadable. */
    private String readTopic() {
      try {
        if (left < 2) {
          return null;
        }
        int hi = in.read();
        int lo = in.read();
        if (hi < 0 || lo < 0) {
          return null;
        }
        int n = (hi << 8) | lo;
        if (n == 0 || n > left - 2) {
          return null;
        }
        byte[] t = in.readNBytes(n);
        return t.length == n ? new String(t, StandardCharsets.UTF_8) : null;
      } catch (IOException e) {
        return null;
      }
    }

    private void bodyRead(int n) {
      left -= n;
      if (left <= 0) {
        state = FIRST;
      }
    }
  }
}
