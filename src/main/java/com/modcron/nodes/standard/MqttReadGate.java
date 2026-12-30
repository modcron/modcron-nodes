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
import java.time.Duration;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.function.Supplier;

/**
 * Room for an MQTT message before its body is read. The MQTT client (Paho) reads a whole packet
 * into one array before it hands it over; the fixed header says how long the rest is. This gate
 * sits on the client's socket stream and decides, when a header's remaining length is known and
 * before a byte of the body is read:
 *
 * <ul>
 *   <li>a QoS 1 or 2 message is held until the flow takes it, from the connection's place in the
 *       server's connections share: that room is taken now ({@link ConnectionLease#take}), the
 *       same test the held message had to pass after it was read, and it passes to the message
 *       ({@link #heldRoom});
 *   <li>any other packet (a QoS 0 message) is held by no one once the nodes have it: it is read
 *       as it comes.
 * </ul>
 *
 * A message that may not be read now is not read: the connection is closed instead, with the
 * reason in words ({@link NotRead}), and the message is not acknowledged. A message this server
 * can never take is read past instead, a chunk at a time, and the connection stays ({@link
 * #onNeverDropped}); at QoS 1 or 2 it is acknowledged, for a kept session's broker would send it
 * again at every connection, before the messages that follow it. Room taken for a message is given
 * back when the nodes have been handed it ({@link #handedOver}) unless it passed to the held
 * message, at once for a packet that is not a message, and for all of them when the connection ends
 * ({@link #clear}).
 */
public final class MqttReadGate {

  /**
   * Packets up to this length are read as they come: they fit in the place the client already
   * holds in the server's connections share ({@link MqttShared#CLIENT_BYTES}). Not a QoS 1/2
   * message where {@link #countsSmallHeld}.
   */
  static final long UNCOUNTED_BYTES = 8 * 1024;

  /**
   * Held room taken for a QoS 1/2 message besides its length: the objects around it (its place in
   * line, the MQTT client's own records). An estimate of what one message holds, not a bound on how
   * many: measured at 512 MB with 60,000 one-byte messages held, about 350 bytes each at QoS 1 and
   * 570 at QoS 2, and rounded up. How it was measured: docs/notes/mqtt-in-held-memory.md.
   */
  static final long HELD_EXTRA_BYTES = 768;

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

  private final Supplier<ConnectionLease> share;

  /**
   * Whether a QoS 1/2 message of any length needs its room before it is read (a kept session: one
   * not read is sent again). With a clean session a small one is read, and dropped alone if there is
   * no room to hold it: closing the connection would lose all the broker has queued for it.
   */
  volatile boolean countsSmallHeld;

  /**
   * What the share supplier gives once the connection's place in the share was given back (the
   * connection is ending) on a server that counts: nothing is read past the bound then. Null from
   * the supplier is only for a server that cannot count, decided once when the connection starts.
   */
  static final ConnectionLease GIVEN_BACK =
      new ConnectionLease() {
        @Override
        public boolean take(long bytes) {
          return false;
        }

        @Override
        public void give(long bytes) {}

        @Override
        public void close() {}

        @Override
        public String toString() {
          return "given back";
        }
      };

  /**
   * The held room a packet read and not yet handed to the nodes took; {@code share} null: {@code
   * shareBytes} were read without room taken for them (0: a QoS 0 message, with its working memory).
   */
  private record Room(ConnectionLease share, long shareBytes, MemoryLease work) {
    Room(ConnectionLease share, long shareBytes) {
      this(share, shareBytes, null);
    }

    void close() {
      if (work != null) {
        work.close();
      }
      giveShare();
    }

    /** Gives back the share's room only (the working memory is the caller's to close). */
    void giveShare() {
      if (share == null) {
        return;
      }
      try {
        share.give(shareBytes);
      } catch (RuntimeException e) {
        // a closed lease has given everything back already
      }
    }

    void closeWork() {
      if (work != null) {
        work.close();
      }
    }
  }

  /** The held room a QoS 1/2 message brings with it: taken from {@code lease}. */
  record HeldRoom(ConnectionLease lease, long bytes) {}

  /** What messages read and not yet handed to the nodes hold, by message. */
  private final Map<Object, Room> held = new IdentityHashMap<>();

  /** The last packet not read (its words), or null. */
  private volatile NotRead lastRefusal;

  private final java.util.concurrent.atomic.AtomicLong refusals =
      new java.util.concurrent.atomic.AtomicLong();

  /** How many packets were not read so far. */
  long refusals() {
    return refusals.get();
  }

  /** The last packet not read, or null: with {@link #refusals}, what ended a connection. */
  NotRead lastRefusal() {
    return lastRefusal;
  }

  /** What the packet being read now holds (the client's one reading thread), or null. */
  private volatile Room reading;

  /**
   * @param share the connection's place in the server's connections share, for the room a QoS 1/2
   *     message holds until it is taken (null, or a null place: not counted)
   */
  MqttReadGate(Supplier<ConnectionLease> share) {
    this(share, () -> null, length -> 0);
  }

  /** The working memory of a node on the connection, for a QoS 0 message; null: not counted. */
  private final Supplier<NodeMemory> memory;

  /** What a QoS 0 message of a length needs while it is read and the nodes build from it. */
  private final java.util.function.LongUnaryOperator need;

  /**
   * @param memory the working memory a QoS 0 message is reserved from before its body is read
   * @param need the bytes a QoS 0 message of a length needs, read and built on by the nodes it is
   *     for (0: nothing reserved)
   */
  MqttReadGate(
      Supplier<ConnectionLease> share,
      Supplier<NodeMemory> memory,
      java.util.function.LongUnaryOperator need) {
    this(share, memory, need, () -> Duration.ZERO);
  }

  /** How long a QoS 0 message waits for working memory that other nodes hold. */
  private final Supplier<Duration> wait;

  /**
   * @param wait how long a QoS 0 message may wait, before its body is read, for working memory
   *     other nodes hold (two large messages arriving together: one is read, the other waits until
   *     the first has been handed over)
   */
  MqttReadGate(
      Supplier<ConnectionLease> share,
      Supplier<NodeMemory> memory,
      java.util.function.LongUnaryOperator need,
      Supplier<Duration> wait) {
    this.share = share;
    this.memory = memory;
    this.need = need;
    this.wait = wait;
  }

  /**
   * The client's socket stream, watched: each fixed header is read through it, and the body only
   * once there is room for it.
   */
  public InputStream watch(InputStream raw) {
    return watch(raw, null);
  }

  /** Queues the first acknowledgement of a message: PUBACK at QoS 1, PUBREC at QoS 2. */
  public interface Acknowledger {
    /** Does not wait for it to be sent. */
    void acknowledge(int id, int qos) throws IOException;

    /**
     * False before the broker's CONNACK, for a broker that sends messages ahead of it: an
     * acknowledgement queued then would stop the client's sender, and nothing be sent any more.
     */
    default boolean connected() {
      return true;
    }
  }

  /**
   * As {@link #watch(InputStream)}, with the way to acknowledge a QoS 1/2 message read past, which
   * the client never sees. The broker's PUBREL for one at QoS 2 finds no message in the client,
   * which then answers it. Null: such a message is not read past; the connection is closed.
   */
  public InputStream watch(InputStream raw, Acknowledger acknowledger) {
    return new Watch(raw, acknowledger);
  }

  /**
   * The packet just read has been decoded: a message's held room is kept for it until {@link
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
   * The working memory reserved for this (QoS 0) message before its body was read, still held until
   * {@link #handedOver}; null if none. For the one node it is for to build within.
   */
  MemoryLease workLease(Object message) {
    synchronized (held) {
      Room r = held.get(message);
      return r == null ? null : r.work();
    }
  }

  /**
   * The held room this message brought (a QoS 1/2 message's, taken before it was read), now the
   * caller's to give back; null if it brought none.
   */
  HeldRoom heldRoom(Object message) {
    synchronized (held) {
      Room r = held.remove(message);
      return r == null || r.share() == null ? null : new HeldRoom(r.share(), r.shareBytes());
    }
  }

  /** What the last CONNACK said of the session. */
  private volatile boolean sessionPresent;

  /** A CONNACK was read (on the client's reading thread, before it reads the next packet). */
  public void connack(boolean sessionPresent) {
    this.sessionPresent = sessionPresent;
  }

  /**
   * Whether the broker has the session of this connection, for the client's reading thread: the
   * token of the connect learns it on another thread, perhaps after the first message was read.
   */
  boolean sessionPresent() {
    return sessionPresent;
  }

  /** Takes the PUBREL of a message that is on disk and not in the client; null: none is. */
  volatile java.util.function.IntPredicate onReleased;

  /**
   * The broker released (PUBREL) the QoS 2 message with this packet id. True: the message is on disk
   * from an earlier client, and MQTT In answers once the flow has taken it. False: the client goes on
   * with it.
   */
  public boolean released(int id) {
    java.util.function.IntPredicate r = onReleased;
    return r != null && r.test(id);
  }

  /** The nodes have been handed this message (or it was dropped): what it holds is given back. */
  void handedOver(Object message) {
    Room r;
    synchronized (held) {
      r = held.remove(message);
      if (r != null) {
        // under the lock readHeldBytes takes: a message waiting for its connection's own room
        // sees this room held until it is back in the share, never neither. This relies on
        // ConnectionLease.give not blocking and running no node code on the calling thread, so it
        // may be called while this lock is held
        r.giveShare();
      }
    }
    if (r != null) {
      r.closeWork();
    }
  }

  /** The connection ended: what the client still held is gone with it, and so is their held room. */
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
      for (Room l : all) {
        l.giveShare(); // as in handedOver: back in the share before it is no longer seen held
      }
    }
    for (Room l : all) {
      l.closeWork();
    }
  }

  /** How many messages hold room now (tests). */
  int heldCount() {
    synchronized (held) {
      return held.size();
    }
  }

  /**
   * Decides on a packet of this remaining length before its body is read, taking held room for a
   * QoS 1/2 message.
   *
   * @param held whether it is a QoS 1/2 message (held until the flow takes it)
   * @return null if it may be read; else the reason it may not, without the topic
   */
  private Refusal admit(long remaining, boolean held) throws java.io.InterruptedIOException {
    Room old = reading;
    reading = null;
    if (old != null) {
      old.close();
    }
    boolean small = remaining <= UNCOUNTED_BYTES;
    if (small && !(held && countsSmallHeld)) {
      return null;
    }
    if (!held) {
      // held by no one once the nodes have it: working memory while it is read and built on
      NodeMemory m = memory == null ? null : memory.get();
      long bytes = need == null ? 0 : need.applyAsLong(remaining);
      if (m == null || bytes <= 0) {
        return null;
      }
      long began = System.nanoTime();
      try {
        Duration w = wait.get();
        reading =
            new Room(null, 0, w == null || w.isZero() ? m.reserve(bytes) : m.reserve(bytes, w));
        return null;
      } catch (Overloaded e) {
        long waited = Duration.ofNanos(System.nanoTime() - began).toSeconds();
        if (com.modcron.nodes.standard.Refusal.never(e, bytes)) {
          return new Refusal(
              Room0.NEVER,
              "it needs more working memory than this server can ever give ("
                  + Sizes.words(bytes)
                  + " while it is read and the node builds its message): "
                  + e.fact());
        }
        return new Refusal(
            Room0.NOW_QOS0,
            "this server has no working memory for it now ("
                + Sizes.words(bytes)
                + " while it is read and the node builds its message): "
                + e.fact()
                + (waited >= 1
                    ? " It waited " + waited + (waited == 1 ? " second" : " seconds") + " for room."
                    : ""));
      } catch (com.modcron.node.WaitCancelled e) {
        // the node was stopped or reset while the message waited: the connection ends with it
        throw new java.io.InterruptedIOException(
            "the node stopped while a message waited for working memory");
      } catch (RuntimeException e) {
        return null; // a host that cannot count: read without a count of its own
      }
    }
    ConnectionLease place = share == null ? null : share.get();
    if (place == null) {
      return null; // a server that cannot count: read without a count of its own
    }
    if (place == GIVEN_BACK) {
      if (small) {
        return null; // an ordinary end: left unacknowledged, with no word of a message not read
      }
      // a connect of Paho's own still reading after the node let go of the connection
      return new Refusal(
          Room0.ENDING,
          "this connection was ending: its room in this server's connections memory was already"
              + " given back");
    }
    long bytes = remaining + HELD_EXTRA_BYTES;
    try {
      long most = place.capacity(); // asked each time: a deploy can change it
      if (most >= 0 && bytes > most) {
        return new Refusal(
            Room0.NEVER,
            "it needs "
                + Sizes.words(bytes)
                + " of this server's connections memory, which can give one connection at most "
                + Sizes.words(most)
                + " (the setting modcron.connections.memory).");
      }
      ownWaited = false;
      letDiskFirst();
      Own got = place.take(bytes) ? Own.TAKEN : takeOwnRoom(place, bytes, small);
      if (got == Own.UNCOUNTED) {
        reading = new Room(null, bytes);
        return null;
      }
      if (got == Own.NONE) {
        return new Refusal(
            ownWaited ? Room0.NOW_HELD : most >= 0 ? Room0.NOW_OTHERS : Room0.UNKNOWN,
            "this server's connections have no room to hold it until the flow takes it ("
                + Sizes.words(bytes)
                + "; the setting modcron.connections.memory)");
      }
    } catch (RuntimeException e) {
      // a lease that cannot count bytes (an older server): read without a count of its own
      return null;
    }
    reading = new Room(place, bytes);
    return null;
  }

  /** Why there was no room, as far as it is known: what the words advise. */
  enum Room0 {
    /**
     * More than this server can ever give: read past and dropped, at QoS 1 or 2 acknowledged. Only
     * one whose packet id cannot be read closes the connection.
     */
    NEVER,
    /** QoS 0: no working memory now (not sent again). */
    NOW_QOS0,
    /** QoS 1/2: the room is held by this connection's own messages until the flow takes them. */
    NOW_HELD,
    /** QoS 1/2: the connections share could give it, and other connections hold the room now. */
    NOW_OTHERS,
    /** QoS 1/2: no room, held elsewhere or never enough: the server does not say its most. */
    UNKNOWN,
    /** QoS 1/2: the connection was ending, its place in the share given back. */
    ENDING
  }

  private record Refusal(Room0 room, String why) {}

  /** Whether the last refused QoS 1/2 message waited for room its own connection held. */
  private boolean ownWaited;

  /**
   * The most a QoS 1/2 message waits, before its body is read, for room that this connection's
   * own messages hold (and give back as the flow takes them); and never more than half the
   * keepalive: the reading thread waits, and the broker's answer to a ping is not read meanwhile.
   */
  static volatile long ownRoomWaitMillis = 10_000;

  /** What messages read and not yet handed to the nodes hold in the share. */
  private long readHeldBytes() {
    long n = 0;
    synchronized (held) {
      for (Room r : held.values()) {
        if (r.share() != null) {
          n += r.shareBytes();
        }
      }
    }
    return n;
  }

  /** What an ask for the connection's own room came to. */
  private enum Own {
    /** No room. */
    NONE,
    /** The room was taken from the share. */
    TAKEN,
    /** No room, and read all the same: see {@link #mayReadUncounted}. */
    UNCOUNTED
  }

  /** Whether no message of this connection waits for the flow (null: not known). */
  volatile java.util.function.BooleanSupplier nothingWaitsForFlow;

  /**
   * Whether a small message is read without room of its own: when the connection's room is held only
   * by messages not handed over yet, none by one waiting for the flow. Those are QoS 2 messages
   * waiting for their PUBREL, which comes behind this message on the same connection: not reading on
   * would hold that room until the connection is closed. The messages read so take room when they are
   * handed over; before that, together, they are at most {@link MqttShared#CLIENT_BYTES}: the room the
   * client itself holds in the share already. Past it nothing is lost: the message is not read, and
   * the connection closes with it unacknowledged.
   */
  private boolean mayReadUncounted(long bytes, boolean small) {
    var idle = nothingWaitsForFlow;
    if (!small || idle == null || !idle.getAsBoolean()) {
      return false;
    }
    long uncounted = 0;
    boolean counted = false;
    synchronized (held) {
      for (Room r : held.values()) {
        if (r.share() != null) {
          counted = true;
        } else {
          uncounted += r.shareBytes();
        }
      }
    }
    return (counted || uncounted > 0) && uncounted + bytes <= MqttShared.CLIENT_BYTES;
  }

  /** The bytes this connection's held arrivals hold in the share now (null: not known). */
  volatile java.util.function.LongSupplier ownHeld;

  /** Told once when a message starts to wait for its connection's own room: its size, the wait. */
  volatile java.util.function.BiConsumer<Long, Long> waitsForOwnRoom;

  /** Lets a message kept on disk have the room the flow gives back, before a new one takes it. */
  interface DiskFirst {
    /** Whether a message on disk waits for room that messages waiting for the flow hold. */
    boolean waits();

    /** Waits while {@link #waits}, at most until {@code end} ({@link System#nanoTime}). */
    void await(long end) throws InterruptedException;
  }

  /** Null: no message is kept on disk. */
  volatile DiskFirst diskFirst;

  /**
   * Small new messages would each take the room the one before them gave back, and a large one on
   * disk would never get its own. When the time is over the new message is read all the same. The
   * wait for its own room may follow, with all its time (the message from disk may hold that room by
   * then); both together last at most half the keepalive of 30 seconds.
   */
  private void letDiskFirst() throws java.io.InterruptedIOException {
    DiskFirst d = diskFirst;
    if (d == null || !d.waits()) {
      return;
    }
    long most = Math.min(ownRoomWaitMillis, MqttShared.keepAliveSeconds * 1000L / 2) / 2;
    long began = System.nanoTime();
    ownWaitSince = began;
    try {
      d.await(began + most * 1_000_000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new java.io.InterruptedIOException("closed while a message on disk waited for room");
    } finally {
      ownWaitDone += System.nanoTime() - began;
      ownWaitSince = 0;
    }
  }

  /**
   * When the share has no room for a message and this connection's own messages hold room (the
   * flow will take them and give it back), waits for room instead of not reading the message at
   * once: not reading it ends the connection, and the next connection would meet the same messages
   * holding the same room, again and again. Stops waiting, with no room, once its own messages
   * hold none, or after {@link #ownRoomWaitMillis} (at most half the keepalive). Does not wait where
   * {@link #mayReadUncounted}.
   */
  private Own takeOwnRoom(ConnectionLease place, long bytes, boolean small)
      throws java.io.InterruptedIOException {
    java.util.function.LongSupplier arrivals = ownHeld;
    if (arrivals == null) {
      return Own.NONE;
    }
    if (mayReadUncounted(bytes, small)) {
      return Own.UNCOUNTED;
    }
    // this connection's own: what messages read and not yet handed over hold, then its arrivals'
    // room. In that order: a message's room passes from the first to the second under the
    // arrivals' lock, so it is counted in one of them at every moment (in both at worst)
    java.util.function.LongSupplier own = () -> readHeldBytes() + arrivals.getAsLong();
    if (own.getAsLong() <= 0) {
      // other connections hold the room: not read. Unless its own was given back just
      // now, after the caller's take and before this look: then the room is there
      return place.take(bytes) ? Own.TAKEN : Own.NONE;
    }
    ownWaited = true;
    long most = Math.min(ownRoomWaitMillis, MqttShared.keepAliveSeconds * 1000L / 2);
    var told = waitsForOwnRoom;
    if (told != null) {
      try {
        told.accept(bytes, most);
      } catch (RuntimeException e) {
        // only words
      }
    }
    long began = System.nanoTime();
    long end = began + most * 1_000_000;
    ownWaitSince = began;
    try {
      while (System.nanoTime() < end) {
        try {
          Thread.sleep(10);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new java.io.InterruptedIOException("closed while a message waited for room");
        }
        if (place.take(bytes)) {
          return Own.TAKEN;
        }
        if (mayReadUncounted(bytes, small)) {
          return Own.UNCOUNTED;
        }
        if (own.getAsLong() <= 0) {
          // its own room may have been given back between the take and this look: once more
          return place.take(bytes) ? Own.TAKEN : Own.NONE;
        }
      }
      return Own.NONE;
    } finally {
      ownWaitDone += System.nanoTime() - began;
      ownWaitSince = 0;
    }
  }

  /** The nanoseconds waited for own room before now, on this gate's reading thread. */
  private volatile long ownWaitDone;

  /** When the wait for own room going on now began (System.nanoTime), or 0: none. */
  private volatile long ownWaitSince;

  /**
   * How long, in all, the reading thread has waited for its connection's own room (the wait going
   * on now included): while it waits, what the broker sent after that message is not read. A
   * subscribe waiting for its answer does not count that time against the broker.
   */
  long ownWaitNanos() {
    long since = ownWaitSince;
    return ownWaitDone + (since == 0 ? 0 : Math.max(0, System.nanoTime() - since));
  }

  /**
   * Run on the reading thread just before a packet is not read and the connection is closed under
   * it: lets the acknowledgements already queued reach the broker first (null: none). Paho's own
   * disconnect cannot be used from here: it waits for this very thread to stop reading.
   */
  volatile Runnable beforeNotRead;

  /**
   * The advice when the message can never be read here: read by MqttReadGateTest; pinned by
   * MqttNotReadLossTest.theWordsOthersReadArePinned.
   */
  static final String NOT_READ_NEVER_WORDS = "remove this client's session at the broker";

  /**
   * The advice when its own connection's messages hold the room: read by MqttNotReadLossTest;
   * pinned there.
   */
  static final String NOT_READ_HELD_WORDS =
      "it is read once the flow has taken the messages before it";

  /** The words for a message that was not read (as {@code room} says why, as far as known). */
  static NotRead notRead(long remaining, String topic, String why) {
    return notRead(remaining, topic, why, Room0.NEVER);
  }

  static NotRead notRead(long remaining, String topic, String why, Room0 room) {
    String what =
        "A message of "
            + Sizes.words(remaining)
            + (topic == null ? "" : " on " + topic)
            + " was not read";
    String closed =
        ". The connection to the broker was closed before the message's body arrived, and"
            + " the message was not acknowledged; the node connects again.";
    String removeSession =
        NOT_READ_NEVER_WORDS + " (or connect once with its client id and a clean session).";
    String advice =
        switch (room) {
          case NEVER ->
              " With a clean session the broker does not send it again; with 'Keep messages while"
                  + " away' at QoS 1 or 2 it does at every connection, and the messages that follow"
                  + " it on this connection wait until it is removed: "
                  + removeSession;
          case NOW_QOS0 -> " At QoS 0 the broker does not send it again.";
          case NOW_HELD ->
              " With 'Keep messages while away' at QoS 1 or 2 the broker sends it again at the next"
                  + " connection, and "
                  + NOT_READ_HELD_WORDS
                  + "; with a clean session it is not sent again. If this lasts, give the server's"
                  + " connections more memory (the setting modcron.connections.memory).";
          case NOW_OTHERS ->
              " With 'Keep messages while away' at QoS 1 or 2 the broker sends it again at the next"
                  + " connection, and it is read once the server's other connections give back enough"
                  + " room; with a clean session it is not sent again. If this lasts, give the"
                  + " server's connections more memory (the setting modcron.connections.memory).";
          case UNKNOWN ->
              " With 'Keep messages while away' at QoS 1 or 2 the broker sends it again at the next"
                  + " connection, and it is read once there is room; with a clean session it is not"
                  + " sent again. If it stays, the message may be larger than this server's"
                  + " connections memory can ever hold: give the server more memory (the setting"
                  + " modcron.connections.memory), or "
                  + removeSession;
          case ENDING ->
              " With 'Keep messages while away' at QoS 1 or 2 the broker sends it again at the next"
                  + " connection; with a clean session it is not sent again.";
        };
    String shortWhy =
        switch (room) {
          case NEVER -> " (too large for this server: see the node log)";
          case NOW_QOS0, NOW_HELD, NOW_OTHERS -> " (no room on this server now: see the node log)";
          case UNKNOWN -> " (no room on this server: see the node log)";
          case ENDING -> " (the connection was ending: see the node log)";
        };
    return new NotRead(what + shortWhy, what + ": " + why + closed + advice);
  }

  /**
   * Tells the connection of a message this server can never take: its topic and its words for the
   * node log. The message is not handed to the client at all (its body was read past); null: no one.
   */
  volatile java.util.function.BiConsumer<String, String> onNeverDropped;

  /** Told of a QoS 1/2 message read past, before it is acknowledged; null: no one. */
  volatile NeverId onNeverId;

  @FunctionalInterface
  interface NeverId {
    void dropped(int packetId, int qos);
  }

  /** The most of a dropped body read at once: what reading past it holds in memory. */
  static final int DROP_CHUNK_BYTES = 8 * 1024;

  /**
   * The socket stream, packet by packet. Each fixed header is read ahead before the client sees a
   * byte of it, and a body is read only once it has room. A message this server can never take is
   * read past, a chunk at a time, and the client never sees it.
   */
  private final class Watch extends FilterInputStream {
    /** The fixed header read ahead, given to the client before the body. */
    private final byte[] head = new byte[5];

    private int headLength;
    private int headGiven;
    private boolean inBody;
    private long left;
    private final Acknowledger acknowledger;

    Watch(InputStream in, Acknowledger acknowledger) {
      super(in);
      this.acknowledger = acknowledger;
    }

    @Override
    public int read() throws IOException {
      if (headGiven == headLength && !inBody && !nextPacket()) {
        return -1;
      }
      if (headGiven < headLength) {
        int b = head[headGiven++] & 0xff;
        if (headGiven == headLength) {
          inBody = left > 0;
        }
        return b;
      }
      int b = in.read();
      if (b >= 0) {
        bodyRead(1);
      }
      return b;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      if (len == 0) {
        return 0;
      }
      if (!inBody || headGiven < headLength) {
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

    /**
     * Reads the next fixed header ahead and decides on its packet: read past (a message never to
     * be taken, then the next packet), not read (thrown), or given to the client. False
     * at the end of the stream before a packet began.
     */
    private boolean nextPacket() throws IOException {
      while (true) {
        headLength = 0;
        headGiven = 0;
        int first = in.read();
        if (first < 0) {
          return false;
        }
        head[headLength++] = (byte) first;
        long length = 0;
        long multiplier = 1;
        while (true) {
          int b = in.read();
          if (b < 0) {
            left = 0;
            return true; // cut short: the client gets what came, then the end
          }
          head[headLength++] = (byte) b;
          length += (b & 127) * multiplier;
          multiplier *= 128;
          if ((b & 128) == 0 || headLength == head.length) {
            break;
          }
        }
        int type = (first >> 4) & 15;
        int qos = (first >> 1) & 3;
        left = length;
        Refusal r = admit(length, type == PUBLISH && qos > 0);
        if (r == null) {
          return true;
        }
        String topic = type == PUBLISH ? readTopic() : null;
        // the id follows the topic; 0 is none (a packet cut short or not as MQTT has it, or no
        // acknowledgement can be sent yet: the connection is closed instead)
        int id =
            r.room() == Room0.NEVER
                    && type == PUBLISH
                    && qos > 0
                    && acknowledger != null
                    && acknowledger.connected()
                ? readId()
                : 0;
        if (type == PUBLISH && r.room() == Room0.NEVER && (qos == 0 || id > 0)) {
          readPast();
          if (qos > 0) {
            var forget = onNeverId;
            if (forget != null) {
              forget.dropped(id, qos);
            }
            // only once all of it was read: a connection that ends within it leaves it at the broker
            acknowledger.acknowledge(id, qos);
          }
          var told = onNeverDropped;
          if (told != null) {
            told.accept(
                topic,
                "A message of "
                    + Sizes.words(length)
                    + (topic == null ? "" : " on " + topic)
                    + " can never be taken and was dropped: "
                    + r.why()
                    + (qos == 0
                        ? " At QoS 0 the broker does not send it again."
                        : " It was acknowledged, so the broker does not send it again."));
          }
          continue;
        }
        Runnable flush = beforeNotRead;
        if (flush != null) {
          try {
            flush.run();
          } catch (RuntimeException e) {
            // the acknowledgements may not all be sent: the broker sends those messages again
          }
        }
        NotRead n = notRead(length, topic, r.why(), r.room());
        lastRefusal = n;
        refusals.incrementAndGet();
        throw n;
      }
    }

    /** The rest of the body read and dropped, at most {@link #DROP_CHUNK_BYTES} at a time. */
    private void readPast() throws IOException {
      byte[] chunk = new byte[(int) Math.min(DROP_CHUNK_BYTES, Math.max(1, left))];
      while (left > 0) {
        int n = in.read(chunk, 0, (int) Math.min(chunk.length, left));
        if (n < 0) {
          throw new java.io.EOFException("the connection ended in a message being read past");
        }
        left -= n;
      }
    }

    /** Whether the last {@link #readTopic} stopped at the topic's end, where a packet id follows. */
    private boolean topicEnded;

    /** The packet id after the topic; 0 if it cannot be read. */
    private int readId() throws IOException {
      if (!topicEnded || left < 2) {
        return 0;
      }
      int hi = in.read();
      int lo = in.read();
      if (hi < 0 || lo < 0) {
        return 0;
      }
      left -= 2;
      return (hi << 8) | lo;
    }

    /** The topic at the start of a PUBLISH body (at most 64 KB), for the words; null if unreadable. */
    private String readTopic() {
      topicEnded = false;
      try {
        if (left < 2) {
          return null;
        }
        int hi = in.read();
        int lo = in.read();
        if (hi < 0 || lo < 0) {
          return null;
        }
        left -= 2;
        int n = (hi << 8) | lo;
        if (n == 0 || n > left) {
          topicEnded = n == 0;
          return null;
        }
        byte[] t = in.readNBytes(n);
        left -= t.length;
        topicEnded = t.length == n;
        return t.length == n ? new String(t, StandardCharsets.UTF_8) : null;
      } catch (IOException e) {
        return null;
      }
    }

    private void bodyRead(int n) {
      left -= n;
      if (left <= 0) {
        inBody = false;
      }
    }
  }
}
