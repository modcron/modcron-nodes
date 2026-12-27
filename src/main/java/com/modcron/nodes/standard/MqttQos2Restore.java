// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish;

/**
 * The messages of a {@link MqttQos2Store} that an earlier client left and that may be handed over
 * now: the broker sent their PUBREL, or no longer has their session. They wait on disk, in order,
 * and are read one at a time once there is room for each; until then nothing of them is in memory
 * but their names, and the broker is not answered.
 */
final class MqttQos2Restore {

  /** Takes room for a message before it is read. */
  interface Room {
    /** Null: there is none now. */
    Held take(long bytes);

    /** The most {@link #take} could ever give; -1: not known. */
    long capacity();
  }

  /** Room taken; {@code lease} null: a server that does not count it. */
  record Held(com.modcron.node.ConnectionLease lease, long bytes) {
    void giveBack() {
      if (lease != null) {
        try {
          lease.give(bytes);
        } catch (RuntimeException e) {
          // a closed lease has given everything back already
        }
      }
    }
  }

  /**
   * A message waiting on disk. {@code generation}: the connection its PUBREL came on, or -1 for one
   * set aside, which no broker waits for.
   */
  static final class Entry {
    final String name;
    final int id;
    final long generation;
    private MqttQos2Store.Head head;

    private Entry(String name, int id, long generation) {
      this.name = name;
      this.id = id;
      this.generation = generation;
    }

    boolean aside() {
      return generation < 0;
    }

    String topic() {
      return head == null ? "" : head.topic();
    }

    /** The room it needs; its head has been read. */
    long bytes() {
      return MqttShared.frameBytes(head.payloadLength(), head.topic());
    }

    int payloadLength() {
      return head.payloadLength();
    }
  }

  /** A message read, with the room it holds. */
  record Loaded(Entry entry, MqttPublish publish, Held held) {}

  /**
   * What {@link #next} found. {@code loaded}: the message to hand over, or null. {@code unwanted}:
   * no node wants them. {@code never}: larger than the room there could ever be. {@code broken}: their files cannot be used, for {@code why}. {@code
   * noRoom}: the size of a message that waits for room, or 0. {@code unreadable}: why a file could
   * not be read now, or null.
   */
  record Found(
      Loaded loaded, List<Entry> unwanted, List<Entry> never, List<Entry> broken, String why, long noRoom,
      IOException unreadable) {}

  private final MqttQos2Store store;
  private final List<Entry> waiting = new ArrayList<>();

  MqttQos2Restore(MqttQos2Store store) {
    this.store = store;
  }

  /** The broker sent the PUBREL of a message on disk. */
  synchronized void released(int id, long generation) {
    waiting.removeIf(e -> !e.aside() && e.generation != generation);
    if (waiting.stream().noneMatch(e -> !e.aside() && e.id == id)) {
      waiting.add(new Entry(MqttQos2Store.name(id), id, generation));
    }
  }

  /** Adds the messages set aside; how many were not waiting yet. */
  synchronized int addAside() {
    int added = 0;
    for (String name : store.aside()) {
      if (waiting.stream().noneMatch(e -> e.name.equals(name))) {
        waiting.add(new Entry(name, -1, -1));
        added++;
      }
    }
    return added;
  }

  synchronized boolean isEmpty() {
    return waiting.isEmpty();
  }

  /** The message is in the line, or done with: it no longer waits here. */
  synchronized void remove(Entry e) {
    waiting.remove(e);
  }

  private synchronized List<Entry> current(long generation) {
    waiting.removeIf(e -> !e.aside() && e.generation != generation); // the PUBREL comes again
    return List.copyOf(waiting);
  }

  /**
   * The first message a node wants and there is room for, read. One without room does not hold up
   * a smaller one: the room it needs may never come back.
   *
   * @param wanted whether a node wants a topic
   * @param dropUnwanted whether nodes have had their time to come: what none wants is given up
   */
  Found next(long generation, Predicate<String> wanted, boolean dropUnwanted, Room room) {
    List<Entry> unwanted = new ArrayList<>();
    List<Entry> never = new ArrayList<>();
    List<Entry> broken = new ArrayList<>();
    String why = null;
    long noRoom = 0;
    IOException unreadable = null;
    for (Entry e : current(generation)) {
      Held held = null;
      try {
        if (e.head == null) {
          e.head = store.head(e.name);
        }
        if (!wanted.test(e.head.topic())) {
          if (dropUnwanted) {
            unwanted.add(e);
          }
          continue;
        }
        long bytes = e.bytes();
        long most = room.capacity();
        if (most >= 0 && bytes > most) {
          never.add(e);
          continue;
        }
        if (noRoom > 0 && bytes >= noRoom) {
          continue;
        }
        held = room.take(bytes);
        if (held == null) {
          noRoom = bytes;
          continue;
        }
        MqttPublish p = store.read(e.name, e.head);
        Loaded loaded = new Loaded(e, p, held);
        held = null;
        return new Found(loaded, unwanted, never, broken, why, noRoom, unreadable);
      } catch (NoSuchFileException x) {
        remove(e); // done with meanwhile
      } catch (MqttQos2Store.NotWhole x) {
        broken.add(e);
        why = x.getMessage();
      } catch (IOException x) {
        unreadable = x; // it stays and is tried again
      } finally {
        if (held != null) {
          held.giveBack();
        }
      }
    }
    return new Found(null, unwanted, never, broken, why, noRoom, unreadable);
  }
}
