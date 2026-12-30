// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Says to other versions of this plugin that the QoS 2 messages on disk ({@link MqttQos2Store}) are
 * in use: a file {@code lock} beside the sessions' folders, locked while a connection may still
 * change them. After an update without a restart, a node of the version before may still run, and
 * each version has its own classes, so nothing in memory could tell them of each other.
 *
 * <p>One lock for all connections of this version, held until the last one lets go. The file is
 * never deleted: whoever made it again would have a second lock.
 *
 * <p>Whoever takes it first also finds out whether the messages can be trusted. Beside it is the
 * file {@code mark}, with the server's mark of this plugin's data ({@link
 * com.modcron.node.NodeHost#pluginDataMark}) as it was when they were last in use. With another mark
 * a version that does not know these files may have run in between: the broker may then mean another
 * message by a packet id than the file of that name. So every message is set aside, to be handed
 * over once and never as the answer to a PUBREL.
 */
final class MqttStoreLock {

  static final String FILE = "lock";

  static final String MARK = "mark";

  /** Longer than any mark: a longer file is none. */
  private static final int MARK_MOST = 200;

  private static final System.Logger LOG = System.getLogger(MqttStoreLock.class.getName());

  /** The locks this version holds, by file. Guarded by the class. */
  private static final Map<Path, MqttStoreLock> HELD = new HashMap<>();

  /**
   * The locks another version had when this one asked: it may have written messages since, with the
   * mark unchanged. Until they were set aside. Guarded by the class.
   */
  private static final Set<Path> OTHERS_HAD = new HashSet<>();

  private final Path file;

  /** Null: the file could not be locked, which is no reason to keep messages in memory only. */
  private final FileChannel channel;

  private int users;

  private MqttStoreLock(Path file, FileChannel channel) {
    this.file = file;
    this.channel = channel;
  }

  /**
   * Takes the lock, or joins those of this version that have it. Each one taken is let go once. The
   * first to take it sets the messages aside if they cannot be trusted.
   *
   * @param mark the server's mark; null: none to compare, as good as another one
   * @return null if another version of the plugin has it
   * @throws IOException if messages could not be set aside: they must not be used, and the lock is
   *     not held
   */
  static synchronized MqttStoreLock take(Path serverFolder, String mark) throws IOException {
    Path folder = serverFolder.resolve("mqtt").toAbsolutePath().normalize();
    Path file = folder.resolve(FILE);
    MqttStoreLock held = HELD.get(file);
    if (held == null) {
      FileChannel channel = null;
      try {
        channel = lock(file);
        if (channel == null) {
          OTHERS_HAD.add(file);
          return null;
        }
      } catch (IOException | RuntimeException e) {
        LOG.log(System.Logger.Level.DEBUG, "Could not lock the QoS 2 messages on disk", e);
      }
      boolean trusted = false;
      try {
        if (mark == null || OTHERS_HAD.contains(file) || !mark.equals(keptMark(folder))) {
          MqttQos2Store.setAllAside(folder);
          OTHERS_HAD.remove(file);
          keepMark(folder, mark);
        }
        trusted = true;
      } finally {
        if (!trusted && channel != null) {
          channel.close();
        }
      }
      held = new MqttStoreLock(file, channel);
      HELD.put(file, held);
    }
    held.users++;
    return held;
  }

  /** The file, locked; null if another version of the plugin has it. */
  private static FileChannel lock(Path file) throws IOException {
    Files.createDirectories(file.getParent());
    FileChannel channel =
        FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
    FileLock lock = null;
    try {
      lock = channel.tryLock();
    } catch (OverlappingFileLockException e) {
      // held in this process, by the classes of another version
    } finally {
      if (lock == null) {
        channel.close();
      }
    }
    return lock == null ? null : channel;
  }

  /** The mark the messages were last in use with; null: none, or it cannot be read. */
  private static String keptMark(Path folder) {
    try (var in = Files.newInputStream(folder.resolve(MARK))) {
      byte[] b = in.readNBytes(MARK_MOST + 1);
      return b.length > MARK_MOST ? null : new String(b, StandardCharsets.UTF_8);
    } catch (IOException e) {
      return null;
    }
  }

  /**
   * Only once every message is set aside, on disk too: the mark must never vouch for one that is
   * not. A mark that cannot be kept costs that they are set aside again after the next start.
   */
  private static void keepMark(Path folder, String mark) {
    Path file = folder.resolve(MARK);
    try {
      if (mark == null) {
        Files.deleteIfExists(file);
        return;
      }
      Path part = folder.resolve(MARK + ".part");
      try (FileChannel out =
          FileChannel.open(
              part,
              StandardOpenOption.CREATE,
              StandardOpenOption.TRUNCATE_EXISTING,
              StandardOpenOption.WRITE)) {
        var bytes = java.nio.ByteBuffer.wrap(mark.getBytes(StandardCharsets.UTF_8));
        while (bytes.hasRemaining()) {
          out.write(bytes);
        }
        out.force(true);
      }
      Files.move(
          part, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      sync(folder);
    } catch (NoSuchFileException e) {
      // no folder could be made, so it holds no messages either
    } catch (IOException e) {
      LOG.log(
          System.Logger.Level.WARNING,
          "Check the disk and the rights on "
              + folder
              + ": "
              + file.getFileName()
              + " cannot be written, so after the next start QoS 2 messages kept on disk may arrive"
              + " twice.",
          e);
    }
  }

  /** The names in the folder on disk too, where the system can say so (not on Windows). */
  static void sync(Path folder) {
    try (FileChannel names = FileChannel.open(folder, StandardOpenOption.READ)) {
      names.force(true);
    } catch (IOException e) {
      // they follow
    }
  }

  /**
   * No class may be needed here for the first time: the plugin may have been replaced since, and its
   * jar closed.
   */
  void letGo() {
    synchronized (MqttStoreLock.class) {
      if (--users > 0) {
        return;
      }
      HELD.remove(file);
      if (channel == null) {
        return;
      }
      try {
        channel.close(); // and the lock with it
      } catch (IOException e) {
        // the lock is given up before the close can fail
      }
    }
  }
}
