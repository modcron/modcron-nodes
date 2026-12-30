// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;

/**
 * Says to other versions of this plugin that the QoS 2 messages on disk ({@link MqttQos2Store}) are
 * in use: a file {@code lock} beside the sessions' folders, locked while a connection may still
 * change them. After an update without a restart, a node of the version before may still run, and
 * each version has its own classes, so nothing in memory could tell them of each other.
 *
 * <p>One lock for all connections of this version, held until the last one lets go. The file is
 * never deleted: whoever made it again would have a second lock.
 */
final class MqttStoreLock {

  static final String FILE = "lock";

  /** The locks this version holds, by file. Guarded by the class. */
  private static final Map<Path, MqttStoreLock> HELD = new HashMap<>();

  private final Path file;
  private final FileChannel channel;
  private int users;

  private MqttStoreLock(Path file, FileChannel channel) {
    this.file = file;
    this.channel = channel;
  }

  /**
   * Takes the lock, or joins those of this version that have it. Each one taken is let go once.
   *
   * @return null if another version of the plugin has it
   * @throws IOException if the file cannot be made or locked
   */
  static synchronized MqttStoreLock take(Path serverFolder) throws IOException {
    Path file = serverFolder.resolve("mqtt").resolve(FILE).toAbsolutePath().normalize();
    MqttStoreLock held = HELD.get(file);
    if (held == null) {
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
      if (lock == null) {
        return null;
      }
      held = new MqttStoreLock(file, channel);
      HELD.put(file, held);
    }
    held.users++;
    return held;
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
      try {
        channel.close(); // and the lock with it
      } catch (IOException e) {
        // the lock is given up before the close can fail
      }
    }
  }
}
