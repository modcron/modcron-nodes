// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish;

/**
 * The QoS 2 messages one broker session has given us (PUBREC sent) and the flow has not yet taken,
 * on disk: after the PUBREC the broker never sends such a message again, only its PUBREL, so a
 * client made after a restart must find it here.
 *
 * <p>One file per message, holding its MQTT PUBLISH packet, whose own length shows a file cut
 * short. Written under another name and renamed, not forced to the disk: a stop or a crash of the
 * server loses nothing, a power cut may. The folder exists only while it holds a message. Its name
 * is a hash of the broker address and the client id, which name the session at the broker; no user
 * name or password goes into the name or the files.
 */
final class MqttQos2Store {

  /** Asks a node's host for the plugin's folder for the whole server. */
  @FunctionalInterface
  interface ServerFolder {
    Path of(NodeHost<?> host) throws NodeError;
  }

  /** Null: this server gives none, and QoS 2 messages are held in memory only. */
  static volatile ServerFolder serverFolder = host -> null;

  /** Tests: runs before each file is written, and may fail it as a full disk does; null in use. */
  static volatile Write beforeWrite = null;

  @FunctionalInterface
  interface Write {
    void to(Path file) throws IOException;
  }

  /**
   * The folder for a node's broker settings, asked for while the node starts; null without a fixed
   * client id (nothing outlives a generated one) or if the server gives none, which is said in the
   * node log when messages should have been kept there.
   */
  static Path serverFolder(NodeHost<?> host, MqttShared.Settings settings) {
    if (settings.clientId() == null || settings.clientId().isBlank()) {
      return null;
    }
    try {
      return serverFolder.of(host);
    } catch (NodeError | RuntimeException e) {
      if (settings.keepWhileAway()) {
        host.log()
            .warn(
                "QoS 2 messages are held in memory only, and those the flow has not taken are lost"
                    + " if the server stops: "
                    + Why.of(e));
      }
      return null;
    }
  }

  private static final String MESSAGE = ".publish";
  private static final String PARTLY = ".part";
  private static final String ASIDE = "earlier-";

  /** Files are read and written in pieces: Java copies each piece outside the heap. */
  private static final int PIECE = 64 * 1024;

  /** A file that does not hold one whole QoS 2 PUBLISH. */
  static final class NotWhole extends IOException {
    private static final long serialVersionUID = 1L;

    NotWhole(String why) {
      super(why);
    }
  }

  /** What a file's start says of its message. */
  record Head(byte info, String topic, int id, int payloadAt, int payloadLength) {}

  private final Path folder;

  MqttQos2Store(Path serverFolder, String address, String clientId) {
    this.folder = serverFolder.resolve("mqtt").resolve(hash(address + "\n" + clientId));
  }

  private static String hash(String s) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  Path folder() {
    return folder;
  }

  /** The file name of the message with this packet id. */
  static String name(int id) {
    return id + MESSAGE;
  }

  boolean has(int id) {
    return Files.exists(folder.resolve(name(id)));
  }

  /** Writes the message, over an older one with its id. On a failure neither is left. */
  synchronized void write(int id, byte[] header, byte[] payload) throws IOException {
    Path file = folder.resolve(name(id));
    Path part = folder.resolve(id + PARTLY);
    try {
      makeFolder();
      Write hook = beforeWrite;
      if (hook != null) {
        hook.to(file);
      }
      Files.deleteIfExists(part);
      Files.createFile(part, ownerOnly("rw-------"));
      try (OutputStream out = Files.newOutputStream(part)) {
        out.write(header);
        for (int at = 0; at < payload.length; at += PIECE) {
          out.write(payload, at, Math.min(PIECE, payload.length - at));
        }
      }
      Files.move(part, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (IOException | RuntimeException e) {
      // an older message left under this id would be handed over in place of this one
      deleteQuietly(part);
      deleteQuietly(file);
      removeIfEmpty();
      throw e;
    }
  }

  private void makeFolder() throws IOException {
    Files.createDirectories(folder.getParent());
    if (!Files.isDirectory(folder)) {
      Files.createDirectory(folder, ownerOnly("rwx------"));
    }
  }

  private FileAttribute<?>[] ownerOnly(String permissions) {
    return folder.getFileSystem().supportedFileAttributeViews().contains("posix")
        ? new FileAttribute<?>[] {
          PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString(permissions))
        }
        : new FileAttribute<?>[0];
  }

  /** Reads what the message is, not its payload. */
  Head head(String name) throws IOException {
    Path file = folder.resolve(name);
    long size = Files.size(file);
    try (InputStream raw = Files.newInputStream(file)) {
      // the fixed header, the longest topic and the packet id
      byte[] start = raw.readNBytes((int) Math.min(size, 5 + 2 + 65_535 + 2));
      var bytes = new ByteArrayInputStream(start);
      var in = new DataInputStream(bytes);
      byte info = in.readByte();
      if ((info >> 4 & 0x0f) != 3 || (info >> 1 & 3) != 2) {
        throw new NotWhole("it does not hold a QoS 2 message");
      }
      long length = 0;
      int shift = 0;
      int b;
      do {
        b = in.readUnsignedByte();
        length |= (long) (b & 0x7f) << shift;
        shift += 7;
      } while ((b & 0x80) != 0 && shift < 28);
      if (start.length - bytes.available() + length != size) {
        throw new NotWhole("it was cut short");
      }
      byte[] topic = new byte[in.readUnsignedShort()];
      in.readFully(topic);
      int id = in.readUnsignedShort();
      int at = start.length - bytes.available();
      return new Head(
          (byte) (info & 0x0f),
          new String(topic, StandardCharsets.UTF_8),
          id,
          at,
          Math.toIntExact(size - at));
    } catch (EOFException e) {
      throw new NotWhole("it was cut short");
    }
  }

  /** Reads the whole message into the heap: its room must be taken before. */
  MqttPublish read(String name, Head head) throws IOException {
    byte[] payload = new byte[head.payloadLength()];
    try (InputStream in = Files.newInputStream(folder.resolve(name))) {
      in.skipNBytes(head.payloadAt());
      for (int at = 0; at < payload.length; at += PIECE) {
        int piece = Math.min(PIECE, payload.length - at);
        if (in.readNBytes(payload, at, piece) < piece) {
          throw new NotWhole("it was cut short");
        }
      }
    } catch (EOFException e) {
      throw new NotWhole("it was cut short");
    }
    return new MqttPublish(head.info(), head.topic(), head.id(), payload);
  }

  /** Deletes a message, and the folder with the last one. */
  synchronized void delete(String name) {
    if (deleteQuietly(folder.resolve(name))) {
      removeIfEmpty();
    }
  }

  /**
   * Gives a message of a session the broker no longer has a name of its own: the broker may use its
   * packet id for a new one.
   */
  synchronized void setAside(int id) throws IOException {
    Files.move(
        folder.resolve(name(id)),
        folder.resolve(ASIDE + java.util.UUID.randomUUID() + MESSAGE),
        StandardCopyOption.ATOMIC_MOVE);
  }

  /** The files of the messages set aside. */
  List<String> aside() {
    return names().stream().filter(n -> n.startsWith(ASIDE) && n.endsWith(MESSAGE)).toList();
  }

  /** The packet ids of the messages of the session. */
  List<Integer> ids() {
    List<Integer> ids = new ArrayList<>();
    for (String n : names()) {
      if (n.matches("\\d{1,5}\\.publish")) {
        ids.add(Integer.valueOf(n.substring(0, n.length() - MESSAGE.length())));
      }
    }
    ids.sort(null);
    return ids;
  }

  /** Deletes every message; how many there were. */
  synchronized int clear() {
    int messages = 0;
    for (String n : names()) {
      if (deleteQuietly(folder.resolve(n)) && n.endsWith(MESSAGE)) {
        messages++;
      }
    }
    removeIfEmpty();
    return messages;
  }

  /** Deletes what a write that a crash cut off has left. */
  synchronized void tidy() {
    for (String n : names()) {
      if (n.endsWith(PARTLY)) {
        deleteQuietly(folder.resolve(n));
      }
    }
    removeIfEmpty();
  }

  synchronized void removeIfEmpty() {
    try {
      Files.deleteIfExists(folder);
    } catch (DirectoryNotEmptyException e) {
      // it holds messages: it stays
    } catch (IOException e) {
      // an empty folder left behind does no harm
    }
  }

  private List<String> names() {
    List<String> names = new ArrayList<>();
    try (DirectoryStream<Path> files = Files.newDirectoryStream(folder)) {
      files.forEach(f -> names.add(f.getFileName().toString()));
    } catch (NoSuchFileException | NotDirectoryException e) {
      // no message
    } catch (IOException | java.nio.file.DirectoryIteratorException e) {
      System.getLogger(MqttQos2Store.class.getName())
          .log(System.Logger.Level.WARNING, "Cannot list the QoS 2 messages in " + folder, e);
    }
    return names;
  }

  private static boolean deleteQuietly(Path file) {
    try {
      return Files.deleteIfExists(file);
    } catch (IOException e) {
      return false; // handed over once more at worst
    }
  }
}
