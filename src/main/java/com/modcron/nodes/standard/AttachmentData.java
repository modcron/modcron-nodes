// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import tools.jackson.databind.node.JsonNodeFactory;

/**
 * Text and base64 to an attachment and back, for Transform and Attachments: one implementation, so
 * the two nodes give the same result for the same data and ask for the same memory. Each node
 * brings its own words for what is refused.
 *
 * <p>A lease taken here is left open when the work is done: the engine takes it back once the
 * message is sent. When the work fails it is closed here.
 */
final class AttachmentData {
  private AttachmentData() {}

  /** Reserves this many bytes of working memory, or refuses in the node's own words. */
  interface Room {
    MemoryLease take(long bytes) throws NodeError;
  }

  /** The text as UTF-8, in one array of the exact length, kept without a copy. */
  static Message fromText(Message in, String s, String name, String type, Room room)
      throws NodeError {
    long n = Transform.utf8Length(s);
    MemoryLease lease = room.take(MemoryEstimate.bytes(n));
    try {
      return attach(in, lease, name, type, LargeText.encode(s, StandardCharsets.UTF_8, false, n));
    } catch (IOException never) {
      lease.close();
      throw new UncheckedIOException(never); // counted above, written to an array
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  /**
   * The data the base64 stands for, whitespace left out, kept without a copy.
   *
   * @throws IllegalArgumentException if it is not base64
   */
  static Message fromBase64(Message in, String s, String name, String type, Room room)
      throws NodeError {
    long chars = s.length() - whitespace(s);
    MemoryLease lease =
        room.take(MemoryEstimate.bytes(chars) + MemoryEstimate.bytes(decodedLength(chars)));
    try {
      return attach(in, lease, name, type, Base64.getDecoder().decode(base64Bytes(s, (int) chars)));
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  /**
   * The attachment as text at {@code target}: plain ASCII is one copy of the bytes; anything else
   * is measured first (and checked as UTF-8), then built from pieces ({@link LargeText}), reserved
   * between the two reads.
   *
   * @throws CharacterCodingException if it is not UTF-8
   */
  static Message toText(Message in, Attachment a, String target, Room room)
      throws NodeError, CharacterCodingException {
    byte[] bytes = a.bytesDoNotModify();
    boolean ascii = ascii(bytes);
    LargeText.Measure m = ascii ? null : measure(bytes);
    MemoryLease lease = room.take(ascii ? Transform.latin1(bytes.length) : m.building());
    try {
      String s =
          ascii
              ? new String(bytes, StandardCharsets.US_ASCII)
              : LargeText.build(Transform.utf8Reader(bytes), m);
      return write(in, target, s);
    } catch (IOException never) {
      lease.close();
      throw new UncheckedIOException(never); // the same array, read again
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  /** The attachment as base64 at {@code target}: the encoded bytes and the text made from them. */
  static Message toBase64(Message in, Attachment a, String target, Room room) throws NodeError {
    byte[] bytes = a.bytesDoNotModify();
    long n = Transform.base64Length(bytes.length, false);
    MemoryLease lease = room.take(MemoryEstimate.bytes(n) + Transform.latin1(n));
    try {
      return write(in, target, Base64.getEncoder().encodeToString(bytes));
    } catch (RuntimeException e) {
      lease.close();
      throw e;
    }
  }

  /**
   * Reads the bytes as UTF-8, keeping nothing.
   *
   * @throws CharacterCodingException if they are not UTF-8
   */
  static LargeText.Measure measure(byte[] bytes) throws CharacterCodingException {
    try {
      return LargeText.measure(Transform.utf8Reader(bytes));
    } catch (CharacterCodingException e) {
      throw e;
    } catch (IOException never) {
      throw new UncheckedIOException(never); // an array is read
    }
  }

  /**
   * The message with the bytes as an attachment, without a copy: the engine counts them as held
   * until the message is sent. On a host without a server (a hand-written test host) a plain one.
   */
  static Message attach(Message in, MemoryLease lease, String name, String type, byte[] bytes) {
    try {
      return in.withAttachment(lease.attachment(name, type, bytes));
    } catch (UnsupportedOperationException noServer) {
      return in.withAttachment(name, type, bytes);
    }
  }

  private static Message write(Message in, String target, String s) {
    return Path.parse(target).write(in, JsonNodeFactory.instance.stringNode(s));
  }

  private static boolean ascii(byte[] bytes) {
    for (byte b : bytes) if (b < 0) return false;
    return true;
  }

  /** The most bytes this many base64 characters decode to. */
  private static long decodedLength(long chars) {
    return 3 * ((chars + 3) / 4);
  }

  /** How many whitespace characters a text has (as \s matches them). */
  private static int whitespace(String s) {
    int n = 0;
    for (int i = 0; i < s.length(); i++) if (Transform.isSpace(s.charAt(i))) n++;
    return n;
  }

  /**
   * The base64 characters of a text as bytes, whitespace left out: one array, with no stripped
   * copy of the text. A character that cannot be base64 is refused as the decoder would.
   */
  private static byte[] base64Bytes(String s, int length) {
    byte[] out = new byte[length];
    int at = 0;
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (Transform.isSpace(c)) continue;
      if (c > 0xFF)
        throw new IllegalArgumentException("Illegal base64 character " + Integer.toString(c, 16));
      out[at++] = (byte) c;
    }
    return out;
  }
}
