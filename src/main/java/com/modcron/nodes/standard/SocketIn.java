// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.SocketPeer;
import com.modcron.node.TriggerHost;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.node.ObjectNode;

/** What TCP In and UDP In share: the message a frame or datagram becomes. */
final class SocketIn {
  /** The name of the attachment that holds the bytes, when the node is set to give bytes. */
  static final String ATTACHMENT = "payload";

  /** The undecodable-text warning is written at most this often. */
  private static final long WARN_EVERY_NANOS = TimeUnit.SECONDS.toNanos(10);

  private SocketIn() {}

  /**
   * The message for one frame or datagram: {@code payload} (the text), {@code peer} ({@code
   * address}, {@code port}) and {@code connection}; with bytes, an attachment named payload and
   * {@code size} instead of the text. {@code sequence} (from 1, per connection) only when given.
   */
  static Message message(
      TriggerHost<?> host,
      SocketPeer from,
      byte[] frame,
      String encoding,
      boolean asBytes,
      Long sequence,
      String tag,
      Warner warner) {
    ObjectNode p = host.json().objectNode();
    ObjectNode peer = p.putObject("peer");
    peer.put("address", from.address());
    peer.put("port", from.port());
    p.put("connection", from.id());
    if (sequence != null) p.put("sequence", sequence.longValue());
    if (asBytes) {
      p.put("size", frame.length);
      return host.newMessage(p)
          .withTags(Set.of(tag))
          .withAttachment(ATTACHMENT, "application/octet-stream", frame);
    }
    int[] replaced = new int[1];
    p.put("payload", NetworkNodes.decode(frame, encoding, replaced));
    if (replaced[0] > 0) warner.invalidText(host, from, replaced[0], encoding);
    return host.newMessage(p).withTags(Set.of(tag));
  }

  /** Writes the invalid-text warning, at most once in ten seconds, counting what it left out. */
  static final class Warner {
    private long last;
    private boolean warned;
    private int skipped;

    synchronized void invalidText(TriggerHost<?> host, SocketPeer from, int chars, String encoding) {
      long now = System.nanoTime();
      if (warned && now - last < WARN_EVERY_NANOS) {
        skipped++;
        return;
      }
      String more = skipped == 0 ? "" : " (" + skipped + " more frames like it since the last line)";
      warned = true;
      last = now;
      skipped = 0;
      host.log()
          .warn(
              from.address()
                  + " sent "
                  + chars
                  + (chars == 1 ? " character" : " characters")
                  + " that "
                  + (chars == 1 ? "is" : "are")
                  + " not valid in "
                  + (encoding == null || encoding.isBlank() ? NetworkNodes.ENCODING_UTF_8 : encoding)
                  + "; replaced"
                  + more
                  + ". Set As bytes to receive the data as it is.");
    }
  }
}
