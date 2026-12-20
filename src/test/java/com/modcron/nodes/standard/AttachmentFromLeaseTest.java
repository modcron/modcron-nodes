// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeMemory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * What a node writes or cuts out as an attachment is counted before it is held and becomes the
 * attachment from the lease, never copied by the message: XML and YAML written out ({@link
 * CountedBytes}, {@link Documents#attach}) and Stream Buffer's pieces ({@link StreamBuffer#piece}).
 */
class AttachmentFromLeaseTest {
  /** A message that notes which way an attachment was put on it. */
  static final List<String> PUT = new ArrayList<>();

  static Message message() {
    return (Message)
        java.lang.reflect.Proxy.newProxyInstance(
            Message.class.getClassLoader(),
            new Class<?>[] {Message.class},
            (proxy, method, args) -> {
              if (method.getName().equals("withAttachment")) {
                PUT.add(args.length == 1 ? "from-lease" : "copied");
                return proxy;
              }
              return null;
            });
  }

  /** Working memory that gives every reservation and notes the most held at once. */
  static final class Counting implements NodeMemory {
    long held;
    long peak;
    final List<UnpackingCountTest.Recording> leases = new ArrayList<>();

    @Override
    public MemoryLease reserve(long bytes) {
      UnpackingCountTest.Recording l = new UnpackingCountTest.Recording(Long.MAX_VALUE);
      l.grow(bytes);
      held += bytes;
      peak = Math.max(peak, held);
      leases.add(l);
      return l;
    }

    @Override
    public MemoryLease reserve(long bytes, Duration wait) {
      return reserve(bytes);
    }
  }

  @Test
  void writtenBytesAreCountedAsTheyGrowAndAttachedFromTheLease() {
    PUT.clear();
    UnpackingCountTest.Recording lease = new UnpackingCountTest.Recording(Long.MAX_VALUE);
    CountedBytes w = new CountedBytes(new WorkBudget(lease));
    String text = "x".repeat(3 << 20);
    w.append(text);
    byte[] bytes = w.bytes();
    assertThat(bytes).hasSize(3 << 20);
    assertThat(lease.held).as("the bytes are counted").isGreaterThanOrEqualTo(bytes.length);
    Documents.attach(message(), lease, "data.xml", "application/xml", bytes);
    assertThat(PUT).containsExactly("from-lease");
    assertThat(lease.attached).isTrue();
  }

  @Test
  void aPieceIsCountedBeforeItIsCopiedAndAttachedFromTheLease() {
    PUT.clear();
    Counting memory = new Counting();
    byte[] buffer = new byte[2 << 20];
    StreamBuffer.piece(message(), memory, buffer, 1 << 20, false, "in", "text/plain");
    assertThat(memory.peak).as("the piece is counted").isGreaterThanOrEqualTo(1 << 20);
    assertThat(PUT).containsExactly("from-lease");
    assertThat(memory.leases.getFirst().attached).isTrue();
  }
}
