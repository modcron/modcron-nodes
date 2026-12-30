// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;

/** Reading a whole answer or file without holding it twice. */
final class Bytes {
  private Bytes() {}

  /** Tests: the reads that filled one array of the known size. */
  static final java.util.concurrent.atomic.LongAdder IN_ONE = new java.util.concurrent.atomic.LongAdder();

  /**
   * As {@code in.readNBytes(most)}. With the size known ({@code expected}, -1 if not) one array of
   * that size is filled; {@code readNBytes} holds its chunks and then the array they are joined in.
   * A source longer or shorter than it said is still read as it is, up to {@code most}.
   */
  static byte[] upTo(InputStream in, long expected, int most) throws IOException {
    if (expected < 0 || expected > most) return in.readNBytes(most);
    byte[] all = new byte[(int) expected];
    int n = in.readNBytes(all, 0, all.length);
    IN_ONE.increment();
    if (n < all.length) return Arrays.copyOf(all, n);
    int next = n < most ? in.read() : -1;
    if (next < 0) return all;
    byte[] rest = in.readNBytes(most - n - 1);
    byte[] longer = Arrays.copyOf(all, n + 1 + rest.length);
    longer[n] = (byte) next;
    System.arraycopy(rest, 0, longer, n + 1, rest.length);
    return longer;
  }
}
