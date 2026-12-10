// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;

/**
 * Makes packed bytes (a zip, a gzip) with as few copies in memory as the size allows.
 *
 * <p>Up to {@link #TWO_PASSES_FROM} the packed bytes are made in a buffer sized for the worst case
 * and copied out once (two copies at the peak). Above it the packing is done twice: the first pass
 * only counts the packed bytes, the second writes them into an array of exactly that size, so the
 * peak is one copy. Packing is deterministic for the same input, level and entry times, so both
 * passes give the same bytes. This costs the packing time twice, which is the price of a large
 * result fitting in a small server's memory; a larger result also needs a contiguous array, which
 * the server's generations of heap make harder to find than its total free memory suggests.
 */
final class Packing {
  private Packing() {}

  /** The packed size above which the packing is done twice. */
  static final long TWO_PASSES_FROM = 8L << 20;

  /** What writes the data to be packed, as often as it is asked to. */
  interface Writer {
    void write(OutputStream out) throws IOException;
  }

  /** How many copies of {@code bound} bytes exist at the peak of {@link #pack}: what to reserve. */
  static long copies(long bound) {
    return bound > TWO_PASSES_FROM ? 1 : 2;
  }

  /** The packed bytes {@code writer} makes; {@code bound} is the most it can be. */
  static byte[] pack(long bound, Writer writer) throws IOException {
    if (bound <= TWO_PASSES_FROM) {
      ByteArrayOutputStream bytes = new ByteArrayOutputStream((int) bound);
      writer.write(bytes);
      return bytes.toByteArray();
    }
    Counting counting = new Counting();
    writer.write(counting);
    if (counting.size > Integer.MAX_VALUE - 16) {
      throw new IOException("the packed data would be larger than a message can hold");
    }
    Exact exact = new Exact(new byte[(int) counting.size]);
    writer.write(exact);
    if (exact.at != exact.bytes.length) {
      throw new IOException("packing the same data twice gave different sizes");
    }
    return exact.bytes;
  }

  private static final class Counting extends OutputStream {
    long size;

    @Override
    public void write(int b) {
      size++;
    }

    @Override
    public void write(byte[] b, int off, int len) {
      size += len;
    }
  }

  private static final class Exact extends OutputStream {
    final byte[] bytes;
    int at;

    Exact(byte[] bytes) {
      this.bytes = bytes;
    }

    @Override
    public void write(int b) throws IOException {
      room(1);
      bytes[at++] = (byte) b;
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      room(len);
      System.arraycopy(b, off, bytes, at, len);
      at += len;
    }

    private void room(int more) throws IOException {
      if (more > bytes.length - at) {
        throw new IOException("packing the same data twice gave different sizes");
      }
    }
  }
}
