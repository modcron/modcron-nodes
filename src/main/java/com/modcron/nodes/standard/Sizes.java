// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.Locale;

/** Sizes and counts in words, for the error output and the log. */
final class Sizes {
  static final long KIB = 1024;
  static final long MIB = 1024 * KIB;
  static final long GIB = 1024 * MIB;

  private Sizes() {}

  /** 512 bytes, 64 KiB, 16 MiB, 2.1 GiB: whole numbers without a fraction. */
  static String bytes(long n) {
    if (n < KIB) return n + (n == 1 ? " byte" : " bytes");
    if (n < MIB) return unit(n, KIB, "KiB");
    if (n < GIB) return unit(n, MIB, "MiB");
    return unit(n, GIB, "GiB");
  }

  /**
   * A size in the words the server says (KB, MB, GB, never KiB or MiB): below a tenth of an MB
   * whole KB rounded up; below 10 MB one decimal ("3.1 MB"); below 1 GB whole MB; then GB alike.
   * The server's own rule (its Sizes.words), for a node's new sentences.
   */
  static String words(long n) {
    if (n <= 0) return n == 0 ? "0 bytes" : "-" + words(-n);
    if (n * 10 < MIB) return Math.max(1, (n + KIB - 1) / KIB) + " KB";
    boolean mb = Math.round(n / (double) MIB) < 1024;
    long size = mb ? MIB : GIB;
    long tenths = Math.round(n * 10.0 / size);
    String figure =
        tenths >= 100
            ? Long.toString(Math.round(n / (double) size))
            : String.format(Locale.ROOT, "%d.%d", tenths / 10, tenths % 10);
    return figure + (mb ? " MB" : " GB");
  }

  private static String unit(long n, long size, String name) {
    if (n % size == 0) return (n / size) + " " + name;
    return String.format(Locale.ROOT, "%.1f %s", n / (double) size, name);
  }

  /** 10,000 */
  static String count(long n) {
    return String.format(Locale.ROOT, "%,d", n);
  }
}
