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

  private static String unit(long n, long size, String name) {
    if (n % size == 0) return (n / size) + " " + name;
    return String.format(Locale.ROOT, "%.1f %s", n / (double) size, name);
  }

  /** 10,000 */
  static String count(long n) {
    return String.format(Locale.ROOT, "%,d", n);
  }
}
