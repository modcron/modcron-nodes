// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.sun.management.HotSpotDiagnosticMXBean;
import java.lang.management.ManagementFactory;

/**
 * What a big array or buffer takes of the heap. Under G1 a block of half a region or more is
 * humongous: it takes whole regions of its own, so a block of 1.1 MB takes 2 MB with regions of 1 MB.
 * A server that counts its bytes would give such blocks past the heap's real room; asked for at the
 * regions they take, they are not. Under other collectors, and for smaller blocks, a block takes its
 * bytes. The region size is read from this JVM (its own diagnostic bean, a public JDK interface).
 */
final class G1Footprint {
  private G1Footprint() {}

  /** What a Java array takes before its first element. */
  static final long HEADER = 16;

  /** This JVM's G1 region size in bytes; 0: not G1 (or not known). */
  static final long REGION = region();

  /** What a block of {@code bytes} takes of this JVM's heap. */
  static long of(long bytes) {
    return of(bytes, REGION);
  }

  /** What a block of {@code bytes} takes with G1 regions of {@code region} bytes (0: not G1). */
  static long of(long bytes, long region) {
    if (region <= 0 || bytes < humongousFrom(region)) {
      return bytes;
    }
    return (bytes + HEADER + region - 1) / region * region;
  }

  /**
   * The bytes from which a block is humongous with G1 regions of {@code region} bytes: half a region,
   * its header included (G1 judges the whole object).
   */
  static long humongousFrom(long region) {
    return region / 2 - HEADER;
  }

  /** Whether this JVM runs G1. */
  static boolean g1() {
    return REGION > 0;
  }

  private static long region() {
    try {
      HotSpotDiagnosticMXBean hs = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
      if (hs == null || !Boolean.parseBoolean(hs.getVMOption("UseG1GC").getValue())) {
        return 0;
      }
      return Long.parseLong(hs.getVMOption("G1HeapRegionSize").getValue());
    } catch (RuntimeException | LinkageError e) {
      return 0;
    }
  }
}
